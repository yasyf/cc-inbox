package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/harness"
	"github.com/yasyf/cc-inbox/internal/store"
)

func TestClaudeCodeHooksWriteRegistryAndWhoListsEveryHarness(t *testing.T) {
	proc := exec.Command("bash", "-c", `(exec -a claude bash -c 'bash -c "echo \$\$ \$PPID; exec sleep 60" & wait' claude --channels plugin:cc-inbox@cc-inbox) & wait`)
	proc.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	pipe, err := proc.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := proc.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(-proc.Process.Pid, syscall.SIGKILL)
		_ = proc.Wait()
	})
	lines := bufio.NewScanner(pipe)
	if !lines.Scan() {
		t.Fatalf("no pids printed: %v", lines.Err())
	}
	var clientPID, claudeWindowPID int
	if _, err := fmt.Sscan(lines.Text(), &clientPID, &claudeWindowPID); err != nil {
		t.Fatal(err)
	}

	home := t.TempDir()
	configDir := t.TempDir()
	agentCoreDir := t.TempDir()
	cwd := t.TempDir()

	st, err := store.Open(context.Background(), home)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	ccSession := "cc-v1-sess-1"
	piSession := "pi-v1-sess-1"
	piSock := "/tmp/pi-v1-sess-1.sock"

	piWindow, err := windowOf(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	ctxBase := harness.WithAgentCoreDir(harness.WithConfigDir(context.Background(), configDir), agentCoreDir)
	if _, err := harness.WriteAgentCoreSession(ctxBase, harness.AgentCoreSession{
		V:             1,
		ID:            piSession,
		Harness:       "pi",
		PID:           piWindow.PID,
		PIDStartedMs:  piWindow.Started,
		Cwd:           cwd,
		DeliverSocket: &piSock,
		StartedAt:     time.Now().UTC().Format(time.RFC3339Nano),
		Name:          "pi",
		Status:        "idle",
	}); err != nil {
		t.Fatal(err)
	}

	run := func(stdin string, args ...string) (string, error) {
		var out bytes.Buffer
		cmd := NewRootCmd() //nolint:contextcheck // the tree takes ctx from ExecuteContext, which contextcheck cannot follow.
		cmd.SetIn(strings.NewReader(stdin))
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(args)
		ctx := context.WithValue(ctxBase, invocationKey{}, &invocation{
			pid: clientPID,
			cwd: cwd,
			env: map[string]string{
				"CCI_HOME":                home,
				"CLAUDE_CONFIG_DIR":       configDir,
				"AGENT_CORE_SESSIONS_DIR": agentCoreDir,
				"CLAUDE_CODE_SESSION_ID":  ccSession,
			},
			st: st,
		})
		err := cmd.ExecuteContext(ctx)
		return out.String(), err
	}

	payload, _ := json.Marshal(map[string]any{
		"session_id":      ccSession,
		"cwd":             cwd,
		"transcript_path": filepath.Join(cwd, "cc.jsonl"),
		"hook_event_name": "SessionStart",
		"source":          "startup",
	})
	if out, err := run(string(payload), "hook", "session-start"); err != nil {
		t.Fatalf("hook session-start: %v (%s)", err, out)
	}

	entry, ok, err := harness.AgentCoreSessionByID(ctxBase, ccSession)
	if err != nil || !ok {
		t.Fatalf("claude registry entry missing: ok=%v err=%v", ok, err)
	}
	if entry.V != 1 || entry.Harness != "claude-code" || entry.PID != claudeWindowPID || entry.DeliverSocket != nil || entry.SessionFile == nil || *entry.SessionFile != filepath.Join(cwd, "cc.jsonl") {
		t.Fatalf("unexpected claude registry entry: %+v", entry)
	}

	whoOut, err := run("", "who", "--json")
	if err != nil {
		t.Fatalf("cci who --json: %v (%s)", err, whoOut)
	}
	if !strings.Contains(whoOut, ccSession) || !strings.Contains(whoOut, piSession) {
		t.Fatalf("cci who --json missing sessions: %s", whoOut)
	}

	ccCtx := context.WithValue(ctxBase, invocationKey{}, &invocation{
		pid: clientPID,
		cwd: cwd,
		env: map[string]string{"CLAUDE_CODE_SESSION_ID": ccSession},
		st:  st,
	})
	if _, ok, err := v1DeliveryTarget(ccCtx, claudeWindowPID); err != nil || ok {
		t.Fatalf("v1DeliveryTarget(claude-code) = %v, %v; want false, nil", ok, err)
	}

	piCtx := context.WithValue(ctxBase, invocationKey{}, &invocation{
		pid: os.Getpid(),
		cwd: cwd,
		env: map[string]string{"PI_SESSION_ID": piSession},
		st:  st,
	})
	if target, ok, err := v1DeliveryTarget(piCtx, piWindow.PID); err != nil || !ok || target.DeliverSocketPath() != piSock {
		t.Fatalf("v1DeliveryTarget(pi) = %+v, %v, %v", target, ok, err)
	}
	if !channelsOn(piCtx, piWindow.PID) {
		t.Fatal("channelsOn(pi) = false, want true")
	}

	endPayload, _ := json.Marshal(map[string]any{
		"session_id":      ccSession,
		"cwd":             cwd,
		"hook_event_name": "SessionEnd",
	})
	if out, err := run(string(endPayload), "hook", "session-end"); err != nil {
		t.Fatalf("hook session-end: %v (%s)", err, out)
	}

	if _, ok, err := harness.AgentCoreSessionByID(ctxBase, ccSession); err != nil || ok {
		t.Fatalf("claude registry entry survived session-end: ok=%v err=%v", ok, err)
	}
	if _, ok, err := harness.AgentCoreSessionByID(ctxBase, piSession); err != nil || !ok {
		t.Fatalf("pi registry entry disturbed by claude session-end: ok=%v err=%v", ok, err)
	}
}

func spawnMockWindow(t *testing.T, script string) (int, int) {
	t.Helper()
	proc := exec.Command("bash", "-c", script)
	proc.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	pipe, err := proc.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := proc.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(-proc.Process.Pid, syscall.SIGKILL)
		_ = proc.Wait()
	})
	lines := bufio.NewScanner(pipe)
	if !lines.Scan() {
		t.Fatalf("no pids printed: %v", lines.Err())
	}
	var a, b int
	if _, err := fmt.Sscan(lines.Text(), &a, &b); err != nil {
		t.Fatal(err)
	}
	return a, b
}

func spawnNestedWindows(t *testing.T, outer, inner string) (outerPID, innerPID, clientPID int) {
	t.Helper()
	script := fmt.Sprintf(
		`exec -a %s bash -c 'export OUTER_PID=$$; (exec -a %s bash -c '\''export INNER_PID=$$; bash -c "echo \$OUTER_PID \$INNER_PID \$\$; exec sleep 60" & wait'\'' %s --channels plugin:cc-inbox@cc-inbox) & wait' %s --mode rpc`,
		outer, inner, inner, outer,
	)
	proc := exec.Command("bash", "-c", script)
	proc.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	pipe, err := proc.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := proc.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(-proc.Process.Pid, syscall.SIGKILL)
		_ = proc.Wait()
	})
	lines := bufio.NewScanner(pipe)
	if !lines.Scan() {
		t.Fatalf("no nested pids printed: %v", lines.Err())
	}
	if _, err := fmt.Sscan(lines.Text(), &outerPID, &innerPID, &clientPID); err != nil {
		t.Fatal(err)
	}
	return outerPID, innerPID, clientPID
}

func TestNestedClaudeUnderPiResolvesSymmetrically(t *testing.T) {
	t.Run("claude under pi", func(t *testing.T) {
		piPID, claudePID, clientPID := spawnNestedWindows(t, "pi", "claude")
		home := t.TempDir()
		configDir := t.TempDir()
		agentCoreDir := t.TempDir()
		cwd := t.TempDir()
		st, err := store.Open(context.Background(), home)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })

		piWindow, err := windowOf(piPID)
		if err != nil {
			t.Fatal(err)
		}
		ctxBase := harness.WithAgentCoreDir(harness.WithConfigDir(context.Background(), configDir), agentCoreDir)
		piSock := "/tmp/outer-pi.sock"
		if _, err := harness.WriteAgentCoreSession(ctxBase, harness.AgentCoreSession{
			V:             1,
			ID:            "pi-outer",
			Harness:       "pi",
			PID:           piWindow.PID,
			PIDStartedMs:  piWindow.Started,
			Cwd:           cwd,
			DeliverSocket: &piSock,
			StartedAt:     time.Now().UTC().Format(time.RFC3339Nano),
		}); err != nil {
			t.Fatal(err)
		}

		env := map[string]string{
			"CCI_HOME":                home,
			"CLAUDE_CONFIG_DIR":       configDir,
			"AGENT_CORE_SESSIONS_DIR": agentCoreDir,
			"PI_SESSION_ID":           "pi-outer",
			"CLAUDE_CODE_SESSION_ID":  "cc-inner",
		}
		ctx := context.WithValue(ctxBase, invocationKey{}, &invocation{pid: clientPID, cwd: cwd, env: env, st: st})

		win, err := thisWindow(ctx)
		if err != nil || win.PID != claudePID {
			t.Fatalf("thisWindow(claude under pi) = %+v, %v; want pid %d (pi=%d)", win, err, claudePID, piPID)
		}
		if _, sess, err := thisSession(ctx); err != nil || sess != "cc-inner" {
			t.Fatalf("thisSession(claude under pi) = %q, %v; want cc-inner", sess, err)
		}
		if self := SelfPeer(ctx); self.Session != "cc-inner" {
			t.Fatalf("SelfPeer(claude under pi) = %q, want cc-inner", self.Session)
		}
		if _, ok, err := v1DeliveryTarget(ctx, win.PID); err != nil || ok {
			t.Fatalf("v1DeliveryTarget(claude under pi) = %v, %v; want false, nil", ok, err)
		}

		var out bytes.Buffer
		cmd := NewRootCmd()
		payload, _ := json.Marshal(map[string]any{
			"session_id":      "cc-inner",
			"cwd":             cwd,
			"hook_event_name": "SessionStart",
			"source":          "startup",
		})
		cmd.SetIn(strings.NewReader(string(payload)))
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs([]string{"hook", "session-start"})
		if err := cmd.ExecuteContext(ctx); err != nil {
			t.Fatalf("hook session-start under pi: %v (%s)", err, out.String())
		}
		entry, ok, err := harness.AgentCoreSessionByID(ctxBase, "cc-inner")
		if err != nil || !ok {
			t.Fatalf("claude under pi registration was suppressed: ok=%v err=%v", ok, err)
		}
		if entry.Harness != "claude-code" || entry.PID != claudePID || entry.DeliverSocket != nil || entry.Status != "" {
			t.Fatalf("unexpected claude entry under pi: %+v", entry)
		}
	})

	t.Run("pi under claude", func(t *testing.T) {
		claudePID, piPID, clientPID := spawnNestedWindows(t, "claude", "pi")
		agentCoreDir := t.TempDir()
		cwd := t.TempDir()
		piWindow, err := windowOf(piPID)
		if err != nil {
			t.Fatal(err)
		}
		ctxBase := harness.WithAgentCoreDir(context.Background(), agentCoreDir)
		piSock := "/tmp/inner-pi.sock"
		if _, err := harness.WriteAgentCoreSession(ctxBase, harness.AgentCoreSession{
			V:             1,
			ID:            "pi-inner",
			Harness:       "pi",
			PID:           piWindow.PID,
			PIDStartedMs:  piWindow.Started,
			Cwd:           cwd,
			DeliverSocket: &piSock,
			StartedAt:     time.Now().UTC().Format(time.RFC3339Nano),
		}); err != nil {
			t.Fatal(err)
		}
		ctx := context.WithValue(ctxBase, invocationKey{}, &invocation{
			pid: clientPID,
			cwd: cwd,
			env: map[string]string{
				"PI_SESSION_ID":          "pi-inner",
				"CLAUDE_CODE_SESSION_ID": "cc-outer",
			},
		})
		win, err := thisWindow(ctx)
		if err != nil || win.PID != piPID {
			t.Fatalf("thisWindow(pi under claude) = %+v, %v; want pid %d (claude=%d)", win, err, piPID, claudePID)
		}
		if _, sess, err := thisSession(ctx); err != nil || sess != "pi-inner" {
			t.Fatalf("thisSession(pi under claude) = %q, %v; want pi-inner", sess, err)
		}
		if target, ok, err := v1DeliveryTarget(ctx, win.PID); err != nil || !ok || target.ID != "pi-inner" {
			t.Fatalf("v1DeliveryTarget(pi under claude) = %+v, %v, %v", target, ok, err)
		}
	})
}

func TestV1DeliveryTargetRejectsDeadOrForeignPiSession(t *testing.T) {
	deadCmd := exec.Command("true")
	if err := deadCmd.Run(); err != nil {
		t.Fatal(err)
	}
	deadPID := deadCmd.Process.Pid
	myWin, err := windowOf(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	clientPID, claudeWindowPID := spawnMockWindow(t, `(exec -a claude bash -c 'bash -c "echo \$\$ \$PPID; exec sleep 60" & wait' claude) & wait`)

	tests := []struct {
		name         string
		entryPID     int
		entryStarted int64
		invPID       int
		windowPID    int
	}{
		{
			name:         "dead pi pid",
			entryPID:     deadPID,
			entryStarted: myWin.Started,
			invPID:       os.Getpid(),
			windowPID:    os.Getpid(),
		},
		{
			name:         "reused pid wrong start time",
			entryPID:     os.Getpid(),
			entryStarted: myWin.Started - 60_000,
			invPID:       os.Getpid(),
			windowPID:    os.Getpid(),
		},
		{
			name:         "live pi owned by another window",
			entryPID:     os.Getpid(),
			entryStarted: myWin.Started,
			invPID:       clientPID,
			windowPID:    claudeWindowPID,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			agentCoreDir := t.TempDir()
			ctxBase := harness.WithAgentCoreDir(context.Background(), agentCoreDir)
			sock := "/tmp/stale-pi.sock"
			if _, err := harness.WriteAgentCoreSession(ctxBase, harness.AgentCoreSession{
				V:             1,
				ID:            "pi-stale",
				Harness:       "pi",
				PID:           tt.entryPID,
				PIDStartedMs:  tt.entryStarted,
				Cwd:           "/repo",
				DeliverSocket: &sock,
				StartedAt:     time.Now().UTC().Format(time.RFC3339Nano),
			}); err != nil {
				t.Fatal(err)
			}
			ctx := context.WithValue(ctxBase, invocationKey{}, &invocation{
				pid: tt.invPID,
				cwd: "/repo",
				env: map[string]string{
					"PI_SESSION_ID":          "pi-stale",
					"CLAUDE_CODE_SESSION_ID": "cc-real",
				},
			})
			if target, ok, err := v1DeliveryTarget(ctx, tt.windowPID); err != nil || ok {
				t.Fatalf("v1DeliveryTarget = %+v, %v, %v; want false, nil", target, ok, err)
			}
			if channelsOn(ctx, tt.windowPID) {
				t.Fatal("channelsOn = true, want false for dead or foreign pi session")
			}
		})
	}
}

func TestSessionEndMatchesPIDAndCreationTime(t *testing.T) {
	clientA, claudeA := spawnMockWindow(t, `(exec -a claude bash -c 'bash -c "echo \$\$ \$PPID; exec sleep 60" & wait' claude --channels plugin:cc-inbox@cc-inbox) & wait`)
	clientB, claudeB := spawnMockWindow(t, `(exec -a claude bash -c 'bash -c "echo \$\$ \$PPID; exec sleep 60" & wait' claude --channels plugin:cc-inbox@cc-inbox) & wait`)

	home := t.TempDir()
	configDir := t.TempDir()
	agentCoreDir := t.TempDir()
	cwd := t.TempDir()
	st, err := store.Open(context.Background(), home)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	ctxBase := harness.WithAgentCoreDir(harness.WithConfigDir(context.Background(), configDir), agentCoreDir)
	runAs := func(clientPID int, stdin string, args ...string) error {
		var out bytes.Buffer
		cmd := NewRootCmd() //nolint:contextcheck // the tree takes ctx from ExecuteContext, which contextcheck cannot follow.
		cmd.SetIn(strings.NewReader(stdin))
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(args)
		ctx := context.WithValue(ctxBase, invocationKey{}, &invocation{
			pid: clientPID,
			cwd: cwd,
			env: map[string]string{
				"CCI_HOME":                home,
				"CLAUDE_CONFIG_DIR":       configDir,
				"AGENT_CORE_SESSIONS_DIR": agentCoreDir,
				"CLAUDE_CODE_SESSION_ID":  "cc-resumed-1",
			},
			st: st,
		})
		return cmd.ExecuteContext(ctx)
	}

	startPayload, _ := json.Marshal(map[string]any{
		"session_id":      "cc-resumed-1",
		"cwd":             cwd,
		"hook_event_name": "SessionStart",
		"source":          "startup",
	})
	if err := runAs(clientA, string(startPayload), "hook", "session-start"); err != nil {
		t.Fatalf("window A session-start: %v", err)
	}
	if err := runAs(clientB, string(startPayload), "hook", "session-start"); err != nil {
		t.Fatalf("window B session-start: %v", err)
	}

	endPayload, _ := json.Marshal(map[string]any{
		"session_id":      "cc-resumed-1",
		"cwd":             cwd,
		"hook_event_name": "SessionEnd",
	})
	if err := runAs(clientA, string(endPayload), "hook", "session-end"); err != nil {
		t.Fatalf("window A late session-end: %v", err)
	}

	entry, ok, err := harness.AgentCoreSessionByID(ctxBase, "cc-resumed-1")
	if err != nil || !ok || entry.PID != claudeB {
		t.Fatalf("late SessionEnd from window A (%d) clobbered window B (%d): entry=%+v ok=%v err=%v", claudeA, claudeB, entry, ok, err)
	}

	tampered := entry
	tampered.PIDStartedMs -= 60_000
	if _, err := harness.WriteAgentCoreSession(ctxBase, tampered); err != nil {
		t.Fatal(err)
	}
	if err := runAs(clientB, string(endPayload), "hook", "session-end"); err != nil {
		t.Fatalf("window B mismatched start time session-end: %v", err)
	}
	if _, ok, err := harness.AgentCoreSessionByID(ctxBase, "cc-resumed-1"); err != nil || !ok {
		t.Fatalf("SessionEnd deleted entry despite mismatched pid_started_ms: ok=%v err=%v", ok, err)
	}

	if _, err := harness.WriteAgentCoreSession(ctxBase, entry); err != nil {
		t.Fatal(err)
	}
	if err := runAs(clientB, string(endPayload), "hook", "session-end"); err != nil {
		t.Fatalf("window B matching session-end: %v", err)
	}
	if _, ok, err := harness.AgentCoreSessionByID(ctxBase, "cc-resumed-1"); err != nil || ok {
		t.Fatalf("SessionEnd did not remove matching entry: ok=%v err=%v", ok, err)
	}
}

func TestClaudeStartupDoesNotOverrideFreshNativeStatus(t *testing.T) {
	clientPID, claudePID := spawnMockWindow(t, `(exec -a claude bash -c 'bash -c "echo \$\$ \$PPID; exec sleep 60" & wait' claude --channels plugin:cc-inbox@cc-inbox) & wait`)
	claudeWin, err := windowOf(claudePID)
	if err != nil {
		t.Fatal(err)
	}

	home := t.TempDir()
	configDir := t.TempDir()
	agentCoreDir := t.TempDir()
	cwd := t.TempDir()
	st, err := store.Open(context.Background(), home)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if err := os.MkdirAll(filepath.Join(configDir, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}
	t1 := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	t2 := time.Now().UTC().Add(time.Minute).Truncate(time.Millisecond)
	writeNative := func(status string, at time.Time) {
		raw, err := json.Marshal(map[string]any{
			"pid":                 claudeWin.PID,
			"sessionId":           "cc-status-1",
			"cwd":                 cwd,
			"procStart":           time.UnixMilli(claudeWin.Started).UTC().Format(time.ANSIC),
			"messagingSocketPath": "/tmp/cc-status-1.sock",
			"name":                "status-claude",
			"status":              status,
			"statusUpdatedAt":     at.UnixMilli(),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(configDir, "sessions", "cc.json"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeNative("idle", t1)

	ctxBase := harness.WithAgentCoreDir(harness.WithConfigDir(context.Background(), configDir), agentCoreDir)
	run := func(stdin string, args ...string) (string, error) {
		var out bytes.Buffer
		cmd := NewRootCmd() //nolint:contextcheck // the tree takes ctx from ExecuteContext, which contextcheck cannot follow.
		cmd.SetIn(strings.NewReader(stdin))
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(args)
		ctx := context.WithValue(ctxBase, invocationKey{}, &invocation{
			pid: clientPID,
			cwd: cwd,
			env: map[string]string{
				"CCI_HOME":                home,
				"CLAUDE_CONFIG_DIR":       configDir,
				"AGENT_CORE_SESSIONS_DIR": agentCoreDir,
				"CLAUDE_CODE_SESSION_ID":  "cc-status-1",
			},
			st: st,
		})
		err := cmd.ExecuteContext(ctx)
		return out.String(), err
	}

	payload, _ := json.Marshal(map[string]any{
		"session_id":      "cc-status-1",
		"cwd":             cwd,
		"hook_event_name": "SessionStart",
		"source":          "startup",
	})
	if out, err := run(string(payload), "hook", "session-start"); err != nil {
		t.Fatalf("hook session-start: %v (%s)", err, out)
	}

	entry, ok, err := harness.AgentCoreSessionByID(ctxBase, "cc-status-1")
	if err != nil || !ok {
		t.Fatalf("missing v1 entry: ok=%v err=%v", ok, err)
	}
	if entry.Status != "" {
		t.Fatalf("v1 entry wrote startup status snapshot %q, want empty", entry.Status)
	}

	writeNative("busy", t2)
	whoOut, err := run("", "who", "--json")
	if err != nil {
		t.Fatalf("who --json: %v (%s)", err, whoOut)
	}
	var found bool
	dec := json.NewDecoder(strings.NewReader(whoOut))
	for dec.More() {
		var r struct {
			Session  string    `json:"session"`
			Status   string    `json:"status"`
			StatusAt time.Time `json:"status_at"`
		}
		if err := dec.Decode(&r); err != nil {
			t.Fatalf("decode who --json (%s): %v", whoOut, err)
		}
		if r.Session == "cc-status-1" {
			found = true
			if r.Status != "busy" || !r.StatusAt.Equal(t2) {
				t.Fatalf("who row = %+v, want status=busy status_at=%v", r, t2)
			}
		}
	}
	if !found {
		t.Fatalf("cc-status-1 missing from who --json: %s", whoOut)
	}
}

func TestPiHooksWritePreserveAndRemoveRegistry(t *testing.T) {
	t.Run("plain pi session writes and removes pi harness entry", func(t *testing.T) {
		clientPID, piPID := spawnMockWindow(t, `(exec -a pi bash -c 'bash -c "echo \$\$ \$PPID; exec sleep 60" & wait' pi --mode rpc) & wait`)
		home := t.TempDir()
		configDir := t.TempDir()
		agentCoreDir := t.TempDir()
		cwd := t.TempDir()
		st, err := store.Open(context.Background(), home)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })

		ctxBase := harness.WithAgentCoreDir(harness.WithConfigDir(context.Background(), configDir), agentCoreDir)
		run := func(stdin string, args ...string) (string, error) {
			var out bytes.Buffer
			cmd := NewRootCmd() //nolint:contextcheck // the tree takes ctx from ExecuteContext, which contextcheck cannot follow.
			cmd.SetIn(strings.NewReader(stdin))
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			cmd.SetArgs(args)
			ctx := context.WithValue(ctxBase, invocationKey{}, &invocation{
				pid: clientPID,
				cwd: cwd,
				env: map[string]string{
					"CCI_HOME":                home,
					"CLAUDE_CONFIG_DIR":       configDir,
					"AGENT_CORE_SESSIONS_DIR": agentCoreDir,
					"PI_SESSION_ID":           "pi-plain-1",
				},
				st: st,
			})
			err := cmd.ExecuteContext(ctx)
			return out.String(), err
		}

		sessionFile := filepath.Join(cwd, "pi-plain-1.jsonl")
		startPayload, err := json.Marshal(map[string]any{
			"session_id":      "pi-plain-1",
			"cwd":             cwd,
			"transcript_path": sessionFile,
			"hook_event_name": "SessionStart",
			"source":          "startup",
			"harness":         "pi",
		})
		if err != nil {
			t.Fatal(err)
		}
		if out, err := run(string(startPayload), "hook", "session-start"); err != nil {
			t.Fatalf("hook session-start: %v (%s)", err, out)
		}

		entry, ok, err := harness.AgentCoreSessionByID(ctxBase, "pi-plain-1")
		if err != nil || !ok {
			t.Fatalf("pi registry entry missing: ok=%v err=%v", ok, err)
		}
		if entry.V != 1 || entry.Harness != "pi" || entry.PID != piPID || entry.DeliverSocket != nil || entry.SessionFile == nil || *entry.SessionFile != sessionFile {
			t.Fatalf("unexpected pi registry entry: %+v", entry)
		}

		whoOut, err := run("", "who", "--json")
		if err != nil {
			t.Fatalf("cci who --json: %v (%s)", err, whoOut)
		}
		if !strings.Contains(whoOut, "pi-plain-1") {
			t.Fatalf("cci who --json missing pi session: %s", whoOut)
		}

		endPayload, err := json.Marshal(map[string]any{
			"session_id":      "pi-plain-1",
			"cwd":             cwd,
			"hook_event_name": "SessionEnd",
			"harness":         "pi",
		})
		if err != nil {
			t.Fatal(err)
		}
		if out, err := run(string(endPayload), "hook", "session-end"); err != nil {
			t.Fatalf("hook session-end: %v (%s)", err, out)
		}
		if _, ok, err := harness.AgentCoreSessionByID(ctxBase, "pi-plain-1"); err != nil || ok {
			t.Fatalf("pi registry entry survived session-end: ok=%v err=%v", ok, err)
		}
	})

	t.Run("pi session preserves existing delivery socket and metadata across hooks", func(t *testing.T) {
		clientPID, piPID := spawnMockWindow(t, `(exec -a pi bash -c 'bash -c "echo \$\$ \$PPID; exec sleep 60" & wait' pi --mode rpc) & wait`)
		piWin, err := windowOf(piPID)
		if err != nil {
			t.Fatal(err)
		}
		home := t.TempDir()
		configDir := t.TempDir()
		agentCoreDir := t.TempDir()
		cwd := t.TempDir()
		st, err := store.Open(context.Background(), home)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })

		ctxBase := harness.WithAgentCoreDir(harness.WithConfigDir(context.Background(), configDir), agentCoreDir)
		deliverSock := "/tmp/pi-live-1.sock"
		rpcSock := "/tmp/pi-live-1.rpc.sock"
		startedAt := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano)
		if _, err := harness.WriteAgentCoreSession(ctxBase, harness.AgentCoreSession{
			V:              1,
			ID:             "pi-live-1",
			Harness:        "pi",
			PID:            piWin.PID,
			PIDStartedMs:   piWin.Started + 350,
			Cwd:            cwd,
			DeliverSocket:  &deliverSock,
			RPCSocket:      &rpcSock,
			StartedAt:      startedAt,
			HarnessVersion: "0.9.0",
			Name:           "pi",
			Status:         "idle",
			Meta:           map[string]any{"surface": "rpc"},
		}); err != nil {
			t.Fatal(err)
		}

		runAs := func(invPID int, stdin string, args ...string) (string, error) {
			var out bytes.Buffer
			cmd := NewRootCmd() //nolint:contextcheck // the tree takes ctx from ExecuteContext, which contextcheck cannot follow.
			cmd.SetIn(strings.NewReader(stdin))
			cmd.SetOut(&out)
			cmd.SetErr(&out)
			cmd.SetArgs(args)
			ctx := context.WithValue(ctxBase, invocationKey{}, &invocation{
				pid: invPID,
				cwd: cwd,
				env: map[string]string{
					"CCI_HOME":                home,
					"CLAUDE_CONFIG_DIR":       configDir,
					"AGENT_CORE_SESSIONS_DIR": agentCoreDir,
					"PI_SESSION_ID":           "pi-live-1",
				},
				st: st,
			})
			err := cmd.ExecuteContext(ctx)
			return out.String(), err
		}

		sessionFile := filepath.Join(cwd, "pi-live-1.jsonl")
		startPayload, err := json.Marshal(map[string]any{
			"session_id":      "pi-live-1",
			"cwd":             cwd,
			"transcript_path": sessionFile,
			"hook_event_name": "SessionStart",
			"source":          "startup",
			"harness":         "pi",
		})
		if err != nil {
			t.Fatal(err)
		}
		if out, err := runAs(clientPID, string(startPayload), "hook", "session-start"); err != nil {
			t.Fatalf("hook session-start: %v (%s)", err, out)
		}
		if out, err := runAs(1, string(startPayload), "hook", "announce"); err != nil {
			t.Fatalf("hook announce from warm worker: %v (%s)", err, out)
		}

		entry, ok, err := harness.AgentCoreSessionByID(ctxBase, "pi-live-1")
		if err != nil || !ok {
			t.Fatalf("pi registry entry missing after hooks: ok=%v err=%v", ok, err)
		}
		if entry.Harness != "pi" || entry.PID != piWin.PID || entry.StartedAt != startedAt || entry.DeliverSocketPath() != deliverSock || entry.RPCSocket == nil || *entry.RPCSocket != rpcSock || entry.Status != "idle" || entry.Name != "pi" || entry.HarnessVersion != "0.9.0" || entry.Meta["surface"] != "rpc" || entry.SessionFilePath() != sessionFile {
			t.Fatalf("pi registry entry fields were clobbered: %+v", entry)
		}

		entry.PIDStartedMs = piWin.Started - 350
		if _, err := harness.WriteAgentCoreSession(ctxBase, entry); err != nil {
			t.Fatal(err)
		}

		endPayload, err := json.Marshal(map[string]any{
			"session_id":      "pi-live-1",
			"cwd":             cwd,
			"hook_event_name": "SessionEnd",
			"harness":         "pi",
		})
		if err != nil {
			t.Fatal(err)
		}
		if out, err := runAs(1, string(endPayload), "hook", "session-end"); err != nil {
			t.Fatalf("hook session-end from warm worker: %v (%s)", err, out)
		}
		if _, ok, err := harness.AgentCoreSessionByID(ctxBase, "pi-live-1"); err != nil || ok {
			t.Fatalf("pi registry entry survived warm-worker session-end: ok=%v err=%v", ok, err)
		}
	})
}
