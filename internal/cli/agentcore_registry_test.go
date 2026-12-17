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
		cmd := NewRootCmd()
		cmd.SetIn(strings.NewReader(stdin))
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(args)
		ctx := context.WithValue(ctxBase, invocationKey{}, &invocation{
			pid: clientPID,
			cwd: cwd,
			env: map[string]string{
				"CCI_HOME":               home,
				"CLAUDE_CONFIG_DIR":      configDir,
				"AGENT_CORE_SESSIONS_DIR": agentCoreDir,
				"CLAUDE_CODE_SESSION_ID": ccSession,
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
