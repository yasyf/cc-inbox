package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/harness"
	"github.com/yasyf/cc-inbox/internal/store"
)

func TestChannelArgsReadOnlyTheChannelFlags(t *testing.T) {
	for _, tt := range []struct {
		args []string
		want bool
	}{
		{[]string{"claude", "--channels", "plugin:cc-review@cc-review", "plugin:cc-inbox@cc-inbox", "--resume", "s1"}, true},
		{[]string{"claude", "--channels=plugin:cc-slack@cc-slack,plugin:cc-inbox@skills"}, true},
		{[]string{"claude", "--dangerously-load-development-channels", "plugin:cc-inbox@dev"}, true},
		{[]string{"claude", "--resume", "s1"}, false},
		{[]string{"claude", "--channels", "plugin:cc-slack@cc-slack", "--model", "opus", "plugin:cc-inbox@cc-inbox"}, false},
	} {
		if got := slices.Contains(channelArgs(tt.args), "plugin:cc-inbox@"); got != tt.want {
			t.Fatalf("channelArgs(%q) carries cc-inbox = %v, want %v", tt.args, got, tt.want)
		}
	}
}

func TestEachBgSessionUnderOneClaudeDaemonIsItsOwnWindow(t *testing.T) {
	daemon := exec.Command("bash", "-c", `for i in 1 2; do (exec -a "claude bg-spare" bash -c 'bash -c "echo \$\$ \$PPID; exec sleep 60" & wait') & done; wait`)
	daemon.Args[0] = "/Users/me/.local/bin/claude"
	daemon.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	out, err := daemon.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := daemon.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(-daemon.Process.Pid, syscall.SIGKILL)
		_ = daemon.Wait()
	})
	lines := bufio.NewScanner(out)
	for range 2 {
		var client, session int
		if !lines.Scan() {
			t.Fatalf("the process tree printed no pids: %v", lines.Err())
		}
		if _, err := fmt.Sscan(lines.Text(), &client, &session); err != nil {
			t.Fatal(err)
		}
		window, err := thisWindow(context.WithValue(context.Background(), invocationKey{}, &invocation{pid: client}))
		if err != nil {
			t.Fatal(err)
		}
		if window.PID != session {
			t.Fatalf("the window of client %d is pid %d, want its claude bg-spare session %d, not the daemon %d", client, window.PID, session, daemon.Process.Pid)
		}
	}
}

func TestHasChannelReadsBgSpareJobFlags(t *testing.T) {
	configDir := t.TempDir()
	sessionsDir := filepath.Join(configDir, "sessions")
	for _, dir := range []string{
		sessionsDir,
		filepath.Join(configDir, "jobs", "6932b560"),
		filepath.Join(configDir, "jobs", "1cda365a"),
		filepath.Join(configDir, "jobs", "deadbeef"),
	} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	writeFile := func(path, body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeFile(filepath.Join(sessionsDir, "1001.json"), `{"pid":1001,"sessionId":"6932b560-6458-4c10-b901-52e6c3fc90f5","kind":"bg"}`)
	writeFile(filepath.Join(configDir, "jobs", "6932b560", "state.json"), `{"respawnFlags":["--name","lane-a","--channels","plugin:cc-inbox@cc-inbox"]}`)
	writeFile(filepath.Join(sessionsDir, "1002.json"), `{"pid":1002,"sessionId":"1cda365a-6557-423b-a3c5-c87646f48c70","kind":"bg"}`)
	writeFile(filepath.Join(configDir, "jobs", "1cda365a", "state.json"), `{"respawnFlags":["--name","lane-b","--model","opus"]}`)
	writeFile(filepath.Join(sessionsDir, "1003.json"), `{"pid":1003,"sessionId":"deadbeef-0000-0000-0000-000000000000","kind":"bg"}`)
	writeFile(filepath.Join(configDir, "jobs", "deadbeef", "state.json"), `{"respawnFlags":["--dangerously-load-development-channels","plugin:cc-inbox@dev"]}`)

	ctx := harness.WithConfigDir(context.Background(), configDir)
	for _, tt := range []struct {
		name string
		pid  int
		args []string
		want bool
	}{
		{"argv channels", 2000, []string{"claude", "--channels", "plugin:cc-inbox@cc-inbox"}, true},
		{"bg-spare with channels in job state", 1001, []string{"claude bg-spare", "--bg-spare", "/tmp/claim.sock"}, true},
		{"bg-spare equals form with dev channels", 1003, []string{"claude bg-spare", "--bg-spare=/tmp/claim.sock"}, true},
		{"bg-spare without channels in job state", 1002, []string{"claude bg-spare", "--bg-spare", "/tmp/claim.sock"}, false},
		{"bg-spare missing session file", 9999, []string{"claude bg-spare", "--bg-spare", "/tmp/claim.sock"}, false},
		{"non-bg process ignores job state", 1001, []string{"claude", "--resume", "6932b560"}, false},
	} {
		if got := hasChannel(ctx, tt.pid, tt.args); got != tt.want {
			t.Errorf("%s: hasChannel = %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestSubscribeRefusesUnchanneledWindowAndAcceptsBgSpareWithChannel(t *testing.T) {
	daemon := exec.Command("bash", "-c", `(exec -a "claude bg-spare" bash -c 'bash -c "echo \$\$ \$PPID; exec sleep 60" & wait' "claude bg-spare" --bg-spare /tmp/claim.sock) & wait`)
	daemon.Args[0] = "/Users/me/.local/bin/claude"
	daemon.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	pipe, err := daemon.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := daemon.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(-daemon.Process.Pid, syscall.SIGKILL)
		_ = daemon.Wait()
	})
	lines := bufio.NewScanner(pipe)
	if !lines.Scan() {
		t.Fatalf("the process tree printed no pids: %v", lines.Err())
	}
	var client, session int
	if _, err := fmt.Sscan(lines.Text(), &client, &session); err != nil {
		t.Fatal(err)
	}

	home := t.TempDir()
	configDir := t.TempDir()
	sessionID := "1cda365a-6557-423b-a3c5-c87646f48c70"
	sessionsDir := filepath.Join(configDir, "sessions")
	jobDir := filepath.Join(configDir, "jobs", sessionID[:8])
	for _, dir := range []string{sessionsDir, jobDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(sessionsDir, fmt.Sprintf("%d.json", session)), fmt.Appendf(nil, `{"pid":%d,"sessionId":%q,"kind":"bg"}`, session, sessionID), 0o600); err != nil {
		t.Fatal(err)
	}
	statePath := filepath.Join(jobDir, "state.json")
	if err := os.WriteFile(statePath, []byte(`{"respawnFlags":["--name","chain-unheld-staging"]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(context.Background(), home)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cwd := t.TempDir()
	runAs := func(args ...string) (string, error) {
		var out bytes.Buffer
		cmd := NewRootCmd()
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(args)
		ctx := context.WithValue(harness.WithConfigDir(context.Background(), configDir), invocationKey{}, &invocation{
			pid: client,
			cwd: cwd,
			env: map[string]string{
				"CCI_HOME":               home,
				"CLAUDE_CONFIG_DIR":      configDir,
				"CLAUDE_CODE_SESSION_ID": sessionID,
			},
			st: st,
		})
		err := cmd.ExecuteContext(ctx)
		return out.String(), err
	}

	if _, err := runAs("subscribe", "--drive", "release", "--reader", "chain-unheld-staging", "--kind", "release"); err == nil {
		t.Fatal("subscribe succeeded in a window without --channels")
	} else if !strings.Contains(err.Error(), "--channels plugin:cc-inbox@cc-inbox") || !strings.Contains(err.Error(), "cci watch") {
		t.Fatalf("subscribe error = %v, want launch flag and cci watch advice", err)
	}
	if _, ok, err := st.SessionSubscription(context.Background(), sessionID); err != nil || ok {
		t.Fatalf("refused subscribe stored a subscription: ok=%v err=%v", ok, err)
	}
	if _, err := runAs("claim", "--ref", "stack:storage/core-usw2-staging", "--wake"); err == nil {
		t.Fatal("claim --wake succeeded in a window without --channels")
	} else if !strings.Contains(err.Error(), "--channels plugin:cc-inbox@cc-inbox") || !strings.Contains(err.Error(), "cci watch") {
		t.Fatalf("claim --wake error = %v, want launch flag and cci watch advice", err)
	}

	if err := os.WriteFile(statePath, []byte(`{"respawnFlags":["--name","chain-unheld-staging","--channels","plugin:cc-inbox@cc-inbox"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := runAs("subscribe", "--drive", "release", "--reader", "chain-unheld-staging", "--kind", "release")
	if err != nil {
		t.Fatalf("subscribe in a bg-spare window with --channels failed: %v", err)
	}
	if strings.Contains(out, "when this session was launched") {
		t.Fatalf("subscribe output still hedged on --channels: %q", out)
	}
	if sub, ok, err := st.SessionSubscription(context.Background(), sessionID); err != nil || !ok || sub.Reader != "chain-unheld-staging" {
		t.Fatalf("stored subscription = %+v %v %v", sub, ok, err)
	}
	if _, err := runAs("claim", "--ref", "stack:storage/core-usw2-staging", "--wake"); err != nil {
		t.Fatalf("claim --wake in a subscribed bg-spare window failed: %v", err)
	}
	if _, err := runAs("unsubscribe"); err != nil {
		t.Fatalf("unsubscribe: %v", err)
	}
	if _, err := runAs("subscribe"); err != nil {
		t.Fatalf("subscribe without flags failed: %v", err)
	}
	if sub, ok, err := st.SessionSubscription(context.Background(), sessionID); err != nil || !ok || sub.Reader != "chain-unheld-staging" || sub.Drive != "release" {
		t.Fatalf("stored default subscription = %+v %v %v", sub, ok, err)
	}
}

func TestClaimWakeWorksWithPeerMailOrChanneledWindowWithoutSubscribe(t *testing.T) {
	daemon := exec.Command("bash", "-c", `(exec -a "claude bg-spare" bash -c 'bash -c "echo \$\$ \$PPID; exec sleep 60" & wait' "claude bg-spare" --bg-spare /tmp/claim.sock) & wait`)
	daemon.Args[0] = "/Users/me/.local/bin/claude"
	daemon.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	pipe, err := daemon.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := daemon.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(-daemon.Process.Pid, syscall.SIGKILL)
		_ = daemon.Wait()
	})
	lines := bufio.NewScanner(pipe)
	if !lines.Scan() {
		t.Fatalf("the process tree printed no pids: %v", lines.Err())
	}
	var client, session int
	if _, err := fmt.Sscan(lines.Text(), &client, &session); err != nil {
		t.Fatal(err)
	}

	home := t.TempDir()
	configDir := t.TempDir()
	sessionID := "085e175a-d7bc-42e1-b209-10acc5267efc"
	sessionsDir := filepath.Join(configDir, "sessions")
	jobDir := filepath.Join(configDir, "jobs", sessionID[:8])
	for _, dir := range []string{sessionsDir, jobDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(sessionsDir, fmt.Sprintf("%d.json", session)), fmt.Appendf(nil, `{"pid":%d,"sessionId":%q,"kind":"bg"}`, session, sessionID), 0o600); err != nil {
		t.Fatal(err)
	}
	statePath := filepath.Join(jobDir, "state.json")
	if err := os.WriteFile(statePath, []byte(`{"respawnFlags":["--channels","plugin:cc-inbox@cc-inbox"]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(context.Background(), home)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cwd := t.TempDir()
	runAs := func(args ...string) (string, error) {
		var out bytes.Buffer
		cmd := NewRootCmd()
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(args)
		ctx := context.WithValue(harness.WithConfigDir(context.Background(), configDir), invocationKey{}, &invocation{
			pid: client,
			cwd: cwd,
			env: map[string]string{
				"CCI_HOME":               home,
				"CLAUDE_CONFIG_DIR":      configDir,
				"CLAUDE_CODE_SESSION_ID": sessionID,
			},
			st: st,
		})
		err := cmd.ExecuteContext(ctx)
		return out.String(), err
	}

	window, err := windowOf(session)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Subscribe(context.Background(), store.PeerMail(sessionID, window)); err != nil {
		t.Fatal(err)
	}
	if out, err := runAs("claim", "--stack", "api/core-usw2-prod", "--wake"); err != nil || out != "owns stack:api/core-usw2-prod\n" {
		t.Fatalf("claim --wake with PeerMail subscription = %q, %v", out, err)
	}

	if _, err := st.Unsubscribe(context.Background(), window); err != nil {
		t.Fatal(err)
	}
	if out, err := runAs("claim", "--stack", "storage/core-usw2-staging", "--wake"); err != nil || out != "owns stack:storage/core-usw2-staging\n" {
		t.Fatalf("claim --wake in an unsubscribed channeled window = %q, %v", out, err)
	}
	sub, ok, err := st.SessionSubscription(context.Background(), sessionID)
	if err != nil || !ok || !sub.PeerOnly() || sub.Window != window {
		t.Fatalf("subscription created by claim --wake = %+v %v %v; want PeerMail for %+v", sub, ok, err, window)
	}

	if err := os.WriteFile(statePath, []byte(`{"respawnFlags":["--name","no-channel"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := runAs("claim", "--stack", "api/core-usw2-prod", "--wake"); err == nil {
		t.Fatal("claim --wake succeeded when PeerMail window lacks --channels")
	} else if !strings.Contains(err.Error(), "--channels plugin:cc-inbox@cc-inbox") || !strings.Contains(err.Error(), "cci watch") {
		t.Fatalf("claim --wake error = %v, want launch flag and cci watch advice", err)
	}
}

func TestClaudeCodeSessionStartWhoAndHTTPMCPWorkViaFallbacks(t *testing.T) {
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
		t.Fatalf("the process tree printed no pids: %v", lines.Err())
	}
	var clientPID, claudePID int
	if _, err := fmt.Sscan(lines.Text(), &clientPID, &claudePID); err != nil {
		t.Fatal(err)
	}

	window, err := windowOf(claudePID)
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	configDir := t.TempDir()
	cwd := t.TempDir()
	sessionsDir := filepath.Join(configDir, "sessions")
	if err := os.MkdirAll(sessionsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sessionID := "abcd1234-5678-4000-8000-000000000001"
	sock := "/tmp/claude-fallback.sock"
	entry, err := json.Marshal(map[string]any{
		"pid":                 window.PID,
		"sessionId":           sessionID,
		"cwd":                 cwd,
		"procStart":           time.UnixMilli(window.Started).UTC().Format(time.ANSIC),
		"messagingSocketPath": sock,
		"name":                "fallback-cc",
		"status":              "idle",
		"statusUpdatedAt":     time.Now().UnixMilli(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sessionsDir, fmt.Sprintf("%d.json", window.PID)), entry, 0o600); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(t.Context(), home)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	runAs := func(stdin string, args ...string) (string, error) {
		var out bytes.Buffer
		cmd := NewRootCmd()
		cmd.SetIn(strings.NewReader(stdin))
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(args)
		ctx := context.WithValue(harness.WithConfigDir(t.Context(), configDir), invocationKey{}, &invocation{
			pid: clientPID,
			cwd: cwd,
			env: map[string]string{
				"CCI_HOME":               home,
				"CLAUDE_CONFIG_DIR":      configDir,
				"CLAUDE_CODE_SESSION_ID": sessionID,
			},
			st: st,
		})
		err := cmd.ExecuteContext(ctx)
		return out.String(), err
	}

	payload, err := json.Marshal(map[string]any{
		"session_id":      sessionID,
		"cwd":             cwd,
		"hook_event_name": "SessionStart",
		"source":          "startup",
	})
	if err != nil {
		t.Fatal(err)
	}
	if out, err := runAs(string(payload), "hook", "session-start"); err != nil {
		t.Fatalf("hook session-start: %v (%s)", err, out)
	}
	if sub, ok, err := st.SessionSubscription(t.Context(), sessionID); err != nil || !ok || !sub.PeerOnly() || sub.Window != window {
		t.Fatalf("session-start subscription = %+v %v %v; want PeerMail for %+v", sub, ok, err, window)
	}

	whoOut, err := runAs("", "who")
	if err != nil {
		t.Fatalf("cci who: %v (%s)", err, whoOut)
	}
	if !strings.Contains(whoOut, "fallback-cc") || !strings.Contains(whoOut, "session=abcd1234") || !strings.Contains(whoOut, "-> uds:"+sock) {
		t.Fatalf("cci who = %q, want fallback-cc, session=abcd1234 and uds:%s", whoOut, sock)
	}

	if err := st.BindLane(t.Context(), store.PeerKey{Session: sessionID}, "d", "desk", time.Now()); err != nil {
		t.Fatal(err)
	}
	body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"post","arguments":{"kind":"note","text":"from claude fallback"}}}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set(ToolsPIDHeader, strconv.Itoa(clientPID))
	req.Header.Set(ToolsEnvHeader+"CLAUDE_CONFIG_DIR", configDir)
	rec := httptest.NewRecorder()
	ToolsHandler(t.Context(), st, home).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("ToolsHandler status = %d %q, want 200", rec.Code, rec.Body.String())
	}
	var reply struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &reply); err != nil {
		t.Fatalf("decode ToolsHandler reply (%s): %v", rec.Body.String(), err)
	}
	if reply.Result.IsError || len(reply.Result.Content) == 0 || reply.Result.Content[0].Text != "1" {
		t.Fatalf("ToolsHandler reply = %+v (%s), want seq 1", reply, rec.Body.String())
	}
	got, err := st.Get(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if got.Drive != "d" || got.Lane != "desk" || got.Text != "from claude fallback" {
		t.Fatalf("posted record = %+v, want drive=d lane=desk", got)
	}
}
