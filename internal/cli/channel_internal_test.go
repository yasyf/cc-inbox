package cli

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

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
	if _, err := runAs("claim", "--ref", "stack:sandsql/plat-usw2-staging", "--wake"); err == nil {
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
	if _, err := runAs("claim", "--ref", "stack:sandsql/plat-usw2-staging", "--wake"); err != nil {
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
	if out, err := runAs("claim", "--stack", "api/plat-usw2-prod", "--wake"); err != nil || out != "owns stack:api/plat-usw2-prod\n" {
		t.Fatalf("claim --wake with PeerMail subscription = %q, %v", out, err)
	}

	if _, err := st.Unsubscribe(context.Background(), window); err != nil {
		t.Fatal(err)
	}
	if out, err := runAs("claim", "--stack", "sandsql/plat-usw2-staging", "--wake"); err != nil || out != "owns stack:sandsql/plat-usw2-staging\n" {
		t.Fatalf("claim --wake in an unsubscribed channeled window = %q, %v", out, err)
	}
	sub, ok, err := st.SessionSubscription(context.Background(), sessionID)
	if err != nil || !ok || !sub.PeerOnly() || sub.Window != window {
		t.Fatalf("subscription created by claim --wake = %+v %v %v; want PeerMail for %+v", sub, ok, err, window)
	}

	if err := os.WriteFile(statePath, []byte(`{"respawnFlags":["--name","no-channel"]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := runAs("claim", "--stack", "api/plat-usw2-prod", "--wake"); err == nil {
		t.Fatal("claim --wake succeeded when PeerMail window lacks --channels")
	} else if !strings.Contains(err.Error(), "--channels plugin:cc-inbox@cc-inbox") || !strings.Contains(err.Error(), "cci watch") {
		t.Fatalf("claim --wake error = %v, want launch flag and cci watch advice", err)
	}
}
