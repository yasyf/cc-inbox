package cli_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/process"

	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
)

func TestWhoFoldsAgentAndIdleRowsIntoACount(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	window := func(pid int) (int, int64) {
		t.Helper()
		p, err := process.NewProcess(int32(pid)) //nolint:gosec // G115: OS pids fit in int32.
		if err != nil {
			t.Fatal(err)
		}
		started, err := p.CreateTime()
		if err != nil {
			t.Fatal(err)
		}
		return pid, started
	}
	ctx := context.Background()
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	builder := store.PeerKey{Session: "aaaa1111-root", Agent: "abuilder-1"}
	if err := st.BindLane(ctx, builder, "d", "builder", time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, p := range []store.Peer{
		{Session: "aaaa1111-root", Role: peers.RoleRoot},
		{Session: builder.Session, Agent: builder.Agent, AgentName: "builder", Role: peers.RoleAgent},
		{Session: "aaaa1111-root", Agent: "ahelper-1", Role: peers.RoleAgent},
		{Session: "aaaa1111-root", Agent: "aflow-1", AgentName: "apply:api", Role: peers.RoleWorkflow},
	} {
		p.PID, p.PIDStarted = window(os.Getpid())
		if _, err := st.Announce(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	st.Now = func() time.Time { return time.Now().Add(-2 * time.Hour) }
	idle := store.Peer{Session: "bbbb2222-idle", Role: peers.RoleSession}
	idle.PID, idle.PIDStarted = window(os.Getppid())
	if _, err := st.Announce(ctx, idle); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := run(t, "who")
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if err != nil || len(lines) != 3 || !strings.Contains(out, "session=aaaa1111\n") || !strings.Contains(out, " lane=builder ") ||
		lines[2] != "+3 more: 2 subagents or workflow agents holding no lane, 1 idle over an hour; --role agent, --role workflow or --all lists them" {
		t.Fatalf("who = %q, %v; want the root, the builder lane and one count line", out, err)
	}
	if out, err := run(t, "who", "--role", "agent"); err != nil || !strings.Contains(out, "/ahelper-1") || strings.Contains(out, "more:") {
		t.Fatalf("who --role agent = %q, %v", out, err)
	}
	if out, err := run(t, "who", "--all"); err != nil || strings.Count(out, "\n") != 5 || strings.Contains(out, "more:") {
		t.Fatalf("who --all = %q, %v; want every row", out, err)
	}
}

func TestWhoFoldsDaemonRowsAndListsThemWithRoleFilter(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	window := func(pid int) (int, int64) {
		t.Helper()
		p, err := process.NewProcess(int32(pid))
		if err != nil {
			t.Fatal(err)
		}
		started, err := p.CreateTime()
		if err != nil {
			t.Fatal(err)
		}
		return pid, started
	}
	ctx := t.Context()
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	root := store.Peer{Session: "aaaa1111-root", Role: peers.RoleRoot}
	root.PID, root.PIDStarted = window(os.Getpid())
	if _, err := st.Announce(ctx, root); err != nil {
		t.Fatal(err)
	}
	st.Now = func() time.Time { return time.Now().Add(-2 * time.Hour) }
	daemon := store.Peer{Session: "dddd4444-daemon", Role: peers.RoleDaemon, Tags: []string{"reads:worker@demo"}}
	daemon.PID, daemon.PIDStarted = window(os.Getppid())
	if _, err := st.Announce(ctx, daemon); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	out, err := run(t, "who")
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	if err != nil || len(lines) != 2 || !strings.Contains(lines[0], "session=aaaa1111") ||
		lines[1] != "+1 more: 0 subagents or workflow agents holding no lane, 0 idle over an hour, 1 daemons; --role agent, --role workflow, --role daemon or --all lists them" {
		t.Fatalf("who = %q, %v; want root and one folded daemon", out, err)
	}
	if out, err := run(t, "who", "--role", "daemon"); err != nil || !strings.Contains(out, "session=dddd4444") || !strings.Contains(out, "#reads:worker@demo") || strings.Contains(out, "more:") {
		t.Fatalf("who --role daemon = %q, %v", out, err)
	}
	if out, err := run(t, "who", "--drive", "demo"); err != nil || strings.Contains(out, "dddd4444") {
		t.Fatalf("who --drive demo = %q, %v; want unbound daemon excluded", out, err)
	}
	if out, err := run(t, "who", "--all"); err != nil || strings.Count(out, "\n") != 2 || strings.Contains(out, "more:") {
		t.Fatalf("who --all = %q, %v; want both rows", out, err)
	}
}
