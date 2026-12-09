package cli

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/cobra"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/render"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func cleanPeerEnv(t *testing.T) {
	t.Helper()
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	for _, name := range []string{cciSessionEnv, grokSessionEnv, sessionEnv, codexSessionEnv, cursorConversationEnv, cursorAgentSocketEnv, sessionLeaseEnv, agentEnv, driveEnv} {
		t.Setenv(name, "")
	}
}

func runSplit(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	var out, errOut bytes.Buffer
	root := NewRootCmd()
	root.SetOut(&out)
	root.SetErr(&errOut)
	root.SetArgs(args)
	err := root.Execute()
	return out.String(), errOut.String(), err
}

func postWithStore(t *testing.T, st *store.Store, args ...string) (string, string, error) {
	t.Helper()
	cmd, plan := postCommand()
	cmd.RunE = func(cmd *cobra.Command, operands []string) error {
		p, err := plan(cmd, st, operands, st.Now())
		if err != nil {
			return err
		}
		return commitPosts(cmd, st, []postPlan{p})
	}
	var out, errOut bytes.Buffer
	root := rootCommand()
	root.AddCommand(cmd)
	root.SetArgs(append([]string{"post"}, args...))
	root.SetOut(&out)
	root.SetErr(&errOut)
	err := root.Execute()
	return out.String(), errOut.String(), err
}

func bindAndAnnounce(t *testing.T, st *store.Store, k store.PeerKey, drive, lane string) {
	t.Helper()
	ctx := context.Background()
	if err := st.BindLane(ctx, k, drive, lane, st.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Announce(ctx, store.Peer{Session: k.Session, Agent: k.Agent}); err != nil {
		t.Fatal(err)
	}
}

func TestUnreadLaneWarning(t *testing.T) {
	tests := []struct {
		name  string
		args  []string
		exact bool
		setup func(t *testing.T, st *store.Store, clock *testutil.Clock) (wantOut, wantErr string, wantSeq int64, wantTo []string)
	}{
		{
			name:  "registered then gone",
			args:  []string{"--drive", "ccu", "--lane", "operator", "--kind", "go", "--to", "fix-landing", "land #42"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, clock *testutil.Clock) (string, string, int64, []string) {
				testutil.Post(t, st, store.Record{Drive: "ccu", Lane: "fix-landing", Kind: kinds.State, Text: "fix-landing up"})
				bindAndAnnounce(t, st, store.PeerKey{Session: "fix-sess", Agent: "afix"}, "ccu", "fix-landing")
				seen := clock.Now()
				clock.Advance(peers.StaleAfter + time.Minute)
				warn := "cci: --to fix-landing: no live session reads fix-landing on drive ccu, last seen " + render.Stamp(seen, clock.Now()) + "; the record is stored and waits until one subscribes\n"
				return "#2\n", warn, 2, []string{"fix-landing"}
			},
		},
		{
			name:  "live numbered lane answers stem",
			args:  []string{"--drive", "ccu", "--lane", "root", "--kind", "note", "--to", "sv", "pool word"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, _ *testutil.Clock) (string, string, int64, []string) {
				bindAndAnnounce(t, st, store.PeerKey{Session: "sv-sess", Agent: "asv4"}, "ccu", "sv-4")
				return "#1\n", "", 1, []string{"sv"}
			},
		},
		{
			name:  "remote node newest record stays silent",
			args:  []string{"--drive", "ccu", "--lane", "root", "--kind", "note", "--to", "remote-lane", "hi remote"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, clock *testutil.Clock) (string, string, int64, []string) {
				if _, err := st.Apply(context.Background(), []store.Row{{Origin: "bbbbbbbbbbbbbbbb", OriginSeq: 1, Drive: "ccu", Lane: "remote-lane", Kind: kinds.State, At: clock.Now(), Text: "remote up", Source: "post"}}, nil); err != nil {
					t.Fatal(err)
				}
				return "#2\n", "", 2, []string{"remote-lane"}
			},
		},
		{
			name:  "newer local record with gone session warns with last seen",
			args:  []string{"--drive", "ccu", "--lane", "root", "--kind", "note", "--to", "remote-lane", "still there?"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, clock *testutil.Clock) (string, string, int64, []string) {
				if _, err := st.Apply(context.Background(), []store.Row{{Origin: "bbbbbbbbbbbbbbbb", OriginSeq: 1, Drive: "ccu", Lane: "remote-lane", Kind: kinds.State, At: clock.Now(), Text: "remote up", Source: "post"}}, nil); err != nil {
					t.Fatal(err)
				}
				clock.Advance(time.Minute)
				testutil.Post(t, st, store.Record{Drive: "ccu", Lane: "remote-lane", Kind: kinds.State, Text: "local up"})
				bindAndAnnounce(t, st, store.PeerKey{Session: "remote-local-sess", Agent: "arl"}, "ccu", "remote-lane")
				seen := clock.Now()
				clock.Advance(peers.StaleAfter + time.Minute)
				warn := "cci: --to remote-lane: no live session reads remote-lane on drive ccu, last seen " + render.Stamp(seen, clock.Now()) + "; the record is stored and waits until one subscribes\n"
				return "#3\n", warn, 3, []string{"remote-lane"}
			},
		},
		{
			name: "never seen",
			args: []string{"--drive", "ccu", "--lane", "root", "--kind", "note", "--to", "ghost", "anyone?"},
			setup: func(_ *testing.T, _ *store.Store, _ *testutil.Clock) (string, string, int64, []string) {
				warn := "cci: --to ghost: no live session reads ghost on drive ccu, never seen; the record is stored and waits until one subscribes\n"
				return "#1\n", warn, 1, []string{"ghost"}
			},
		},
		{
			name:  "lane@drive with dead reader",
			args:  []string{"--drive", "other", "--lane", "worker", "--kind", "report", "--to", "operator@ccu", "finished"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, clock *testutil.Clock) (string, string, int64, []string) {
				bindAndAnnounce(t, st, store.PeerKey{Session: "op-sess", Agent: "aop"}, "ccu", "operator")
				seen := clock.Now()
				clock.Advance(peers.StaleAfter + time.Minute)
				warn := "cci: --to operator@ccu: no live session reads operator on drive ccu, last seen " + render.Stamp(seen, clock.Now()) + "; the record is stored and waits until one subscribes\n"
				return "#1\n", warn, 1, []string{"operator@ccu"}
			},
		},
		{
			name:  "lane@drive with live reader",
			args:  []string{"--drive", "other", "--lane", "worker", "--kind", "report", "--to", "operator@ccu", "finished"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, _ *testutil.Clock) (string, string, int64, []string) {
				bindAndAnnounce(t, st, store.PeerKey{Session: "op-sess", Agent: "aop"}, "ccu", "operator")
				return "#1\n", "", 1, []string{"operator@ccu"}
			},
		},
		{
			name:  "stood-down lane with live successor",
			args:  []string{"--drive", "other", "--lane", "worker", "--kind", "report", "--to", "old-desk@ccu", "for old desk"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, _ *testutil.Clock) (string, string, int64, []string) {
				testutil.Post(t, st, store.Record{Drive: "ccu", Lane: "old-desk", Kind: kinds.State, Text: "old up"})
				testutil.Post(t, st, store.Record{Drive: "ccu", Lane: "root", Kind: kinds.StandDown, To: []string{"old-desk"}, Fields: store.Fields{Attrs: map[string]string{"successor": "new-desk"}}, Text: "replaced"})
				bindAndAnnounce(t, st, store.PeerKey{Session: "new-sess", Agent: "anew"}, "ccu", "new-desk")
				return "#3\n", "", 3, []string{"old-desk@ccu", "new-desk@ccu"}
			},
		},
		{
			name:  "stand-down skips unread warning",
			args:  []string{"--drive", "ccu", "--lane", "root", "--kind", "stand-down", "--to", "ghost", "done"},
			exact: true,
			setup: func(_ *testing.T, _ *store.Store, _ *testutil.Clock) (string, string, int64, []string) {
				return "#1\n", "", 1, []string{"ghost"}
			},
		},
		{
			name:  "reply implied by --re with no --to stays silent",
			args:  []string{"--drive", "ccu", "--lane", "root", "--kind", "answer", "--re", "1", "ok"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, _ *testutil.Clock) (string, string, int64, []string) {
				testutil.Post(t, st, store.Record{Drive: "ccu", Lane: "script-lane", Kind: kinds.Ask, Text: "status?"})
				return "#2\n", "", 2, []string{"script-lane"}
			},
		},
		{
			name:  "live reads tag silences warning without heartbeat",
			args:  []string{"--drive", "demo", "--lane", "root", "--kind", "note", "--to", "worker", "hello"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, clock *testutil.Clock) (string, string, int64, []string) {
				win, err := windowOf(os.Getpid())
				if err != nil {
					t.Fatal(err)
				}
				if _, err := st.Announce(context.Background(), store.Peer{Session: "daemon-1", Role: peers.RoleDaemon, Tags: []string{"reads:worker@demo"}, PID: win.PID, PIDStarted: win.Started}); err != nil {
					t.Fatal(err)
				}
				clock.Advance(24 * time.Hour)
				return "#1\n", "", 1, []string{"worker"}
			},
		},
		{
			name:  "live reads tag silences cross-drive target",
			args:  []string{"--drive", "other", "--lane", "root", "--kind", "note", "--to", "worker@demo", "hello"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, _ *testutil.Clock) (string, string, int64, []string) {
				win, err := windowOf(os.Getpid())
				if err != nil {
					t.Fatal(err)
				}
				if _, err := st.Announce(context.Background(), store.Peer{Session: "daemon-1", Role: peers.RoleDaemon, Tags: []string{"reads:worker@demo"}, PID: win.PID, PIDStarted: win.Started}); err != nil {
					t.Fatal(err)
				}
				return "#1\n", "", 1, []string{"worker@demo"}
			},
		},
		{
			name:  "live reads tag does not silence sibling lane",
			args:  []string{"--drive", "demo", "--lane", "root", "--kind", "note", "--to", "sibling", "hello"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, _ *testutil.Clock) (string, string, int64, []string) {
				win, err := windowOf(os.Getpid())
				if err != nil {
					t.Fatal(err)
				}
				if _, err := st.Announce(context.Background(), store.Peer{Session: "daemon-1", Role: peers.RoleDaemon, Tags: []string{"reads:worker@demo"}, PID: win.PID, PIDStarted: win.Started}); err != nil {
					t.Fatal(err)
				}
				warn := "cci: --to sibling: no lane holds sibling; the first lane to register as sibling or sibling-<n> reads this\n" +
					"cci: --to sibling: no live session reads sibling on drive demo, never seen; the record is stored and waits until one subscribes\n"
				return "#1\n", warn, 1, []string{"sibling"}
			},
		},
		{
			name:  "live reads tag matches exact lane not stem",
			args:  []string{"--drive", "demo", "--lane", "root", "--kind", "note", "--to", "worker", "hello"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, _ *testutil.Clock) (string, string, int64, []string) {
				win, err := windowOf(os.Getpid())
				if err != nil {
					t.Fatal(err)
				}
				if _, err := st.Announce(context.Background(), store.Peer{Session: "daemon-1", Role: peers.RoleDaemon, Tags: []string{"reads:worker-1@demo"}, PID: win.PID, PIDStarted: win.Started}); err != nil {
					t.Fatal(err)
				}
				warn := "cci: --to worker: no lane holds worker; the first lane to register as worker or worker-<n> reads this\n" +
					"cci: --to worker: no live session reads worker on drive demo, never seen; the record is stored and waits until one subscribes\n"
				return "#1\n", warn, 1, []string{"worker"}
			},
		},
		{
			name:  "live reads tag does not silence another drive",
			args:  []string{"--drive", "other", "--lane", "root", "--kind", "note", "--to", "worker", "hello"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, _ *testutil.Clock) (string, string, int64, []string) {
				win, err := windowOf(os.Getpid())
				if err != nil {
					t.Fatal(err)
				}
				if _, err := st.Announce(context.Background(), store.Peer{Session: "daemon-1", Role: peers.RoleDaemon, Tags: []string{"reads:worker@demo"}, PID: win.PID, PIDStarted: win.Started}); err != nil {
					t.Fatal(err)
				}
				warn := "cci: --to worker: no lane holds worker; the first lane to register as worker or worker-<n> reads this\n" +
					"cci: --to worker: no live session reads worker on drive other, never seen; the record is stored and waits until one subscribes\n"
				return "#1\n", warn, 1, []string{"worker"}
			},
		},
		{
			name:  "dead pid on reads tag warns with last seen",
			args:  []string{"--drive", "demo", "--lane", "root", "--kind", "note", "--to", "worker", "hello"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, clock *testutil.Clock) (string, string, int64, []string) {
				win, err := windowOf(os.Getpid())
				if err != nil {
					t.Fatal(err)
				}
				if _, err := st.Announce(context.Background(), store.Peer{Session: "daemon-1", Role: peers.RoleDaemon, Tags: []string{"reads:worker@demo"}, PID: win.PID, PIDStarted: win.Started - 1}); err != nil {
					t.Fatal(err)
				}
				seen := clock.Now()
				clock.Advance(time.Minute)
				warn := "cci: --to worker: no lane holds worker; the first lane to register as worker or worker-<n> reads this\n" +
					"cci: --to worker: no live session reads worker on drive demo, last seen " + render.Stamp(seen, clock.Now()) + "; the record is stored and waits until one subscribes\n"
				return "#1\n", warn, 1, []string{"worker"}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cleanPeerEnv(t)
			st, clock := testutil.Store(t)
			wantOut, wantErr, wantSeq, wantTo := tt.setup(t, st, clock)
			stdout, stderr, err := postWithStore(t, st, tt.args...)
			if err != nil {
				t.Fatalf("post %v error = %v", tt.args, err)
			}
			if stdout != wantOut {
				t.Errorf("stdout = %q, want %q", stdout, wantOut)
			}
			if tt.exact {
				if stderr != wantErr {
					t.Errorf("stderr = %q, want %q", stderr, wantErr)
				}
			} else if !strings.Contains(stderr, wantErr) {
				t.Errorf("stderr = %q, want substring %q", stderr, wantErr)
			}
			rec, err := st.Get(context.Background(), wantSeq)
			if err != nil {
				t.Fatalf("Get(%d) error = %v", wantSeq, err)
			}
			if !slices.Equal(rec.To, wantTo) {
				t.Errorf("stored To = %v, want %v", rec.To, wantTo)
			}
		})
	}
}

func TestReplicaNodePrintsNoUnreadWarning(t *testing.T) {
	for _, owner := range []bool{true, false} {
		for _, tt := range []struct {
			name  string
			lane  string
			setup func(t *testing.T, st *store.Store, clock *testutil.Clock)
		}{
			{name: "never seen", lane: "obs-desk", setup: func(*testing.T, *store.Store, *testutil.Clock) {}},
			{
				name: "registered then gone",
				lane: "fix-landing",
				setup: func(t *testing.T, st *store.Store, clock *testutil.Clock) {
					testutil.Post(t, st, store.Record{Drive: "ccu", Lane: "fix-landing", Kind: kinds.State, Text: "fix-landing up"})
					bindAndAnnounce(t, st, store.PeerKey{Session: "fix-sess", Agent: "afix"}, "ccu", "fix-landing")
					clock.Advance(peers.StaleAfter + time.Minute)
				},
			},
		} {
			t.Run(fmt.Sprintf("owner=%t/%s", owner, tt.name), func(t *testing.T) {
				cleanPeerEnv(t)
				st, clock := testutil.Store(t)
				tt.setup(t, st, clock)
				st.SetOwner(owner)
				_, stderr, err := postWithStore(t, st, "--drive", "ccu", "--lane", "root", "--kind", "note", "--to", tt.lane, "ping")
				if err != nil {
					t.Fatalf("owner=%t post error = %v", owner, err)
				}
				if got := strings.Contains(stderr, unreadNoticeMarker); got != owner {
					t.Errorf("owner=%t stderr = %q; want unread warning=%t", owner, stderr, owner)
				}
			})
		}
	}
}

func TestDaemonAnnouncePIDAndReannounce(t *testing.T) {
	cleanPeerEnv(t)
	home := t.TempDir()
	t.Setenv(homeEnv, home)
	child := exec.CommandContext(t.Context(), "sleep", "60")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = child.Process.Kill()
		_ = child.Wait()
	})
	pid := strconv.Itoa(child.Process.Pid)

	t.Setenv(cciSessionEnv, "daemon-reads-1")
	for _, bad := range []string{"0", "-1"} {
		if _, _, err := runSplit(t, "announce", "--role", "daemon", "--pid", bad); err == nil {
			t.Fatalf("announce --pid %s succeeded; want error", bad)
		}
	}
	if _, _, err := runSplit(t, "announce", "--role", "daemon", "--pid", pid, "--tag", "reads:worker@demo", "--tag", "reads:helper@demo"); err != nil {
		t.Fatalf("announce daemon: %v", err)
	}
	st, err := store.Open(t.Context(), home)
	if err != nil {
		t.Fatal(err)
	}
	row, err := st.Peer(t.Context(), store.PeerKey{Session: "daemon-reads-1"})
	if closeErr := st.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil || row.Role != peers.RoleDaemon || row.PID != child.Process.Pid || row.PIDStarted == 0 || row.Drive != "" ||
		!slices.Equal(row.Tags, []string{"reads:worker@demo", "reads:helper@demo"}) {
		t.Fatalf("announced daemon row = %+v, %v", row, err)
	}

	t.Setenv(cciSessionEnv, "")
	if _, stderr, err := runSplit(t, "post", "--drive", "demo", "--lane", "root", "--kind", "note", "--to", "worker", "hello"); err != nil || stderr != "" {
		t.Fatalf("post to live daemon lane = stderr %q, err %v; want silent", stderr, err)
	}

	t.Setenv(cciSessionEnv, "daemon-reads-1")
	if _, _, err := runSplit(t, "announce", "--role", "daemon", "--pid", pid, "--tag", "reads:helper@demo"); err != nil {
		t.Fatalf("re-announce replacement tags: %v", err)
	}
	if _, _, err := runSplit(t, "announce", "--role", "daemon", "--pid", pid, "--desc", "still running"); err != nil {
		t.Fatalf("re-announce without --tag: %v", err)
	}
	t.Setenv(cciSessionEnv, "")
	if _, stderr, err := runSplit(t, "post", "--drive", "demo", "--lane", "root", "--kind", "note", "--to", "worker", "after replace"); err != nil || !strings.Contains(stderr, "no live session reads worker on drive demo, never seen") {
		t.Fatalf("post to removed lane = stderr %q, err %v; want never seen warning", stderr, err)
	}
	if _, stderr, err := runSplit(t, "post", "--drive", "demo", "--lane", "root", "--kind", "note", "--to", "helper", "still kept"); err != nil || stderr != "" {
		t.Fatalf("post to kept lane = stderr %q, err %v; want silent", stderr, err)
	}

	t.Setenv(cciSessionEnv, "daemon-reads-1")
	if _, _, err := runSplit(t, "announce", "--role", "daemon", "--pid", pid, "--tag="); err != nil {
		t.Fatalf("re-announce clear tags: %v", err)
	}
	t.Setenv(cciSessionEnv, "")
	if _, stderr, err := runSplit(t, "post", "--drive", "demo", "--lane", "root", "--kind", "note", "--to", "helper", "after clear"); err != nil || !strings.Contains(stderr, "no live session reads helper on drive demo, never seen") {
		t.Fatalf("post after --tag= = stderr %q, err %v; want never seen warning", stderr, err)
	}

	t.Setenv(cciSessionEnv, "daemon-reads-1")
	if _, _, err := runSplit(t, "announce", "--role", "daemon", "--pid", pid, "--tag", "reads:worker@demo"); err != nil {
		t.Fatalf("re-announce before kill: %v", err)
	}
	_ = child.Process.Kill()
	_ = child.Wait()
	t.Setenv(cciSessionEnv, "")
	if _, stderr, err := runSplit(t, "post", "--drive", "demo", "--lane", "root", "--kind", "note", "--to", "worker", "after exit"); err != nil || !strings.Contains(stderr, "no live session reads worker on drive demo, last seen ") {
		t.Fatalf("post after daemon exit = stderr %q, err %v; want last seen warning", stderr, err)
	}
}
