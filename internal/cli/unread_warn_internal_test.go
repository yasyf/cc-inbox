package cli

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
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
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv("CCI_AGENT_ID", "")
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

func insertRemoteSession(t *testing.T, st *store.Store, session, origin, drive, lane string, seenAt time.Time) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(st.HomeDir(), "inbox.db")+"?_pragma=busy_timeout(10000)")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(
		context.Background(),
		"INSERT INTO sessions (session, agent, origin, drive, root, lane, pid, seen_at) VALUES (?, '', ?, ?, 0, ?, 999999999, ?)",
		session, origin, drive, lane, seenAt.UnixMilli(),
	); err != nil {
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
			name:  "live remote node session",
			args:  []string{"--drive", "ccu", "--lane", "root", "--kind", "note", "--to", "remote-lane", "hi remote"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, clock *testutil.Clock) (string, string, int64, []string) {
				insertRemoteSession(t, st, "remote-sess-1", "remote-node-1", "ccu", "remote-lane", clock.Now())
				return "#1\n", "", 1, []string{"remote-lane"}
			},
		},
		{
			name:  "stale remote node session warns with last seen",
			args:  []string{"--drive", "ccu", "--lane", "root", "--kind", "note", "--to", "remote-lane", "still there?"},
			exact: true,
			setup: func(t *testing.T, st *store.Store, clock *testutil.Clock) (string, string, int64, []string) {
				seen := clock.Now()
				insertRemoteSession(t, st, "remote-sess-2", "remote-node-1", "ccu", "remote-lane", seen)
				clock.Advance(peers.StaleAfter + time.Minute)
				warn := "cci: --to remote-lane: no live session reads remote-lane on drive ccu, last seen " + render.Stamp(seen, clock.Now()) + "; the record is stored and waits until one subscribes\n"
				return "#1\n", warn, 1, []string{"remote-lane"}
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
