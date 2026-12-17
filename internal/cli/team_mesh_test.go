package cli_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/e2e"
	"github.com/yasyf/cc-inbox/internal/cli"
	"github.com/yasyf/cc-inbox/internal/inbox"
	"github.com/yasyf/cc-inbox/internal/node"
	"github.com/yasyf/cc-inbox/internal/pairing"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/relay"
	"github.com/yasyf/cc-inbox/internal/relay/relaytest"
	"github.com/yasyf/cc-inbox/internal/store"
)

func runWithStdin(t *testing.T, stdin string, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	root := cli.NewRootCmd()
	root.SetIn(strings.NewReader(stdin))
	root.SetOut(&out)
	root.SetErr(&out)
	root.SetArgs(args)
	err := root.ExecuteContext(t.Context())
	return out.String(), err
}

func openTestNode(t *testing.T, home string) (*store.Store, node.Node) {
	t.Helper()
	st, err := store.Open(t.Context(), home)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	id, err := node.Load(home)
	if err != nil {
		t.Fatal(err)
	}
	return st, id
}

func foundMesh(t *testing.T, srv *relaytest.Server, home string, st *store.Store, id node.Node, name, mesh string, routes []string) {
	t.Helper()
	srv.AddMemberNamed(id, e2e.TierOwner, name)
	n, err := relay.Open(home, st, id, relay.Config{URL: srv.URL, Mesh: mesh, Tier: e2e.TierOwner, Routes: routes})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Join(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func proofJoinCLI(t *testing.T, founderHome string, founderSt *store.Store, founderID node.Node, founderMesh, url string, routes []string, joinerHome, proof string) {
	t.Helper()
	stop := make(chan struct{})
	syncErr := make(chan error, 1)
	go func() {
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				syncErr <- nil
				return
			case <-tick.C:
				cfg, ok, err := relay.LoadConfig(founderHome, founderMesh)
				if err != nil {
					syncErr <- fmt.Errorf("load founder config %s: %w", founderMesh, err)
					return
				}
				if !ok {
					syncErr <- fmt.Errorf("load founder config %s: not found", founderMesh)
					return
				}
				n, err := relay.Open(founderHome, founderSt, founderID, cfg)
				if err != nil {
					syncErr <- err
					return
				}
				if _, err := n.Pull(t.Context(), 0, pairing.Handler(founderHome, founderSt, founderID)); err != nil {
					syncErr <- err
					return
				}
			}
		}
	}()

	t.Setenv("CCI_HOME", joinerHome)
	args := make([]string, 0, 12+2*len(routes))
	args = append(args, "relay", "join", "--url", url, "--mesh", founderMesh, "--proof", "-", "--poll", "10ms", "--wait", "15s")
	for _, r := range routes {
		args = append(args, "--route", r)
	}
	out, err := runWithStdin(t, proof, args...)
	close(stop)
	if err != nil {
		t.Fatalf("cci relay join --proof (%s): %v\n%s", founderMesh, err, out)
	}
	if err := <-syncErr; err != nil {
		t.Fatalf("founder sync (%s): %v", founderMesh, err)
	}
}

func pushMesh(t *testing.T, home string, st *store.Store, id node.Node, mesh string) relay.PushResult {
	t.Helper()
	cfg, ok, err := relay.LoadConfig(home, mesh)
	if err != nil || !ok {
		t.Fatalf("load config %s: ok=%v err=%v", mesh, ok, err)
	}
	configs, err := relay.Configs(home)
	if err != nil {
		t.Fatal(err)
	}
	n, err := relay.Open(home, st, id, cfg)
	if err != nil {
		t.Fatal(err)
	}
	res, err := n.Push(t.Context(), configs)
	if err != nil {
		t.Fatalf("push %s: %v", mesh, err)
	}
	return res
}

func pullMesh(t *testing.T, home string, st *store.Store, id node.Node, mesh string) {
	t.Helper()
	cfg, ok, err := relay.LoadConfig(home, mesh)
	if err != nil || !ok {
		t.Fatalf("load config %s: ok=%v err=%v", mesh, ok, err)
	}
	n, err := relay.Open(home, st, id, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.Pull(t.Context(), 0, pairing.Handler(home, st, id)); err != nil {
		t.Fatalf("pull %s: %v", mesh, err)
	}
}

func TestTeamMeshEndToEnd(t *testing.T) {
	claudeCfg := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", claudeCfg)
	if err := os.MkdirAll(filepath.Join(claudeCfg, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}
	feedSrv := relaytest.NewServer(t)
	talkSrv := relaytest.NewServer(t)
	feedSrv.ProofPolicy = func(_ string, _ json.RawMessage) (string, string, error) {
		return e2e.TierPaired, "amb@example.com", nil
	}
	talkSrv.ProofPolicy = func(_ string, _ json.RawMessage) (string, string, error) {
		return e2e.TierOwner, "amb@example.com", nil
	}

	aliceHome := t.TempDir()
	ambHome := t.TempDir()
	aliceSt, aliceID := openTestNode(t, aliceHome)
	ambSt, ambID := openTestNode(t, ambHome)

	foundMesh(t, feedSrv, aliceHome, aliceSt, aliceID, "alice", "feed", []string{"ci"})
	foundMesh(t, talkSrv, aliceHome, aliceSt, aliceID, "alice", "talk", []string{"talk"})

	proofJoinCLI(t, aliceHome, aliceSt, aliceID, "feed", feedSrv.URL, []string{"ci"}, ambHome, `{"token":"p-feed"}`)
	proofJoinCLI(t, aliceHome, aliceSt, aliceID, "talk", talkSrv.URL, []string{"talk"}, ambHome, `{"token":"p-talk"}`)

	const (
		aliceSess = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
		ambSess1  = "11111111-1111-4111-8111-111111111111"
		ambSess2  = "11112222-2222-4222-8222-222222222222"
		ghostSess = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
	)

	workDir := t.TempDir()
	if _, err := peers.Announce(t.Context(), ambSt, peers.Options{Session: ambSess1, AgentName: "review", Cwd: workDir, Role: peers.RoleSession}); err != nil {
		t.Fatal(err)
	}
	if _, err := peers.Announce(t.Context(), ambSt, peers.Options{Session: ambSess2, AgentName: "infra", Cwd: workDir, Role: peers.RoleSession}); err != nil {
		t.Fatal(err)
	}
	if _, err := peers.Announce(t.Context(), aliceSt, peers.Options{Session: aliceSess, AgentName: "main", Cwd: workDir, Role: peers.RoleSession}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(claudeCfg, "sessions", fmt.Sprintf("%d.json", os.Getpid())),
		fmt.Appendf(nil, `{"pid":%d,"sessionId":%q,"cwd":%q,"startedAt":1,"name":"ghost","status":"busy","statusUpdatedAt":1}`, os.Getpid(), ghostSess, workDir), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := aliceSt.Announce(t.Context(), store.Peer{Session: ghostSess, AgentName: "ghost", Role: peers.RoleSession}); err != nil {
		t.Fatal(err)
	}
	if _, err := aliceSt.Announce(t.Context(), store.Peer{Session: ghostSess, Agent: "agent-1", AgentName: "worker", Role: peers.RoleAgent}); err != nil {
		t.Fatal(err)
	}

	if res := pushMesh(t, ambHome, ambSt, ambID, "feed"); res.Pushed != 0 {
		t.Fatalf("paired node pushed %d records to feed, want 0", res.Pushed)
	}
	if res := pushMesh(t, ambHome, ambSt, ambID, "talk"); res.Pushed == 0 {
		t.Fatal("owner node pushed 0 presence records to talk")
	}
	if res := pushMesh(t, aliceHome, aliceSt, aliceID, "feed"); res.Pushed == 0 {
		t.Fatal("owner node pushed 0 presence records to feed")
	}
	if res := pushMesh(t, aliceHome, aliceSt, aliceID, "talk"); res.Pushed == 0 {
		t.Fatal("owner node pushed 0 presence records to talk")
	}
	pullMesh(t, aliceHome, aliceSt, aliceID, "talk")

	t.Run("presence never appears in reads or channel filter", func(t *testing.T) {
		t.Setenv("CCI_HOME", aliceHome)
		t.Setenv("CLAUDE_CODE_SESSION_ID", aliceSess)
		t.Setenv("CCI_AGENT_ID", "")

		tailOut, err := run(t, "tail", "--drive", store.PresenceDrive, "--since", "24h")
		if err != nil {
			t.Fatalf("tail: %v", err)
		}
		if strings.TrimSpace(tailOut) != "" {
			t.Fatalf("tail leaked presence: %q", tailOut)
		}
		digestOut, err := run(t, "digest", "--drive", store.PresenceDrive, "--json")
		if err != nil {
			t.Fatalf("digest: %v", err)
		}
		var digest inbox.DigestView
		if err := json.Unmarshal([]byte(digestOut), &digest); err != nil {
			t.Fatalf("unmarshal digest: %v\n%s", err, digestOut)
		}
		if digest.Total != 0 || len(digest.Kinds) != 0 || len(digest.Lanes) != 0 || len(digest.Latest) != 0 || digest.OlderOpen != 0 {
			t.Fatalf("digest leaked presence: %+v", digest)
		}
		if _, err := run(t, "find", "--drive", store.PresenceDrive, "last:presence"); err == nil {
			t.Fatal("find matched presence record")
		}
		inboxText := mustTool(t, "inbox", map[string]any{"drive": store.PresenceDrive})
		if strings.Contains(inboxText, "presence") {
			t.Fatalf("inbox leaked presence: %q", inboxText)
		}
		recs, err := aliceSt.Query(t.Context(), store.PeerMail(aliceSess, store.Window{}).Filter())
		if err != nil {
			t.Fatal(err)
		}
		if len(recs) != 0 {
			t.Fatalf("channel filter leaked presence: %+v", recs)
		}
	})

	t.Run("who --all prints user column for replicated sessions", func(t *testing.T) {
		t.Setenv("CCI_HOME", aliceHome)
		t.Setenv("CLAUDE_CODE_SESSION_ID", aliceSess)
		t.Setenv("CCI_AGENT_ID", "")

		whoOut, err := run(t, "who", "--all")
		if err != nil {
			t.Fatalf("who --all: %v", err)
		}
		for _, want := range []string{"user=amb", "session=amb/11111111", "session=amb/11112222"} {
			if !strings.Contains(whoOut, want) {
				t.Fatalf("who --all missing %q:\n%s", want, whoOut)
			}
		}
	})

	t.Run("peer address resolution table", func(t *testing.T) {
		t.Setenv("CCI_HOME", aliceHome)
		t.Setenv("CLAUDE_CODE_SESSION_ID", aliceSess)
		t.Setenv("CCI_AGENT_ID", "")

		cases := []struct {
			name        string
			to          string
			wantTo      string
			wantErrSub  []string
			wantSuccess bool
		}{
			{
				name:        "user and session prefix",
				to:          "peer:amb/11111111",
				wantTo:      store.PeerAddressOn(ambID.ID(), ambSess1),
				wantSuccess: true,
			},
			{
				name:        "user and exact session name",
				to:          "peer:amb/review",
				wantTo:      store.PeerAddressOn(ambID.ID(), ambSess1),
				wantSuccess: true,
			},
			{
				name:        "ambiguous user prefix lists candidates",
				to:          "peer:amb/1111",
				wantErrSub:  []string{"matches 2 sessions of amb", "11111111", "11112222"},
				wantSuccess: false,
			},
			{
				name:        "absent user name falls back to session/agent",
				to:          "peer:ghost/worker",
				wantTo:      store.PeerAddress(store.PeerKey{Session: ghostSess, Agent: "agent-1"}.String()),
				wantSuccess: true,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				out, err := run(t, "post", "--drive", "scratch", "--lane", "root", "--kind", "note", "--to", tc.to, "--json", "msg for "+tc.name)
				if !tc.wantSuccess {
					if err == nil {
						t.Fatalf("post --to %s succeeded, want error; out=%s", tc.to, out)
					}
					for _, sub := range tc.wantErrSub {
						if !strings.Contains(err.Error(), sub) && !strings.Contains(out, sub) {
							t.Fatalf("error %v (out %q) missing %q", err, out, sub)
						}
					}
					return
				}
				if err != nil {
					t.Fatalf("post --to %s: %v\n%s", tc.to, err, out)
				}
				var rec store.Record
				if err := json.Unmarshal([]byte(out), &rec); err != nil {
					t.Fatalf("unmarshal posted record: %v\n%s", err, out)
				}
				if len(rec.To) != 1 || rec.To[0] != tc.wantTo {
					t.Fatalf("rec.To = %v, want [%s]", rec.To, tc.wantTo)
				}
				if rec.Session != aliceSess {
					t.Fatalf("rec.Session = %q, want %q", rec.Session, aliceSess)
				}
			})
		}
	})

	t.Run("unrouted drive delivers by recipient without leaking to read-only feed and replies cross back", func(t *testing.T) {
		t.Setenv("CCI_HOME", aliceHome)
		t.Setenv("CLAUDE_CODE_SESSION_ID", aliceSess)
		t.Setenv("CCI_AGENT_ID", "")

		askOut, err := run(t, "post", "--drive", "unrouted-local", "--lane", "root", "--kind", "ask", "--to", "peer:amb/11111111", "--json", "can you check?")
		if err != nil {
			t.Fatalf("post ask: %v\n%s", err, askOut)
		}
		var aliceAsk store.Record
		if err := json.Unmarshal([]byte(askOut), &aliceAsk); err != nil {
			t.Fatal(err)
		}

		if res := pushMesh(t, aliceHome, aliceSt, aliceID, "feed"); res.Pushed != 0 {
			t.Fatalf("pure peer records leaked onto read-only feed mesh: pushed %d", res.Pushed)
		}
		if res := pushMesh(t, aliceHome, aliceSt, aliceID, "talk"); res.Pushed == 0 {
			t.Fatal("talk mesh pushed 0 recipient-routed records")
		}

		pullMesh(t, ambHome, ambSt, ambID, "talk")
		ambMail, err := ambSt.Query(t.Context(), store.PeerMail(ambSess1, store.Window{}).Filter())
		if err != nil {
			t.Fatal(err)
		}
		var ambAskSeq int64
		for _, r := range ambMail {
			if r.Text == "can you check?" {
				ambAskSeq = r.Seq
			}
		}
		if ambAskSeq == 0 {
			t.Fatalf("amb channel filter missed ask; got %+v", ambMail)
		}

		t.Setenv("CCI_HOME", ambHome)
		t.Setenv("CLAUDE_CODE_SESSION_ID", ambSess1)
		t.Setenv("CCI_AGENT_ID", "")

		replyOut, err := run(t, "post", "--re", fmt.Sprint(ambAskSeq), "--kind", "note", "--json", "on it")
		if err != nil {
			t.Fatalf("post --re: %v\n%s", err, replyOut)
		}
		var ambReply store.Record
		if err := json.Unmarshal([]byte(replyOut), &ambReply); err != nil {
			t.Fatal(err)
		}
		wantAlice := store.PeerAddressOn(aliceID.ID(), aliceSess)
		if len(ambReply.To) != 1 || ambReply.To[0] != wantAlice {
			t.Fatalf("--re To = %v, want [%s]", ambReply.To, wantAlice)
		}

		mustTool(t, "close", map[string]any{
			"seqs": []string{fmt.Sprint(ambAskSeq)},
			"how":  "answer",
			"text": "checked and clean",
		})

		if res := pushMesh(t, ambHome, ambSt, ambID, "talk"); res.Pushed < 2 {
			t.Fatalf("amb pushed %d records to talk, want >= 2", res.Pushed)
		}
		pullMesh(t, aliceHome, aliceSt, aliceID, "talk")

		aliceMail, err := aliceSt.Query(t.Context(), store.PeerMail(aliceSess, store.Window{}).Filter())
		if err != nil {
			t.Fatal(err)
		}
		var gotReply, gotClose bool
		for _, r := range aliceMail {
			if r.Text == "on it" {
				gotReply = true
			}
			if r.Text == "checked and clean" {
				gotClose = true
			}
		}
		if !gotReply || !gotClose {
			t.Fatalf("alice channel filter missing reply/close (reply=%v close=%v): %+v", gotReply, gotClose, aliceMail)
		}
	})

	t.Run("session-end hook retires session remotely", func(t *testing.T) {
		t.Setenv("CCI_HOME", ambHome)
		t.Setenv("CLAUDE_CODE_SESSION_ID", ambSess2)
		t.Setenv("CCI_AGENT_ID", "")

		payload := fmt.Sprintf(`{"session_id":%q}`, ambSess2)
		if out, err := runWithStdin(t, payload, "hook", "session-end"); err != nil {
			t.Fatalf("hook session-end: %v\n%s", err, out)
		}
		if res := pushMesh(t, ambHome, ambSt, ambID, "talk"); res.Pushed == 0 {
			t.Fatal("amb pushed 0 presence updates after session-end")
		}
		pullMesh(t, aliceHome, aliceSt, aliceID, "talk")

		t.Setenv("CCI_HOME", aliceHome)
		t.Setenv("CLAUDE_CODE_SESSION_ID", aliceSess)
		whoOut, err := run(t, "who")
		if err != nil {
			t.Fatalf("who: %v", err)
		}
		if strings.Contains(whoOut, "11112222") {
			t.Fatalf("retired session still in who:\n%s", whoOut)
		}
		if !strings.Contains(whoOut, "11111111") {
			t.Fatalf("live session disappeared from who:\n%s", whoOut)
		}
	})
}
