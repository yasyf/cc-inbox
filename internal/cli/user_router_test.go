package cli_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/relay/relaytest"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/supervisor"
)

func TestUserRouterEndToEnd(t *testing.T) {
	claudeCfg := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", claudeCfg)
	if err := os.MkdirAll(filepath.Join(claudeCfg, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}

	feedSrv := relaytest.NewServer(t)
	talkSrv := relaytest.NewServer(t)

	aliceHome := t.TempDir()
	bob1Home := t.TempDir()
	bob2Home := t.TempDir()
	carolHome := t.TempDir()
	aliceSt, aliceID := openTestNode(t, aliceHome)
	bob1St, bob1ID := openTestNode(t, bob1Home)
	bob2St, bob2ID := openTestNode(t, bob2Home)
	carolSt, carolID := openTestNode(t, carolHome)

	foundMesh(t, feedSrv, aliceHome, aliceSt, aliceID, "alice", "feed", []string{"ci"})
	foundMesh(t, talkSrv, aliceHome, aliceSt, aliceID, "alice", "talk", []string{"talk"})

	proofJoinCLI(t, aliceHome, aliceSt, aliceID, "feed", feedSrv.URL, []string{"ci"}, bob1Home, `{"email":"bob@example.com","tier":"paired"}`)
	if _, ok, err := bob1St.Registration(t.Context(), supervisor.RouterAlias); err != nil || ok {
		t.Fatalf("paired-only node registered router: ok=%v err=%v", ok, err)
	}

	proofJoinCLI(t, aliceHome, aliceSt, aliceID, "talk", talkSrv.URL, []string{"talk"}, bob1Home, `{"email":"bob@example.com","tier":"owner"}`)
	proofJoinCLI(t, aliceHome, aliceSt, aliceID, "talk", talkSrv.URL, []string{"talk"}, bob2Home, `{"email":"bob@example.com","tier":"owner"}`)
	proofJoinCLI(t, aliceHome, aliceSt, aliceID, "talk", talkSrv.URL, []string{"talk"}, carolHome, `{"email":"carol@example.com","tier":"owner"}`)

	pullMesh(t, bob1Home, bob1St, bob1ID, "talk")
	pullMesh(t, bob2Home, bob2St, bob2ID, "talk")
	pullMesh(t, carolHome, carolSt, carolID, "talk")

	bob1Router, ok, err := bob1St.Registration(t.Context(), supervisor.RouterAlias)
	if err != nil || !ok {
		t.Fatalf("bob1 router registration missing: ok=%v err=%v", ok, err)
	}
	bob2Router, ok, err := bob2St.Registration(t.Context(), supervisor.RouterAlias)
	if err != nil || !ok {
		t.Fatalf("bob2 router registration missing: ok=%v err=%v", ok, err)
	}
	carolRouter, ok, err := carolSt.Registration(t.Context(), supervisor.RouterAlias)
	if err != nil || !ok {
		t.Fatalf("carol router registration missing: ok=%v err=%v", ok, err)
	}

	const (
		aliceSess       = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
		aliceBobNamed   = "bbbb0000-0000-4000-8000-000000000000"
		aliceLocalOnly  = "dddd0000-0000-4000-8000-000000000000"
		bob1WorkerSess  = "bbbb1111-1111-4111-8111-111111111111"
		bob2WorkerSess  = "bbbb2222-2222-4222-8222-222222222222"
		carolWorkerSess = "cccc1111-1111-4111-8111-111111111111"
	)

	workDir := t.TempDir()
	if _, err := peers.Announce(t.Context(), aliceSt, peers.Options{Session: aliceSess, AgentName: "main", Cwd: workDir, Role: peers.RoleSession}); err != nil {
		t.Fatal(err)
	}
	if _, err := aliceSt.Announce(t.Context(), store.Peer{Session: aliceBobNamed, AgentName: "bob", Role: peers.RoleSession}); err != nil {
		t.Fatal(err)
	}
	if _, err := aliceSt.Announce(t.Context(), store.Peer{Session: aliceLocalOnly, AgentName: "localonly", Role: peers.RoleSession}); err != nil {
		t.Fatal(err)
	}
	if _, err := peers.Announce(t.Context(), bob1St, peers.Options{Session: bob1WorkerSess, AgentName: "api", Cwd: workDir, Role: peers.RoleSession}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(25 * time.Millisecond)
	if _, err := peers.Announce(t.Context(), bob2St, peers.Options{Session: bob2WorkerSess, AgentName: "billing", Cwd: workDir, Role: peers.RoleSession}); err != nil {
		t.Fatal(err)
	}
	if _, err := peers.Announce(t.Context(), carolSt, peers.Options{Session: carolWorkerSess, AgentName: "ops", Cwd: workDir, Role: peers.RoleSession}); err != nil {
		t.Fatal(err)
	}

	pushMesh(t, aliceHome, aliceSt, aliceID, "feed")
	pushMesh(t, aliceHome, aliceSt, aliceID, "talk")
	pushMesh(t, bob1Home, bob1St, bob1ID, "talk")
	pushMesh(t, bob2Home, bob2St, bob2ID, "talk")
	pushMesh(t, carolHome, carolSt, carolID, "talk")
	pullMesh(t, aliceHome, aliceSt, aliceID, "talk")
	pullMesh(t, bob1Home, bob1St, bob1ID, "talk")
	pullMesh(t, bob2Home, bob2St, bob2ID, "talk")
	pullMesh(t, carolHome, carolSt, carolID, "talk")

	t.Run("user peer resolution table", func(t *testing.T) {
		t.Setenv("CCI_HOME", aliceHome)
		t.Setenv("CLAUDE_CODE_SESSION_ID", aliceSess)
		t.Setenv("CCI_AGENT_ID", "")

		cases := []struct {
			name   string
			to     string
			wantTo string
		}{
			{
				name:   "exact member name beats local session name and picks newest live presence",
				to:     "peer:bob",
				wantTo: store.UserAddressOn(bob2ID.ID()),
			},
			{
				name:   "single node member resolves to user router address",
				to:     "peer:carol",
				wantTo: store.UserAddressOn(carolID.ID()),
			},
			{
				name:   "explicit node router address resolves directly",
				to:     store.UserAddressOn(bob1ID.ID()),
				wantTo: store.UserAddressOn(bob1ID.ID()),
			},
			{
				name:   "non-member name falls through to local session name",
				to:     "peer:localonly",
				wantTo: store.PeerAddress(aliceLocalOnly),
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				out, err := run(t, "post", "--drive", "scratch", "--lane", "root", "--kind", "note", "--to", tc.to, "--json", "msg for "+tc.name)
				if err != nil {
					t.Fatalf("post --to %s: %v\n%s", tc.to, err, out)
				}
				var rec store.Record
				if err := json.Unmarshal([]byte(out), &rec); err != nil {
					t.Fatalf("unmarshal posted record: %v\n%s", err, out)
				}
				if !slices.Equal(rec.To, []string{tc.wantTo}) {
					t.Fatalf("rec.To = %v, want [%s]", rec.To, tc.wantTo)
				}
			})
		}
	})

	t.Run("user message reaches only target node router subscription and forwarded replies reach sender", func(t *testing.T) {
		replyCases := []struct {
			name       string
			question   string
			reply      string
			forward    bool
			replyToFwd bool
		}{
			{
				name:       "forwarded reply citing forwarded seq",
				question:   "check staging health",
				reply:      "staging is green",
				forward:    true,
				replyToFwd: true,
			},
			{
				name:       "forwarded reply citing original seq",
				question:   "what branch has the fix",
				reply:      "branch fix/user-router",
				forward:    true,
				replyToFwd: false,
			},
			{
				name:       "direct router answer",
				question:   "who owns billing",
				reply:      "carol owns billing",
				forward:    false,
				replyToFwd: false,
			},
		}

		for _, tc := range replyCases {
			t.Run(tc.name, func(t *testing.T) {
				t.Setenv("CCI_HOME", aliceHome)
				t.Setenv("CLAUDE_CODE_SESSION_ID", aliceSess)
				t.Setenv("CCI_AGENT_ID", "")

				askOut, err := run(t, "post", "--drive", "unrouted-local", "--lane", "root", "--kind", "ask", "--to", "peer:bob", "--json", tc.question)
				if err != nil {
					t.Fatalf("post ask: %v\n%s", err, askOut)
				}
				var aliceAsk store.Record
				if err := json.Unmarshal([]byte(askOut), &aliceAsk); err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(aliceAsk.To, []string{store.UserAddressOn(bob2ID.ID())}) {
					t.Fatalf("ask To = %v, want [%s]", aliceAsk.To, store.UserAddressOn(bob2ID.ID()))
				}

				if res := pushMesh(t, aliceHome, aliceSt, aliceID, "feed"); res.Pushed != 0 {
					t.Fatalf("user-router record leaked onto read-only feed mesh: pushed %d", res.Pushed)
				}
				if res := pushMesh(t, aliceHome, aliceSt, aliceID, "talk"); res.Pushed == 0 {
					t.Fatal("talk mesh pushed 0 user-router records")
				}

				pullMesh(t, bob1Home, bob1St, bob1ID, "talk")
				pullMesh(t, bob2Home, bob2St, bob2ID, "talk")
				pullMesh(t, carolHome, carolSt, carolID, "talk")

				bob2Mail, err := bob2St.Query(t.Context(), bob2Router.Filter())
				if err != nil {
					t.Fatal(err)
				}
				var bob2AskSeq int64
				for _, r := range bob2Mail {
					if r.Text == tc.question {
						bob2AskSeq = r.Seq
					}
				}
				if bob2AskSeq == 0 {
					t.Fatalf("bob2 router subscription missed %q; got %+v", tc.question, bob2Mail)
				}

				for _, check := range []struct {
					label string
					st    *store.Store
					sub   store.Subscription
				}{
					{"bob1 router", bob1St, bob1Router.Subscription},
					{"carol router", carolSt, carolRouter.Subscription},
					{"bob2 worker before forward", bob2St, store.PeerMail(bob2WorkerSess, store.Window{})},
				} {
					recs, err := check.st.Query(t.Context(), check.sub.Filter())
					if err != nil {
						t.Fatal(err)
					}
					for _, r := range recs {
						if r.Text == tc.question {
							t.Fatalf("%s unexpectedly matched %q", check.label, tc.question)
						}
					}
				}

				t.Setenv("CCI_HOME", bob2Home)
				t.Setenv("CCI_AGENT_ID", "")

				replyRe := bob2AskSeq
				if tc.forward {
					t.Setenv("CLAUDE_CODE_SESSION_ID", bob2Router.Session)
					fwdOut, err := run(t, "post", "--to", "peer:"+bob2WorkerSess, "--re", fmt.Sprint(bob2AskSeq), "--kind", "ask", "--json", "From alice: "+tc.question)
					if err != nil {
						t.Fatalf("router forward: %v\n%s", err, fwdOut)
					}
					var fwdRec store.Record
					if err := json.Unmarshal([]byte(fwdOut), &fwdRec); err != nil {
						t.Fatal(err)
					}
					workerMail, err := bob2St.Query(t.Context(), store.PeerMail(bob2WorkerSess, store.Window{}).Filter())
					if err != nil {
						t.Fatal(err)
					}
					if !slices.ContainsFunc(workerMail, func(r store.Record) bool { return r.Seq == fwdRec.Seq }) {
						t.Fatalf("bob2 worker subscription missed forwarded record #%d: %+v", fwdRec.Seq, workerMail)
					}
					if tc.replyToFwd {
						replyRe = fwdRec.Seq
					}
					t.Setenv("CLAUDE_CODE_SESSION_ID", bob2WorkerSess)
				} else {
					t.Setenv("CLAUDE_CODE_SESSION_ID", bob2Router.Session)
				}

				replyOut, err := run(t, "post", "--re", fmt.Sprint(replyRe), "--kind", "answer", "--json", tc.reply)
				if err != nil {
					t.Fatalf("post reply: %v\n%s", err, replyOut)
				}
				var bobReply store.Record
				if err := json.Unmarshal([]byte(replyOut), &bobReply); err != nil {
					t.Fatal(err)
				}
				wantAlice := store.PeerAddressOn(aliceID.ID(), aliceSess)
				if !slices.Equal(bobReply.To, []string{wantAlice}) {
					t.Fatalf("reply To = %v, want [%s]", bobReply.To, wantAlice)
				}
				if bobReply.Re != bob2AskSeq {
					t.Fatalf("reply Re = %d, want %d", bobReply.Re, bob2AskSeq)
				}

				if res := pushMesh(t, bob2Home, bob2St, bob2ID, "talk"); res.Pushed == 0 {
					t.Fatal("bob2 pushed 0 reply records")
				}
				pullMesh(t, aliceHome, aliceSt, aliceID, "talk")

				aliceMail, err := aliceSt.Query(t.Context(), store.PeerMail(aliceSess, store.Window{}).Filter())
				if err != nil {
					t.Fatal(err)
				}
				var matched *store.Record
				for i := range aliceMail {
					if aliceMail[i].Text == tc.reply {
						matched = &aliceMail[i]
					}
				}
				if matched == nil {
					t.Fatalf("alice channel filter missed reply %q; got %+v", tc.reply, aliceMail)
				}
				if matched.Re != aliceAsk.Seq {
					t.Fatalf("alice received reply with Re = %d, want %d", matched.Re, aliceAsk.Seq)
				}
			})
		}
	})
}
