package hook_test

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/process"

	"github.com/yasyf/cc-inbox/internal/hook"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func cleanPeerEnv(t *testing.T) {
	t.Helper()
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
}

func bindAndAnnounce(t *testing.T, st *store.Store, k store.PeerKey, drive, lane string) {
	t.Helper()
	ctx := t.Context()
	if err := st.BindLane(ctx, k, drive, lane, st.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Announce(ctx, store.Peer{Session: k.Session, Agent: k.Agent}); err != nil {
		t.Fatal(err)
	}
}

func currentProcessWindow(t *testing.T) (int, int64) {
	t.Helper()
	pid := os.Getpid()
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

func bouncedRecords(t *testing.T, st *store.Store, drive string) []store.Record {
	t.Helper()
	got, err := st.Query(t.Context(), store.Filter{Drive: drive, Kinds: []kinds.Kind{kinds.Bounced}, IncludeExpired: true})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func assertBounced(t *testing.T, got, wantAsk store.Record, wantTo string) {
	t.Helper()
	wantID := fmt.Sprintf("bounced:%d", wantAsk.Seq)
	if got.Kind != kinds.Bounced || got.Lane != peers.RegistryLane || !slices.Equal(got.To, []string{wantTo}) || got.Re != wantAsk.Seq || got.ID != wantID || got.Resolves != 0 || got.Topic != "" {
		t.Errorf("bounced record = %+v; want kind=%s lane=%s to=[%s] re=%d id=%s resolves=0 topic=\"\"", got, kinds.Bounced, peers.RegistryLane, wantTo, wantAsk.Seq, wantID)
	}
}

func TestBouncerBouncesOpenAskAfterTwoLapsedSweeps(t *testing.T) {
	cleanPeerEnv(t)
	st, clock := testutil.Store(t)
	ctx := t.Context()

	bindAndAnnounce(t, st, store.PeerKey{Session: "w-sess", Agent: "aw"}, "d", "worker")
	ask := testutil.Post(t, st, store.Record{Drive: "d", Lane: "asker", Kind: kinds.Ask, To: []string{"worker"}, Text: "is the build ready?"})

	var b hook.Bouncer
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 1: %v", err)
	}
	if got := bouncedRecords(t, st, "d"); len(got) != 0 {
		t.Fatalf("after sweep 1: bounced = %+v, want none", got)
	}

	clock.Advance(peers.StaleAfter + time.Minute)
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 2: %v", err)
	}
	if got := bouncedRecords(t, st, "d"); len(got) != 0 {
		t.Fatalf("after sweep 2: bounced = %+v, want none", got)
	}

	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 3: %v", err)
	}
	got := bouncedRecords(t, st, "d")
	if len(got) != 1 {
		t.Fatalf("after sweep 3: got %d bounced records (%+v), want 1", len(got), got)
	}
	assertBounced(t, got[0], ask, "asker")
	wantSubstr := fmt.Sprintf("worker ended with your ask %s open", ask.Name())
	if !strings.Contains(got[0].Text, wantSubstr) {
		t.Errorf("bounced text = %q, want substring %q", got[0].Text, wantSubstr)
	}

	open, err := hook.Owed(ctx, st, "d", "worker")
	if err != nil {
		t.Fatalf("Owed: %v", err)
	}
	if len(open) != 1 || open[0].Seq != ask.Seq {
		t.Fatalf("open asks after bounce = %+v, want ask #%d still open", open, ask.Seq)
	}

	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 4: %v", err)
	}
	if after := bouncedRecords(t, st, "d"); len(after) != 1 {
		t.Fatalf("after sweep 4: got %d bounced records (%+v), want 1", len(after), after)
	}
}

func TestBouncerFiltersKindsAndClosedOrSelfAsks(t *testing.T) {
	cleanPeerEnv(t)
	st, clock := testutil.Store(t)
	ctx := t.Context()

	bindAndAnnounce(t, st, store.PeerKey{Session: "w-sess", Agent: "aw"}, "d", "worker")
	blocker := testutil.Post(t, st, store.Record{Drive: "d", Lane: "asker", Kind: kinds.Blocker, To: []string{"worker"}, Text: "blocked on worker"})
	question := testutil.Post(t, st, store.Record{Drive: "d", Lane: "asker", Kind: kinds.Decide, To: []string{"worker"}, Text: "ship now?"})
	testutil.Post(t, st, store.Record{Drive: "d", Lane: "asker", Kind: kinds.Decide, To: []string{"worker"}, Text: "ship now"})
	withdrawn := testutil.Post(t, st, store.Record{Drive: "d", Lane: "asker", Kind: kinds.Ask, To: []string{"worker"}, Text: "still needed?"})
	testutil.Post(t, st, store.Record{Drive: "d", Lane: "asker", Kind: kinds.Withdraw, Re: withdrawn.Seq, Text: "withdrawn"})
	testutil.Post(t, st, store.Record{Drive: "d", Lane: "worker", Kind: kinds.Ask, To: []string{"worker"}, Text: "note to self?"})

	var b hook.Bouncer
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 1: %v", err)
	}
	clock.Advance(peers.StaleAfter + time.Minute)
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 2: %v", err)
	}
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 3: %v", err)
	}

	got := bouncedRecords(t, st, "d")
	if len(got) != 2 {
		t.Fatalf("bounced = %+v (len %d), want 2 (blocker and question-ending decide)", got, len(got))
	}
	assertBounced(t, got[0], blocker, "asker")
	assertBounced(t, got[1], question, "asker")
}

func TestBouncerNeverBouncesALaneNeverSeenRead(t *testing.T) {
	cleanPeerEnv(t)
	st, clock := testutil.Store(t)
	ctx := t.Context()

	testutil.Post(t, st, store.Record{Drive: "d", Lane: "asker", Kind: kinds.Ask, To: []string{"ghost"}, Text: "anyone there?"})

	var b hook.Bouncer
	for i := range 5 {
		if err := b.Sweep(ctx, st); err != nil {
			t.Fatalf("sweep %d: %v", i+1, err)
		}
		clock.Advance(time.Minute)
	}
	if got := bouncedRecords(t, st, "d"); len(got) != 0 {
		t.Fatalf("bounced = %+v, want none", got)
	}
}

func TestBouncerResetsWhenReaderReturnsBetweenLapsedSweeps(t *testing.T) {
	cleanPeerEnv(t)
	st, clock := testutil.Store(t)
	ctx := t.Context()

	k := store.PeerKey{Session: "w-sess", Agent: "aw"}
	bindAndAnnounce(t, st, k, "d", "worker")
	ask := testutil.Post(t, st, store.Record{Drive: "d", Lane: "asker", Kind: kinds.Ask, To: []string{"worker"}, Text: "still there?"})

	var b hook.Bouncer
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 1: %v", err)
	}
	clock.Advance(peers.StaleAfter + time.Minute)
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 2: %v", err)
	}
	if _, err := st.Announce(ctx, store.Peer{Session: k.Session, Agent: k.Agent}); err != nil {
		t.Fatal(err)
	}
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 3: %v", err)
	}
	if got := bouncedRecords(t, st, "d"); len(got) != 0 {
		t.Fatalf("after reader returned: bounced = %+v, want none", got)
	}

	clock.Advance(peers.StaleAfter + time.Minute)
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 4: %v", err)
	}
	if got := bouncedRecords(t, st, "d"); len(got) != 0 {
		t.Fatalf("after first new lapse: bounced = %+v, want none", got)
	}
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 5: %v", err)
	}
	got := bouncedRecords(t, st, "d")
	if len(got) != 1 {
		t.Fatalf("after second new lapse: got %d bounced records (%+v), want 1", len(got), got)
	}
	assertBounced(t, got[0], ask, "asker")
}

func TestBouncerSkipsStoodDownLaneWithLiveSuccessor(t *testing.T) {
	cleanPeerEnv(t)
	st, clock := testutil.Store(t)
	ctx := t.Context()

	oldKey := store.PeerKey{Session: "old-sess", Agent: "aold"}
	newKey := store.PeerKey{Session: "new-sess", Agent: "anew"}
	testutil.Post(t, st, store.Record{Drive: "d", Lane: "old-desk", Kind: kinds.State, Text: "old up"})
	bindAndAnnounce(t, st, oldKey, "d", "old-desk")
	testutil.Post(t, st, store.Record{Drive: "d", Lane: "asker", Kind: kinds.Ask, To: []string{"old-desk"}, Text: "handoff check?"})

	var b hook.Bouncer
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 1: %v", err)
	}

	testutil.Post(t, st, store.Record{Drive: "d", Lane: "root", Kind: kinds.StandDown, To: []string{"old-desk"}, Fields: store.Fields{Attrs: map[string]string{"successor": "new-desk"}}, Text: "replaced"})
	bindAndAnnounce(t, st, newKey, "d", "new-desk")
	clock.Advance(peers.StaleAfter + time.Minute)
	if _, err := st.Announce(ctx, store.Peer{Session: newKey.Session, Agent: newKey.Agent}); err != nil {
		t.Fatal(err)
	}

	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 2: %v", err)
	}
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 3: %v", err)
	}
	if got := bouncedRecords(t, st, "d"); len(got) != 0 {
		t.Fatalf("stood-down lane with live successor: bounced = %+v, want none", got)
	}
}

func TestBouncerSkipsLaneReadByLiveDaemonReadsTag(t *testing.T) {
	cleanPeerEnv(t)
	st, clock := testutil.Store(t)
	ctx := t.Context()

	bindAndAnnounce(t, st, store.PeerKey{Session: "w-sess", Agent: "aw"}, "d", "worker")
	pid, started := currentProcessWindow(t)
	if _, err := st.Announce(ctx, store.Peer{Session: "daemon-1", Role: peers.RoleDaemon, Tags: []string{"reads:worker@d"}, PID: pid, PIDStarted: started}); err != nil {
		t.Fatal(err)
	}
	ask := testutil.Post(t, st, store.Record{Drive: "d", Lane: "asker", Kind: kinds.Ask, To: []string{"worker"}, Text: "daemon reading?"})

	var b hook.Bouncer
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 1: %v", err)
	}
	clock.Advance(peers.StaleAfter + time.Minute)
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 2: %v", err)
	}
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 3: %v", err)
	}
	if got := bouncedRecords(t, st, "d"); len(got) != 0 {
		t.Fatalf("lane read by live daemon tag: bounced = %+v, want none", got)
	}

	if _, err := st.Announce(ctx, store.Peer{Session: "daemon-1", Role: peers.RoleDaemon, Tags: []string{}, PID: pid, PIDStarted: started}); err != nil {
		t.Fatal(err)
	}
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 4: %v", err)
	}
	if got := bouncedRecords(t, st, "d"); len(got) != 0 {
		t.Fatalf("after daemon dropped tag (sweep 4): bounced = %+v, want none", got)
	}
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 5: %v", err)
	}
	got := bouncedRecords(t, st, "d")
	if len(got) != 1 {
		t.Fatalf("after daemon dropped tag (sweep 5): got %d bounced records (%+v), want 1", len(got), got)
	}
	assertBounced(t, got[0], ask, "asker")
}

func TestBouncerSkipsLaneWithRemoteOriginNewestRecord(t *testing.T) {
	cleanPeerEnv(t)
	st, clock := testutil.Store(t)
	ctx := t.Context()

	bindAndAnnounce(t, st, store.PeerKey{Session: "r-sess", Agent: "arem"}, "d", "remote-lane")
	testutil.Post(t, st, store.Record{Drive: "d", Lane: "asker", Kind: kinds.Ask, To: []string{"remote-lane"}, Text: "remote check?"})

	var b hook.Bouncer
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 1: %v", err)
	}
	clock.Advance(peers.StaleAfter + time.Minute)
	if _, err := st.Apply(ctx, []store.Row{{Origin: "bbbbbbbbbbbbbbbb", OriginSeq: 1, Drive: "d", Lane: "remote-lane", Kind: kinds.State, At: clock.Now(), Text: "remote up", Source: "post"}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 2: %v", err)
	}
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 3: %v", err)
	}
	if got := bouncedRecords(t, st, "d"); len(got) != 0 {
		t.Fatalf("remote-origin lane: bounced = %+v, want none", got)
	}
}

func TestBouncerPostsNothingOnNonOwnerNode(t *testing.T) {
	cleanPeerEnv(t)
	st, clock := testutil.Store(t)
	ctx := t.Context()

	bindAndAnnounce(t, st, store.PeerKey{Session: "w-sess", Agent: "aw"}, "d", "worker")
	testutil.Post(t, st, store.Record{Drive: "d", Lane: "asker", Kind: kinds.Ask, To: []string{"worker"}, Text: "replica check?"})

	var b hook.Bouncer
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 1: %v", err)
	}
	st.SetOwner(false)
	clock.Advance(peers.StaleAfter + time.Minute)
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 2: %v", err)
	}
	if err := b.Sweep(ctx, st); err != nil {
		t.Fatalf("sweep 3: %v", err)
	}
	if got := bouncedRecords(t, st, "d"); len(got) != 0 {
		t.Fatalf("non-owner node: bounced = %+v, want none", got)
	}
}
