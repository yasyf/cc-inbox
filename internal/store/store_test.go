package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func open(t *testing.T) (*store.Store, *testutil.Clock) {
	t.Helper()
	return testutil.Store(t)
}

func post(t *testing.T, st *store.Store, r store.Record) store.Record {
	t.Helper()
	return testutil.Post(t, st, r)
}

func TestPostValidation(t *testing.T) {
	st, _ := open(t)
	tests := []struct {
		name string
		r    store.Record
		want string
	}{
		{"no drive", store.Record{Lane: "l", Kind: kinds.Note, Text: "x"}, "no drive"},
		{"no lane", store.Record{Drive: "d", Kind: kinds.Note, Text: "x"}, "lane is required"},
		{"empty text", store.Record{Drive: "d", Lane: "l", Kind: kinds.Note, Text: "  "}, "text is required"},
		{"too long", store.Record{Drive: "d", Lane: "l", Kind: kinds.Note, Text: strings.Repeat("é", 401)}, "exceeds 400"},
		{"opened needs pr", store.Record{Drive: "d", Lane: "l", Kind: kinds.Opened, Text: "x"}, "requires --pr"},
		{"answer needs re", store.Record{Drive: "d", Lane: "l", Kind: kinds.Answer, Text: "x"}, "requires --re, --resolves or --topic"},
		{"digest is internal", store.Record{Drive: "d", Lane: "l", Kind: kinds.Digest, Text: "x"}, "written only by cci"},
		{"hold names a pr in text", store.Record{Drive: "d", Lane: "l", Kind: kinds.Hold, Text: "HOLD #39489 until the canary clears"}, "hold names #39489 without --pr, and a hold holds only its --pr targets: add --pr for each pull request this hold stops, such as --pr 39489"},
		{"hold names a pr in topic", store.Record{Drive: "d", Lane: "l", Kind: kinds.Hold, Topic: "#39489", Text: "hold"}, "such as --pr 39489"},
		{"hold names an owner/repo pr", store.Record{Drive: "d", Lane: "l", Kind: kinds.Hold, Text: "hold yasyf/cc-inbox#93"}, "hold names #93"},
		{"blocked until is not a span", store.Record{Drive: "d", Lane: "l", Kind: kinds.Blocked, Text: "lr wait on the canary", Fields: store.Fields{Attrs: map[string]string{"until": "45"}}}, `until="45" is not a span`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := st.Post(context.Background(), tt.r, 0)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("Post() error = %v, want containing %q", err, tt.want)
			}
		})
	}
	if _, _, err := st.Post(context.Background(), store.Record{Drive: "d", Lane: "l", Kind: kinds.Note, Text: strings.Repeat("é", 400)}, 0); err != nil {
		t.Fatalf("400-rune text rejected: %v", err)
	}
	for _, r := range []store.Record{
		{Drive: "d", Lane: "l", Kind: kinds.Hold, Text: "hold the queue"},
		{Drive: "d", Lane: "l", Kind: kinds.Hold, Topic: "#39489", Text: "hold #39489", Refs: store.Refs{PRs: []store.PR{{Repo: "Forge-AI/monorepo", Number: 39489}}}},
		{Drive: "d", Lane: "l", Kind: kinds.Hold, Text: "hold #1 behind the test PR #2", Refs: store.Refs{PRs: []store.PR{{Number: 1}}}},
		{Drive: "d", Lane: "l", Kind: kinds.Note, Text: "watching #39489"},
		{Drive: "d", Lane: "l", Kind: kinds.Blocker, Text: "waits on #89603 and #7"},
		{Drive: "d", Lane: "l", Kind: kinds.Blocked, Topic: "#89604", Text: "blocked per #89603"},
		{Drive: "d", Lane: "l", Kind: kinds.Blocked, Text: "lr wait on the canary", Fields: store.Fields{Attrs: map[string]string{"until": "45m"}}},
	} {
		if _, _, err := st.Post(context.Background(), r, 0); err != nil {
			t.Fatalf("Post(%+v) = %v", r, err)
		}
	}
}

func TestDedupeWindow(t *testing.T) {
	st, c := open(t)
	ctx := context.Background()
	first := post(t, st, store.Record{Kind: kinds.State, Text: "green at  abc"})
	c.Advance(5 * time.Minute)
	again, dup, err := st.Post(ctx, store.Record{Drive: "d", Lane: "lane-a", Kind: kinds.State, Text: "green at abc"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !dup || again.Seq != first.Seq {
		t.Fatalf("within window: dup=%v seq=%d, want dup of #%d", dup, again.Seq, first.Seq)
	}
	other := post(t, st, store.Record{Lane: "lane-b", Kind: kinds.State, Text: "green at abc"})
	if other.Seq == first.Seq {
		t.Fatal("another lane's identical text was deduped")
	}
	c.Advance(6 * time.Minute)
	later, dup, err := st.Post(ctx, store.Record{Drive: "d", Lane: "lane-a", Kind: kinds.State, Text: "green at abc"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if dup || later.Seq == first.Seq {
		t.Fatalf("after window: dup=%v seq=%d, want a new record", dup, later.Seq)
	}
}

func TestARecordRepostedAfterItsTwinWasResolvedLands(t *testing.T) {
	st, c := open(t)
	ctx := context.Background()
	withdraw := store.Record{Drive: "d", Lane: "meta-desk-3", Kind: kinds.Go, To: []string{"desk-runner"}, Text: "orca-desk: withdraw R497770"}
	other := post(t, st, store.Record{Lane: "meta-desk-3", Kind: kinds.Go, To: []string{"desk-runner"}, Text: "orca-desk: withdraw R498517"})
	first := post(t, st, withdraw)
	c.Advance(time.Minute)
	if again, dup, err := st.Post(ctx, withdraw, 0); err != nil || !dup || again.Seq != first.Seq {
		t.Fatalf("re-post while #%d is open = #%d dup=%v %v; want the open twin", first.Seq, again.Seq, dup, err)
	}
	post(t, st, store.Record{Lane: "meta-desk-3", Kind: kinds.Answer, To: []string{"desk-runner"}, Re: other.Seq, Resolves: other.Seq, AlsoResolves: []int64{first.Seq}, Text: "Cancel my withdraws: do not fence either dispatch"})
	c.Advance(time.Minute)
	again, dup, err := st.Post(ctx, withdraw, 0)
	if err != nil || dup || again.Seq == first.Seq {
		t.Fatalf("re-post after the cancel resolved #%d = #%d dup=%v %v; want a new record", first.Seq, again.Seq, dup, err)
	}
	if twin, dup, err := st.Post(ctx, withdraw, 0); err != nil || !dup || twin.Seq != again.Seq {
		t.Fatalf("re-post while #%d is open = #%d dup=%v %v; want the open twin", again.Seq, twin.Seq, dup, err)
	}
}

func TestPostAtStoresTheCallersTime(t *testing.T) {
	st, c := open(t)
	ctx := context.Background()
	at := c.Now()
	c.Advance(3 * time.Minute)
	first, dup, err := st.PostAt(ctx, withDrive(store.Record{ID: "relay-84", Kind: kinds.Note, Text: "R84 (3:00 PM) relay to api"}), 0, at)
	if err != nil || dup || !first.At.Equal(at) {
		t.Fatalf("PostAt() = at %s, dup=%v, %v; want a new record at %s", first.At, dup, err, at)
	}
	if stored, err := st.Get(ctx, first.Seq); err != nil || !stored.At.Equal(at) {
		t.Fatalf("stored record at %s, %v; want %s", stored.At, err, at)
	}
	c.Advance(time.Hour)
	again, dup, err := st.PostAt(ctx, withDrive(store.Record{ID: "relay-84", Kind: kinds.Note, Text: "R84 (4:03 PM) relay to api"}), 0, c.Now())
	if err != nil || !dup || again.Seq != first.Seq || again.Text != first.Text || !again.At.Equal(at) {
		t.Fatalf("repost with the same id an hour later = #%d %q at %s, dup=%v, %v; want the stored #%d %q at %s", again.Seq, again.Text, again.At, dup, err, first.Seq, first.Text, at)
	}
}

func TestDedupeKeysAddressing(t *testing.T) {
	st, _ := open(t)
	ctx := context.Background()
	const text = "Superseded by #27825 (standing)."
	base := store.Record{Kind: kinds.Done, Text: text, Re: 27805}
	first := post(t, st, base)
	tests := []struct {
		name string
		r    store.Record
	}{
		{"re", store.Record{Kind: kinds.Done, Text: text, Re: 27813}},
		{"topic", store.Record{Kind: kinds.Done, Text: text, Re: 27805, Topic: "#27825"}},
		{"to", store.Record{Kind: kinds.Done, Text: text, Re: 27805, To: []string{"root"}}},
		{"kind", store.Record{Kind: kinds.Note, Text: text, Re: 27805}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, dup, err := st.Post(ctx, withDrive(tt.r), 0)
			if err != nil {
				t.Fatal(err)
			}
			if dup || got.Seq == first.Seq {
				t.Fatalf("dup=%v seq=%d, want a record distinct from #%d", dup, got.Seq, first.Seq)
			}
		})
	}
	for _, r := range []store.Record{base, {Kind: kinds.Done, Text: text, Re: 27805, To: []string{"root", "main"}}} {
		first := post(t, st, r)
		again, dup, err := st.Post(ctx, withDrive(r), 0)
		if err != nil {
			t.Fatal(err)
		}
		if !dup || again.Seq != first.Seq {
			t.Fatalf("identical post: dup=%v seq=%d, want dup of #%d", dup, again.Seq, first.Seq)
		}
	}
	reordered, dup, err := st.Post(ctx, withDrive(store.Record{Kind: kinds.Done, Text: text, Re: 27805, To: []string{"main", "root"}}), 0)
	if err != nil {
		t.Fatal(err)
	}
	if !dup {
		t.Fatalf("reordered --to was not deduped: seq=%d", reordered.Seq)
	}
}

func withDrive(r store.Record) store.Record {
	r.Drive, r.Lane = "d", "lane-a"
	return r
}

func TestExpiry(t *testing.T) {
	st, c := open(t)
	ctx := context.Background()
	post(t, st, store.Record{Kind: kinds.Note, Text: "ephemeral"})
	post(t, st, store.Record{Kind: kinds.Go, Text: "durable"})
	short, _, err := st.Post(ctx, store.Record{Drive: "d", Lane: "lane-a", Kind: kinds.Go, Text: "short"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if short.ExpiresAt == nil {
		t.Fatal("--ttl did not set an expiry on a durable kind")
	}
	c.Advance(2 * time.Hour)
	visible, err := st.Query(ctx, store.Filter{Drive: "d"})
	if err != nil {
		t.Fatal(err)
	}
	if got := texts(visible); got != "ephemeral,durable" {
		t.Fatalf("after 2h visible = %s", got)
	}
	c.Advance(23 * time.Hour)
	visible, err = st.Query(ctx, store.Filter{Drive: "d"})
	if err != nil {
		t.Fatal(err)
	}
	if got := texts(visible); got != "durable" {
		t.Fatalf("after 25h visible = %s", got)
	}
	all, err := st.Query(ctx, store.Filter{Drive: "d", IncludeExpired: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 {
		t.Fatalf("IncludeExpired returned %d records, want 3", len(all))
	}
}

func texts(rs []store.Record) string {
	out := make([]string, len(rs))
	for i, r := range rs {
		out[i] = r.Text
	}
	return strings.Join(out, ",")
}

func TestConcurrentWriters(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	const writers, each = 8, 25
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := range writers {
		wg.Go(func() {
			st, err := store.Open(ctx, dir)
			if err != nil {
				errs <- err
				return
			}
			defer func() { _ = st.Close() }()
			for i := range each {
				if _, _, err := st.Post(ctx, store.Record{Drive: "d", Lane: fmt.Sprintf("w%d", w), Kind: kinds.Note, Text: fmt.Sprintf("n%d", i)}, 0); err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	st, err := store.Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	n, err := st.Count(ctx, store.Filter{Drive: "d"})
	if err != nil {
		t.Fatal(err)
	}
	if n != writers*each {
		t.Fatalf("Count() = %d, want %d", n, writers*each)
	}
}

func TestCursorNeverMovesBack(t *testing.T) {
	st, _ := open(t)
	ctx := context.Background()
	if _, ok, err := st.Cursor(ctx, "s", "d"); err != nil || ok {
		t.Fatalf("fresh cursor ok=%v err=%v", ok, err)
	}
	for _, seq := range []int64{5, 3} {
		if err := st.SetCursor(ctx, "s", "d", seq); err != nil {
			t.Fatal(err)
		}
	}
	got, ok, err := st.Cursor(ctx, "s", "d")
	if err != nil || !ok || got != 5 {
		t.Fatalf("Cursor() = %d, %v, %v; want 5", got, ok, err)
	}
}

func TestOpenItems(t *testing.T) {
	st, _ := open(t)
	ctx := context.Background()
	ask := post(t, st, store.Record{Kind: kinds.Ask, Text: "which bucket?"})
	decide := post(t, st, store.Record{Kind: kinds.Decide, Text: "A or B", Topic: "#30427"})
	hold := post(t, st, store.Record{Kind: kinds.Hold, Text: "hold the queue", Topic: "#30431", Refs: store.Refs{PRs: []store.PR{{Number: 30431}}}})
	incident := post(t, st, store.Record{Kind: kinds.Incident, Text: "sanddb down", Topic: "hsbc-2147"})
	imported := []store.Ingestion{{Record: store.Record{Drive: "d", Lane: "runner", Kind: kinds.Decide, At: st.Now(), Text: "imported question", Source: "import:/inbox/runner.md"}, LineHash: "h1"}}
	if _, err := st.IngestAll(ctx, imported); err != nil {
		t.Fatal(err)
	}
	post(t, st, store.Record{Lane: "root", Kind: kinds.Answer, Text: "seeded bucket", Re: ask.Seq})
	post(t, st, store.Record{Lane: "root", Kind: kinds.Go, Text: "pick A", Topic: "#30427"})
	post(t, st, store.Record{Lane: "root", Kind: kinds.Lift, Text: "unrelated", Topic: "#99999"})
	post(t, st, store.Record{Lane: "root", Kind: kinds.Done, Text: "wrong pairing", Re: hold.Seq})
	open, err := st.OpenItems(ctx, "d")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]int64, 0, len(open))
	for _, r := range open {
		got = append(got, r.Seq)
	}
	if fmt.Sprint(got) != fmt.Sprint([]int64{hold.Seq, incident.Seq}) {
		t.Fatalf("open = %v, want hold #%d and incident #%d (decide #%d closed by topic)", got, hold.Seq, incident.Seq, decide.Seq)
	}
}

func TestOpenAmongTakesMoreSeqsThanSQLiteBinds(t *testing.T) {
	st, _ := open(t)
	ctx := context.Background()
	ask := post(t, st, store.Record{Kind: kinds.Ask, Text: "the one tracked opener"})
	seqs := make([]int64, testutil.VariableLimit(ctx, t, st)+1)
	for i := range seqs {
		seqs[i] = ask.Seq
		if i%2 == 1 {
			seqs[i] += int64(i)
		}
	}
	got, err := st.OpenAmong(ctx, "d", seqs)
	if err != nil {
		t.Fatalf("OpenAmong(%d seqs) = %v; want no limit on how many seqs it takes", len(seqs), err)
	}
	if len(got) != 1 || got[0].Seq != ask.Seq || got[0].Text != ask.Text {
		t.Fatalf("OpenAmong(%d seqs) = %+v; want only the tracked opener #%d", len(seqs), got, ask.Seq)
	}
}

func TestCompact(t *testing.T) {
	st, c := open(t)
	ctx := context.Background()
	post(t, st, store.Record{Kind: kinds.Go, Text: "old go"})
	post(t, st, store.Record{Lane: "lane-b", Kind: kinds.Note, Text: "old note"})
	hold := post(t, st, store.Record{Kind: kinds.Hold, Text: "still held", Topic: "#1", Refs: store.Refs{PRs: []store.PR{{Number: 1}}}})
	c.Advance(72 * time.Hour)
	fresh := post(t, st, store.Record{Kind: kinds.Go, Text: "new go"})
	res, err := st.Compact(ctx, "d", 48*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if res != (store.CompactResult{Folded: 2, Digests: 1}) {
		t.Fatalf("Compact() = %+v", res)
	}
	again, err := st.Compact(ctx, "d", 48*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if again != (store.CompactResult{}) {
		t.Fatalf("second Compact() = %+v, want no-op", again)
	}
	all, err := st.Query(ctx, store.Filter{Drive: "d", IncludeExpired: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 || all[0].Seq != hold.Seq || all[1].Seq != fresh.Seq || all[2].Kind != kinds.Digest {
		t.Fatalf("after compact = %+v", all)
	}
	d := all[2]
	if d.Fields.Counts["total"] != 2 || d.Fields.Counts["kind:go"] != 1 || d.Fields.Counts["lane:lane-b"] != 1 {
		t.Fatalf("digest counts = %v", d.Fields.Counts)
	}
	if !strings.HasPrefix(d.Text, "2026-10-04: 2 records.") {
		t.Fatalf("digest text = %q", d.Text)
	}
}

func TestBindingSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	st, err := store.Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Bind(ctx, store.PeerKey{Session: "s"}, "d", true); err != nil {
		t.Fatal(err)
	}
	b, ok, err := st.Binding(ctx, store.PeerKey{Session: "s"})
	if err != nil || !ok || b != (store.Binding{Drive: "d", Root: true}) {
		t.Fatalf("Binding() = %+v %v %v", b, ok, err)
	}
	_ = st.Close()
	if _, err := store.Open(ctx, dir); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if !errors.Is(store.Validate(store.Record{}), store.ErrNoDrive) {
		t.Fatal("Validate on an empty record did not report ErrNoDrive")
	}
}

func TestBindLaneNeverMovesABoundDriveOrLane(t *testing.T) {
	st, clock := open(t)
	ctx := context.Background()
	k := store.PeerKey{Session: "s", Agent: "a-owner"}
	if _, err := st.Announce(ctx, store.Peer{Session: k.Session, Agent: k.Agent}); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		bind func() error
		want store.Binding
	}{
		{func() error { return st.BindLane(ctx, k, "a", "owner", clock.Now()) }, store.Binding{Drive: "a", Lane: "owner"}},
		{func() error { return st.BindLane(ctx, k, "b", "owner", clock.Now()) }, store.Binding{Drive: "a", Lane: "owner"}},
		{func() error { return st.BindLane(ctx, k, "a", "root", clock.Now()) }, store.Binding{Drive: "a", Lane: "owner"}},
		{func() error { return st.Bind(ctx, k, "b", false) }, store.Binding{Drive: "b"}},
		{func() error { return st.BindLane(ctx, k, "b", "owner", clock.Now()) }, store.Binding{Drive: "b", Lane: "owner"}},
		{func() error { return st.BindLane(ctx, k, "b", "desk", clock.Now()) }, store.Binding{Drive: "b", Lane: "owner"}},
	} {
		if err := step.bind(); err != nil {
			t.Fatal(err)
		}
		if b, ok, err := st.Binding(ctx, k); err != nil || !ok || b != step.want {
			t.Fatalf("Binding() = %+v %v %v; want %+v", b, ok, err, step.want)
		}
	}
}

func TestUnbindClearsDriveRootLaneAndInferredRole(t *testing.T) {
	st, clock := open(t)
	ctx := context.Background()
	root := store.PeerKey{Session: "root-s"}
	if err := st.Bind(ctx, root, "d", true); err != nil {
		t.Fatal(err)
	}
	if err := st.Unbind(ctx, root); err != nil {
		t.Fatal(err)
	}
	if b, ok, err := st.Binding(ctx, root); err != nil || ok {
		t.Fatalf("Binding(root) after Unbind = %+v %v %v; want none", b, ok, err)
	}
	if p, err := st.Peer(ctx, root); err != nil || p.Drive != "" || p.Root || p.Lane != "" || p.Role != "session" {
		t.Fatalf("Peer(root) after Unbind = %+v, %v; want unbound session role", p, err)
	}

	sub := store.PeerKey{Session: "root-s", Agent: "a-worker"}
	if err := st.BindLane(ctx, sub, "d", "worker", clock.Now()); err != nil {
		t.Fatal(err)
	}
	if err := st.Unbind(ctx, sub); err != nil {
		t.Fatal(err)
	}
	if b, ok, err := st.Binding(ctx, sub); err != nil || ok {
		t.Fatalf("Binding(sub) after Unbind = %+v %v %v; want none", b, ok, err)
	}
	if p, err := st.Peer(ctx, sub); err != nil || p.Drive != "" || p.Root || p.Lane != "" || p.Role != "agent" {
		t.Fatalf("Peer(sub) after Unbind = %+v, %v; want unbound agent role", p, err)
	}

	desk := store.PeerKey{Session: "desk-s"}
	if _, err := st.Announce(ctx, store.Peer{Session: desk.Session, Role: "desk"}); err != nil {
		t.Fatal(err)
	}
	if err := st.Bind(ctx, desk, "d", false); err != nil {
		t.Fatal(err)
	}
	if err := st.Unbind(ctx, desk); err != nil {
		t.Fatal(err)
	}
	if p, err := st.Peer(ctx, desk); err != nil || p.Drive != "" || p.Role != "desk" {
		t.Fatalf("Peer(desk) after Unbind = %+v, %v; want explicit desk role kept", p, err)
	}

	if err := st.Unbind(ctx, store.PeerKey{Session: "never-bound"}); err != nil {
		t.Fatalf("Unbind(never-bound) = %v", err)
	}
}

func TestDeploymentRefsCloseOnlyMatchingLaterBlocks(t *testing.T) {
	st, c := open(t)
	ctx := context.Background()
	hold := post(t, st, store.Record{Kind: kinds.Hold, Text: "native hold", Refs: store.Refs{Stacks: []string{"api/plat-usw2-prod"}}})
	post(t, st, store.Record{Kind: kinds.FixLive, Text: "fix live on the held stack", Refs: store.Refs{Stacks: []string{"api/plat-usw2-prod"}}})
	at := c.Now()
	imported := func(kind kinds.Kind, minutes int, line string, refs store.Refs) store.Ingestion {
		return store.Ingestion{Record: store.Record{Drive: "d", Lane: "walker", Kind: kind, At: at.Add(time.Duration(minutes) * time.Minute), Text: line, Refs: refs, Source: "import:/deploy-go.md"}, LineHash: line}
	}
	if _, err := st.IngestAll(ctx, []store.Ingestion{
		imported(kinds.FixLive, -60, "fix for an earlier regression", store.Refs{Stacks: []string{"storage/tnt-usw2-buckets"}}),
		imported(kinds.Defect, 0, "regression after that fix", store.Refs{Stacks: []string{"storage/tnt-usw2-buckets"}}),
		imported(kinds.Defect, 1, "tenant a plan red", store.Refs{Stacks: []string{"api/tnt-usw2-aaaa"}, Targets: []string{"api"}}),
		imported(kinds.FixLive, 2, "tenant b fixed", store.Refs{Stacks: []string{"api/tnt-usw2-bbbb"}, Targets: []string{"api"}}),
	}); err != nil {
		t.Fatal(err)
	}
	items, err := st.OpenItems(ctx, "d")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, 0, len(items))
	for _, r := range items {
		got = append(got, r.Text)
	}
	if want := []string{"native hold", "regression after that fix", "tenant a plan red"}; !slices.Equal(got, want) {
		t.Fatalf("open = %q, want %q (hold #%d)", got, want, hold.Seq)
	}
}

func TestPostRedactsTokens(t *testing.T) {
	st, _ := open(t)
	ctx := context.Background()
	github := "ghs_" + strings.Repeat("Xq7Rt2", 6)
	buildkite := "bkua_" + strings.Repeat("3f9a0c1e", 5)
	posted := post(t, st, store.Record{
		Kind:   kinds.Note,
		Text:   "clone with https://x-access-token:" + github + "@github.com and BUILDKITE_TOKEN=" + buildkite,
		Refs:   store.Refs{URL: "https://example.com/?token=" + github},
		Fields: store.Fields{Attrs: map[string]string{"token": buildkite}},
		Body:   []byte(`{"auth":"` + github + `"}`),
	})
	got, err := st.Get(ctx, posted.Seq)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	stored := string(raw)
	for _, token := range []string{github, buildkite} {
		if strings.Contains(stored, token) {
			t.Fatalf("stored record carries %s: %s", token, stored)
		}
	}
	if want := "clone with https://x-access-token:[redacted:github-token]@github.com and BUILDKITE_TOKEN=[redacted:buildkite-token]"; got.Text != want {
		t.Fatalf("Text = %q, want %q", got.Text, want)
	}
	if got.Refs.URL != "https://example.com/?token=[redacted:github-token]" || got.Fields.Attrs["token"] != "[redacted:buildkite-token]" || string(got.Body) != `{"auth":"[redacted:github-token]"}` {
		t.Fatalf("refs, fields or body unredacted: %s", stored)
	}

	text, path, err := st.Fit(strings.Repeat("long ", 100) + github + " " + buildkite)
	if err != nil {
		t.Fatal(err)
	}
	blob, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{github, buildkite} {
		if strings.Contains(string(blob), token) || strings.Contains(text, token) {
			t.Fatalf("blob carries %s: %s", token, blob)
		}
	}
	if !strings.Contains(string(blob), "[redacted:github-token] [redacted:buildkite-token]") {
		t.Fatalf("blob = %q, want both markers", blob)
	}
}

func TestPostAllBindsBeforeItPostsInOneCommit(t *testing.T) {
	st, clock := open(t)
	ctx := context.Background()
	waiting := post(t, st, store.Record{Lane: "root", Kind: kinds.Note, Text: "for api before it starts", To: []string{"api"}})
	k := store.PeerKey{Session: "s-api"}
	bind := &store.LaneBinding{Key: k, Drive: "d", Lane: "api", Started: clock.Now().Add(time.Hour)}
	posted, err := st.PostAll(ctx, bind, []store.Record{
		{Drive: "d", Lane: "api", Kind: kinds.Note, Text: "first"},
		{Drive: "d", Lane: "api", Kind: kinds.Note, Text: "second"},
	}, 0, clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(posted) != 2 || posted[0].Duplicate || posted[1].Duplicate || posted[0].Record.Text != "first" || posted[1].Record.Text != "second" || posted[1].Record.Seq != posted[0].Record.Seq+1 {
		t.Fatalf("PostAll() = %+v; want first then second, both new and consecutive", posted)
	}
	if b, ok, err := st.Binding(ctx, k); err != nil || !ok || b != (store.Binding{Drive: "d", Lane: "api"}) {
		t.Fatalf("Binding() = %+v %v %v", b, ok, err)
	}
	if seq, ok, err := st.Cursor(ctx, store.LaneCursor(k), "d"); err != nil || !ok || seq != waiting.Seq-1 {
		t.Fatalf("lane cursor = %d %v %v; want %d, before the record waiting for the lane", seq, ok, err, waiting.Seq-1)
	}
}

func TestPostAllReturnsADuplicateAndStillPostsTheRest(t *testing.T) {
	st, clock := open(t)
	ctx := context.Background()
	stored := post(t, st, store.Record{ID: "once", Kind: kinds.Note, Text: "stored"})
	posted, err := st.PostAll(ctx, nil, []store.Record{
		{Drive: "d", Lane: "lane-a", ID: "once", Kind: kinds.Note, Text: "stored"},
		{Drive: "d", Lane: "lane-a", Kind: kinds.Note, Text: "fresh"},
	}, 0, clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(posted) != 2 || !posted[0].Duplicate || posted[0].Record.Seq != stored.Seq || posted[1].Duplicate || posted[1].Record.Seq <= stored.Seq {
		t.Fatalf("PostAll() = %+v; want the stored #%d as a duplicate, then a new record", posted, stored.Seq)
	}
	if got, err := st.Get(ctx, posted[1].Record.Seq); err != nil || got.Text != "fresh" {
		t.Fatalf("Get(%d) = %+v %v", posted[1].Record.Seq, got, err)
	}
}

func TestPostAllStoresNothingWhenARecordFails(t *testing.T) {
	for _, tc := range []struct {
		name   string
		failed store.Record
		want   string
	}{
		{"invalid", store.Record{Drive: "d", Lane: "api", Kind: kinds.Note, Text: " "}, "text is required"},
		{"missing target", store.Record{Drive: "d", Lane: "api", Kind: kinds.Answer, Text: "done", Resolves: 9999}, "names no record"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, clock := open(t)
			ctx := context.Background()
			before := post(t, st, store.Record{Kind: kinds.Note, Text: "before"})
			k := store.PeerKey{Session: "s-api"}
			bind := &store.LaneBinding{Key: k, Drive: "d", Lane: "api", Started: clock.Now()}
			_, err := st.PostAll(ctx, bind, []store.Record{{Drive: "d", Lane: "api", Kind: kinds.Note, Text: "lands only with the rest"}, tc.failed}, 0, clock.Now())
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("PostAll() error = %v; want %q", err, tc.want)
			}
			if seq, err := st.MaxSeq(ctx); err != nil || seq != before.Seq {
				t.Fatalf("MaxSeq() = %d %v; want %d", seq, err, before.Seq)
			}
			if b, ok, err := st.Binding(ctx, k); err != nil || ok {
				t.Fatalf("Binding() = %+v %v %v; want no binding", b, ok, err)
			}
		})
	}
}
