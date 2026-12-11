package store_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func TestClaimsExplicitAndDerived(t *testing.T) {
	st, clock := testutil.Store(t)
	ctx := context.Background()
	if err := st.Bind(ctx, store.PeerKey{Session: "root-1"}, "d", true); err != nil {
		t.Fatal(err)
	}
	if err := st.BindLane(ctx, store.PeerKey{Session: "lane-1"}, "d", "api", clock.Now()); err != nil {
		t.Fatal(err)
	}
	opened := testutil.Post(t, st, store.Record{Lane: "root", Kind: kinds.Opened, Text: "fix", Refs: store.Refs{PRs: []store.PR{{Number: 34363}}, Builds: []string{"https://buildkite.com/forge/ci/builds/4860"}}})
	clock.Advance(time.Minute)
	testutil.Post(t, st, store.Record{Lane: "api", Kind: kinds.State, Text: "deploying", Refs: store.Refs{Stacks: []string{"api/plat-usw2-prod"}, Targets: []string{"api"}}})
	testutil.Post(t, st, store.Record{Lane: "nobody", Kind: kinds.Opened, Text: "orphan", Refs: store.Refs{PRs: []store.PR{{Number: 1}}}})
	clock.Advance(time.Minute)
	if _, err := st.Claim(ctx, store.Claim{Session: "lane-1", Rel: "watches", Kind: "pr", Key: "34363"}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Claim(ctx, store.Claim{Session: "root-1", Rel: "owns", Kind: "thread", Key: "C1/1.2"}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Claim(ctx, store.Claim{Session: "", Rel: "owns", Kind: "pr", Key: "1"}); err == nil {
		t.Fatal("Claim() accepted an empty session")
	}
	type want struct{ session, rel, kind, key, source string }
	tests := []struct {
		name string
		f    store.ClaimFilter
		want []want
	}{
		{"by pr, newest first", store.ClaimFilter{Kind: "pr", Key: "34363"}, []want{{"lane-1", "watches", "pr", "34363", "claim"}, {"root-1", "opened", "pr", "34363", "#1"}}},
		{"by build number against a URL", store.ClaimFilter{Kind: "build", Key: "4860"}, []want{{"root-1", "opened", "build", "https://buildkite.com/forge/ci/builds/4860", "#1"}}},
		{"by stack", store.ClaimFilter{Kind: "stack", Key: "api/plat-usw2-prod"}, []want{{"lane-1", "mentioned", "stack", "api/plat-usw2-prod", "#2"}}},
		{"by rel", store.ClaimFilter{Rel: "owns"}, []want{{"root-1", "owns", "thread", "C1/1.2", "claim"}}},
		{"by session", store.ClaimFilter{Sessions: []string{"lane-1"}, Kind: "target"}, []want{{"lane-1", "mentioned", "target", "api", "#2"}}},
		{"unbound lane derives nothing", store.ClaimFilter{Kind: "pr", Key: "1"}, nil},
		{"build wildcards are literal", store.ClaimFilter{Kind: "build", Key: "48_0"}, nil},
		{"build percent is literal", store.ClaimFilter{Kind: "build", Key: "%"}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := st.Claims(ctx, tt.f)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("Claims() = %+v, want %+v", got, tt.want)
			}
			for i, w := range tt.want {
				if got[i].Session != w.session || got[i].Rel != w.rel || got[i].Kind != w.kind || got[i].Key != w.key || got[i].Source != w.source {
					t.Fatalf("Claims()[%d] = %+v, want %+v", i, got[i], w)
				}
			}
		})
	}
	if got, err := st.Claims(ctx, store.ClaimFilter{Kind: "pr", Key: "34363", Sessions: []string{"root-1"}}); err != nil || len(got) != 1 || !got[0].At.Equal(opened.At) {
		t.Fatalf("derived claim time = %+v, %v; want %v", got, err, opened.At)
	}
	removed, err := st.Unclaim(ctx, store.Claim{Session: "lane-1", Rel: "watches", Kind: "pr", Key: "34363"})
	if err != nil || !removed {
		t.Fatalf("Unclaim() = %v, %v", removed, err)
	}
	if removed, err = st.Unclaim(ctx, store.Claim{Session: "lane-1", Rel: "watches", Kind: "pr", Key: "34363"}); err != nil || removed {
		t.Fatalf("second Unclaim() = %v, %v", removed, err)
	}
	if _, _, err := store.ParseRef("pr"); err == nil {
		t.Fatal("ParseRef() accepted a bare kind")
	}
}

func TestCrossDriveDelivery(t *testing.T) {
	st, _ := testutil.Store(t)
	ctx := context.Background()
	ask := testutil.Post(t, st, store.Record{Drive: "a", Lane: "root", Kind: kinds.Ask, Text: "take it?", To: []string{store.PeerAddress("sess-b")}})
	testutil.Post(t, st, store.Record{Drive: "a", Lane: "root", Kind: kinds.Go, Text: "go", To: []string{"root@b"}})
	testutil.Post(t, st, store.Record{Drive: "a", Lane: "root", Kind: kinds.Go, Text: "api go", To: []string{"api@b"}})
	testutil.Post(t, st, store.Record{Drive: "a", Lane: "root", Kind: kinds.State, Text: "a broadcast"})
	testutil.Post(t, st, store.Record{Drive: "b", Lane: "walker", Kind: kinds.State, Text: "b broadcast"})
	tests := []struct {
		name string
		f    store.Filter
		want []string
	}{
		{"b's root reader", store.Filter{Drive: "b", Peer: "sess-b", For: "root"}, []string{"take it?", "go", "b broadcast"}},
		{"b's root by main alias", store.Filter{Drive: "b", For: "main"}, []string{"go", "b broadcast"}},
		{"b's api lane hook delivery", store.Filter{Drive: "b", Peer: "sess-api", To: "api"}, []string{"api go"}},
		{"plain drive read stays in the drive", store.Filter{Drive: "b"}, []string{"b broadcast"}},
		{"kind selector gates only the drive branch", store.Filter{Drive: "b", Peer: "sess-b", For: "root", Kinds: []kinds.Kind{kinds.Go}}, []string{"take it?", "go"}},
		{"peer with no drive match", store.Filter{Drive: "c", Peer: "sess-b"}, []string{"take it?"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := st.Query(ctx, tt.f)
			if err != nil {
				t.Fatal(err)
			}
			texts := make([]string, len(got))
			for i, r := range got {
				texts[i] = r.Text
			}
			if strings.Join(texts, "|") != strings.Join(tt.want, "|") {
				t.Fatalf("Query() = %v, want %v", texts, tt.want)
			}
		})
	}
	if _, _, err := st.Post(ctx, store.Record{Drive: "b", Lane: "root", Kind: kinds.Answer, Text: "yes", Resolves: ask.Seq, Source: "post"}, 0); err != nil {
		t.Fatalf("cross-drive resolve: %v", err)
	}
	local := testutil.Post(t, st, store.Record{Drive: "a", Lane: "root", Kind: kinds.Ask, Text: "local only"})
	if _, _, err := st.Post(ctx, store.Record{Drive: "b", Lane: "root", Kind: kinds.Answer, Text: "no", Resolves: local.Seq, Source: "post"}, 0); err == nil {
		t.Fatal("resolved a record of another drive that was not addressed across drives")
	}
	resolved, err := st.Resolvers(ctx, "a")
	if err != nil || resolved[ask.Seq] == 0 {
		t.Fatalf("Resolvers(a) = %v, %v; want %d resolved", resolved, err, ask.Seq)
	}
	if err := store.Validate(store.Record{Drive: "a", Lane: "l", Kind: kinds.Go, Text: "x", To: []string{"@b"}}); err == nil {
		t.Fatal("Validate() accepted an empty lane before @")
	}
	if !store.CrossDrive([]string{"root", "peer:x"}) || store.CrossDrive([]string{"root"}) {
		t.Fatal("CrossDrive() misreads recipients")
	}
	if got, err := st.Query(ctx, store.Filter{Drive: "b", For: "root", To: "api"}); err != nil || len(got) != 1 || got[0].Text != "api go" {
		t.Fatalf("--reader root --to api = %+v, %v; want only the record addressed to api@b", got, err)
	}
}

func TestLaneCursorStartsBeforeCrossDriveRecords(t *testing.T) {
	st, clock := testutil.Store(t)
	ctx := context.Background()
	started := clock.Now()
	clock.Advance(time.Minute)
	testutil.Post(t, st, store.Record{Drive: "a", Lane: "root", Kind: kinds.Go, Text: "go api", To: []string{"api@b"}})
	testutil.Post(t, st, store.Record{Drive: "b", Lane: "api", Kind: kinds.State, Text: "first local post"})
	if err := st.BindLane(ctx, store.PeerKey{Session: "s-api"}, "b", "api", started); err != nil {
		t.Fatal(err)
	}
	seq, ok, err := st.Cursor(ctx, store.LaneCursor(store.PeerKey{Session: "s-api"}), "b")
	if err != nil || !ok || seq != 0 {
		t.Fatalf("lane cursor = %d %v %v; want 0 so #1 (api@b) is delivered", seq, ok, err)
	}
}

func TestCompactKeepsCrossDriveResolvers(t *testing.T) {
	st, clock := testutil.Store(t)
	ctx := context.Background()
	ask := testutil.Post(t, st, store.Record{Drive: "a", Lane: "root", Kind: kinds.Ask, Text: "take it?", To: []string{store.PeerAddress("sess-b")}})
	testutil.Post(t, st, store.Record{Drive: "b", Lane: "root", Kind: kinds.Answer, Text: "yes", Resolves: ask.Seq})
	testutil.Post(t, st, store.Record{Drive: "b", Lane: "root", Kind: kinds.State, Text: "old state"})
	clock.Advance(72 * time.Hour)
	res, err := st.Compact(ctx, "b", 48*time.Hour)
	if err != nil || res.Folded != 1 {
		t.Fatalf("Compact(b) = %+v, %v; want the state folded and the resolver kept", res, err)
	}
	open, err := st.OpenItems(ctx, "a")
	if err != nil || len(open) != 0 {
		t.Fatalf("OpenItems(a) after compacting b = %+v, %v; want the ask still resolved", open, err)
	}
}

func TestClaimsMatchBareAndQualifiedPRs(t *testing.T) {
	st, clock := testutil.Store(t)
	ctx := context.Background()
	if err := st.BindLane(ctx, store.PeerKey{Session: "lane-1"}, "d", "api", clock.Now()); err != nil {
		t.Fatal(err)
	}
	testutil.Post(t, st, store.Record{Lane: "api", Kind: kinds.Opened, Text: "qualified", Refs: store.Refs{PRs: []store.PR{{Repo: "Forge-AI/monorepo", Number: 43101}}}})
	testutil.Post(t, st, store.Record{Lane: "api", Kind: kinds.Opened, Text: "other number", Refs: store.Refs{PRs: []store.PR{{Repo: "Forge-AI/monorepo", Number: 143101}}}})
	clock.Advance(time.Minute)
	if _, err := st.Claim(ctx, store.Claim{Session: "lane-1", Rel: "watches", Kind: "pr", Key: "43101"}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)
	if _, err := st.Claim(ctx, store.Claim{Session: "lane-1", Rel: "reviews", Kind: "pr", Key: "yasyf/cc-inbox#43101"}); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		key  string
		want []string
	}{
		{"43101", []string{"reviews yasyf/cc-inbox#43101", "watches 43101", "opened Forge-AI/monorepo#43101"}},
		{"Forge-AI/monorepo#43101", []string{"watches 43101", "opened Forge-AI/monorepo#43101"}},
		{"143101", []string{"opened Forge-AI/monorepo#143101"}},
	} {
		got, err := st.Claims(ctx, store.ClaimFilter{Kind: "pr", Key: tt.key})
		if err != nil {
			t.Fatal(err)
		}
		claims := make([]string, len(got))
		for i, c := range got {
			claims[i] = c.Rel + " " + c.Key
		}
		if !slices.Equal(claims, tt.want) {
			t.Errorf("Claims(pr %s) = %q, want %q", tt.key, claims, tt.want)
		}
	}
}

func TestASessionHearsWhatHappensToThePullRequestsAndBuildsItClaims(t *testing.T) {
	st, clock := testutil.Store(t)
	ctx := t.Context()
	ejection := func(kind kinds.Kind, pr store.PR) int64 {
		return testutil.Post(t, st, store.Record{Drive: "trunk", Lane: "trunk", Kind: kind, Text: pr.String() + " in Trunk's merge queue", Refs: store.Refs{PRs: []store.PR{pr}}}).Seq
	}
	ours := ejection(kinds.Ejected, store.PR{Repo: "o/r", Number: 7})
	theirs := ejection(kinds.Ejected, store.PR{Repo: "x/y", Number: 7})
	queued := ejection(kinds.Queue, store.PR{Repo: "o/r", Number: 7})
	later := ejection(kinds.Ejected, store.PR{Repo: "o/r", Number: 8})
	landed := testutil.Post(t, st, store.Record{Drive: "trunk", Lane: "trunk", Kind: kinds.Queue, Text: "o/r#7 merged in Trunk's merge queue", Refs: store.Refs{PRs: []store.PR{{Repo: "o/r", Number: 7}}}, Fields: store.Fields{Outcome: "merged"}}).Seq
	var relayed int64
	relay := func(row store.Row) int64 {
		relayed++
		row.Origin, row.OriginSeq, row.At, row.Source = "feedfacefeedface", relayed, clock.Now(), "post"
		if _, err := st.Apply(ctx, []store.Row{row}, nil); err != nil {
			t.Fatal(err)
		}
		seq, err := st.MaxSeq(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return seq
	}
	github := func(topic, outcome, commit string, prs ...store.PR) int64 {
		return relay(store.Row{Drive: "github", Lane: "github", Kind: kinds.Github, Topic: topic, Text: outcome, Refs: store.Refs{PRs: prs}, Fields: store.Fields{Outcome: outcome, Commit: commit}})
	}
	merged := github("pull_request", "merged", "abc123", store.PR{Repo: "o/r", Number: 7})
	github("check", "in_progress", "abc123", store.PR{Repo: "o/r", Number: 7})
	github("check", "completed", "abc123", store.PR{Repo: "o/r", Number: 7})
	github("check", "skipped", "abc123", store.PR{Repo: "o/r", Number: 7})
	github("check", "skipped", "abc123")
	github("pull_request", "labeled", "abc123", store.PR{Repo: "o/r", Number: 7})
	passed := github("check", "success", "abc123", store.PR{Repo: "o/r", Number: 7})
	approved := github("review", "approved", "def456", store.PR{Repo: "x/y", Number: 7})
	status := github("check", "failure", "abc123")
	github("check", "pending", "abc123")
	github("check", "success", "fff999")
	release := func(outcome string, builds ...string) int64 {
		return relay(store.Row{Drive: "release", Lane: "platy", Kind: kinds.Release, Text: "release " + outcome, Refs: store.Refs{Builds: builds}, Fields: store.Fields{Outcome: outcome}})
	}
	held := release("held", "https://buildkite.com/forge/release/builds/19053", "https://buildkite.com/forge/release-launcher/builds/88")
	release("converged", "https://buildkite.com/forge/release/builds/190530")
	converged := release("converged", "https://buildkite.com/forge/release/builds/19053")
	for _, c := range []store.Claim{
		{Session: "repo", Rel: "opened", Kind: "pr", Key: "o/r#7"},
		{Session: "bare", Rel: "landing", Kind: "pr", Key: "7"},
		{Session: "other", Rel: "opened", Kind: "build", Key: "7"},
		{Session: "number", Rel: "started", Kind: "build", Key: "19053"},
		{Session: "url", Rel: "started", Kind: "build", Key: "https://buildkite.com/forge/release/builds/19053"},
	} {
		if _, err := st.Claim(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	model, err := st.BuildReadModel(ctx, noPace)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = model.Close() })
	head, err := st.MaxSeq(ctx)
	if err != nil {
		t.Fatal(err)
	}
	filter := func(session string, follow ...store.Follow) store.Filter {
		return store.Subscription{Session: session, Drive: "d", Reader: "worker", Follow: follow}.Filter()
	}
	heard := func(t *testing.T, f store.Filter, want ...int64) {
		t.Helper()
		got, err := st.Query(ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		seqs := make([]int64, len(got))
		for i, r := range got {
			seqs[i] = r.Seq
		}
		if !slices.Equal(seqs, want) {
			t.Fatalf("store = %v, want %v", seqs, want)
		}
		answer, answered, err := model.Answer(ctx, st, f)
		if err != nil || !answered {
			t.Fatalf("model answered = %v, %v", answered, err)
		}
		sameRecords(t, answer, got)
		var first int64
		if len(want) > 0 {
			first = want[0]
		}
		for _, served := range []*store.ReadModel{nil, model} {
			st.ServeReadModel(served)
			matches, err := st.FirstMatches(ctx, []store.Filter{f}, head)
			st.ServeReadModel(nil)
			if err != nil {
				t.Fatal(err)
			}
			if matches[0].Seq != first {
				t.Fatalf("first match with model %v = %d, want %d", served != nil, matches[0].Seq, first)
			}
		}
	}
	t.Run("a claim in the repo", func(t *testing.T) { heard(t, filter("repo"), ours, landed, merged, passed, status) })
	t.Run("a bare number claims it in every repo", func(t *testing.T) { heard(t, filter("bare"), ours, theirs, landed, merged, passed, approved, status) })
	t.Run("a claim on another kind", func(t *testing.T) { heard(t, filter("other")) })
	t.Run("no claim", func(t *testing.T) { heard(t, filter("none")) })
	t.Run("a release build claimed by number", func(t *testing.T) { heard(t, filter("number"), held, converged) })
	t.Run("a release build claimed by URL", func(t *testing.T) { heard(t, filter("url"), held, converged) })
	t.Run("a peer-only subscription routes claimed pull requests and builds", func(t *testing.T) {
		heard(t, store.PeerMail("repo", store.Window{PID: 1, Started: 1}).Filter(), ours, landed, merged, passed, status)
		heard(t, store.PeerMail("number", store.Window{PID: 1, Started: 1}).Filter(), held, converged)
		heard(t, store.PeerMail("none", store.Window{PID: 1, Started: 1}).Filter())
	})
	t.Run("a followed queue", func(t *testing.T) {
		heard(t, filter("none", store.Follow{Drive: "trunk", Kinds: []kinds.Kind{kinds.Queue}}), queued, landed)
	})
	t.Run("a claim made after the filter", func(t *testing.T) {
		f := filter("late")
		heard(t, f)
		claim := store.Claim{Session: "late", Rel: "landing", Kind: "pr", Key: "o/r#8"}
		if _, err := st.Claim(ctx, claim); err != nil {
			t.Fatal(err)
		}
		heard(t, f, later)
		if _, err := st.Unclaim(ctx, claim); err != nil {
			t.Fatal(err)
		}
		heard(t, f)
	})
}

func TestAReleaseStackClaimAndQuietAppliedBroadcast(t *testing.T) {
	st, _ := testutil.Store(t)
	ctx := t.Context()
	post := func(r store.Record) int64 {
		return testutil.Post(t, st, r).Seq
	}
	stack := "sandsql/plat-usw2-staging"
	otherStack := "api/plat-usw2-prod"
	appliedStack := post(store.Record{
		Drive: "release", Lane: "platy", Kind: kinds.Release, Text: stack + " applied",
		Refs:   store.Refs{Stacks: []string{stack}, Builds: []string{"https://buildkite.com/forge/release/builds/20001"}},
		Fields: store.Fields{Outcome: "applied"},
	})
	appliedOther := post(store.Record{
		Drive: "release", Lane: "platy", Kind: kinds.Release, Text: otherStack + " applied",
		Refs:   store.Refs{Stacks: []string{otherStack}},
		Fields: store.Fields{Outcome: "applied"},
	})
	appliedToLane := post(store.Record{
		Drive: "release", Lane: "platy", Kind: kinds.Release, To: []string{"watcher"}, Text: "direct applied",
		Refs:   store.Refs{Stacks: []string{otherStack}},
		Fields: store.Fields{Outcome: "applied"},
	})
	appliedToCrossDrive := post(store.Record{
		Drive: "release", Lane: "platy", Kind: kinds.Release, To: []string{"follower@d"}, Text: "cross-drive applied",
		Refs:   store.Refs{Stacks: []string{otherStack}},
		Fields: store.Fields{Outcome: "applied"},
	})
	appliedToPeer := post(store.Record{
		Drive: "release", Lane: "platy", Kind: kinds.Release, To: []string{store.PeerAddress("peer-sess")}, Text: "peer applied",
		Refs:   store.Refs{Stacks: []string{otherStack}},
		Fields: store.Fields{Outcome: "applied"},
	})
	convergedStack := post(store.Record{
		Drive: "release", Lane: "platy", Kind: kinds.Release, Text: "converged",
		Refs:   store.Refs{Stacks: []string{stack}},
		Fields: store.Fields{Outcome: "converged"},
	})
	heldPlain := post(store.Record{
		Drive: "release", Lane: "platy", Kind: kinds.Release, Text: "held",
		Fields: store.Fields{Outcome: "held"},
	})
	noOutcome := post(store.Record{
		Drive: "release", Lane: "platy", Kind: kinds.Release, Text: "release note",
	})
	post(store.Record{
		Drive: "other", Lane: "platy", Kind: kinds.Release, Text: "wrong drive",
		Refs:   store.Refs{Stacks: []string{stack}},
		Fields: store.Fields{Outcome: "applied"},
	})
	post(store.Record{
		Drive: "release", Lane: "platy", Kind: kinds.State, Text: "wrong kind",
		Refs: store.Refs{Stacks: []string{stack}},
	})

	for _, c := range []store.Claim{
		{Session: "stack-waiter", Rel: "watches", Kind: "stack", Key: stack},
		{Session: "build-waiter", Rel: "started", Kind: "build", Key: "20001"},
	} {
		if _, err := st.Claim(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	model, err := st.BuildReadModel(ctx, noPace)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = model.Close() })
	head, err := st.MaxSeq(ctx)
	if err != nil {
		t.Fatal(err)
	}

	heard := func(t *testing.T, f store.Filter, want ...int64) {
		t.Helper()
		got, err := st.Query(ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		seqs := make([]int64, len(got))
		for i, r := range got {
			seqs[i] = r.Seq
		}
		if !slices.Equal(seqs, want) {
			t.Fatalf("store = %v, want %v", seqs, want)
		}
		answer, answered, err := model.Answer(ctx, st, f)
		if err != nil || !answered {
			t.Fatalf("model answered = %v, %v", answered, err)
		}
		sameRecords(t, answer, got)
		var first int64
		if len(want) > 0 {
			first = want[0]
		}
		for _, served := range []*store.ReadModel{nil, model} {
			st.ServeReadModel(served)
			matches, err := st.FirstMatches(ctx, []store.Filter{f}, head)
			st.ServeReadModel(nil)
			if err != nil {
				t.Fatal(err)
			}
			if matches[0].Seq != first {
				t.Fatalf("first match with model %v = %d, want %d", served != nil, matches[0].Seq, first)
			}
		}
	}

	t.Run("a claimed stack hears applied and converged on drive release", func(t *testing.T) {
		heard(t, store.Subscription{Session: "stack-waiter", Drive: "d", Reader: "worker"}.Filter(), appliedStack, convergedStack)
	})
	t.Run("a claimed build hears applied on drive release", func(t *testing.T) {
		heard(t, store.Subscription{Session: "build-waiter", Drive: "d", Reader: "worker"}.Filter(), appliedStack)
	})
	t.Run("a kind release broadcast skips unaddressed applied but keeps addressed and other outcomes", func(t *testing.T) {
		heard(t, store.Subscription{Session: "bystander", Drive: "release", Reader: "watcher", Kinds: []kinds.Kind{kinds.Release}}.Filter(),
			appliedToLane, convergedStack, heldPlain, noOutcome)
	})
	t.Run("a root release broadcast skips unaddressed applied", func(t *testing.T) {
		heard(t, store.Subscription{Session: "bystander-root", Drive: "release", Reader: "root", Kinds: []kinds.Kind{kinds.Release}}.Filter(),
			convergedStack, heldPlain, noOutcome)
	})
	t.Run("a followed release drive skips unaddressed applied but keeps cross-drive addressed and other outcomes", func(t *testing.T) {
		heard(t, store.Subscription{Session: "follower", Drive: "d", Reader: "follower", Follow: []store.Follow{{Drive: "release", Kinds: []kinds.Kind{kinds.Release}}}}.Filter(),
			appliedToCrossDrive, convergedStack, heldPlain, noOutcome)
	})
	t.Run("peer addressing delivers applied", func(t *testing.T) {
		heard(t, store.Subscription{Session: "peer-sess", Drive: "d", Reader: "worker"}.Filter(), appliedToPeer)
	})
	t.Run("a peer-only subscription hears claimed stacks, builds and peer mail", func(t *testing.T) {
		heard(t, store.PeerMail("stack-waiter", store.Window{PID: 1, Started: 1}).Filter(), appliedStack, convergedStack)
		heard(t, store.PeerMail("build-waiter", store.Window{PID: 1, Started: 1}).Filter(), appliedStack)
		heard(t, store.PeerMail("peer-sess", store.Window{PID: 1, Started: 1}).Filter(), appliedToPeer)
	})
	t.Run("plain tail filter still returns applied releases", func(t *testing.T) {
		heard(t, store.Filter{Drive: "release", Kinds: []kinds.Kind{kinds.Release}},
			appliedStack, appliedOther, appliedToLane, appliedToCrossDrive, appliedToPeer, convergedStack, heldPlain, noOutcome)
	})
	t.Run("a stack claim made after the filter routes until unclaimed", func(t *testing.T) {
		f := store.Subscription{Session: "late-stack", Drive: "d", Reader: "worker"}.Filter()
		heard(t, f)
		claim := store.Claim{Session: "late-stack", Rel: "watches", Kind: "stack", Key: otherStack}
		if _, err := st.Claim(ctx, claim); err != nil {
			t.Fatal(err)
		}
		heard(t, f, appliedOther, appliedToLane, appliedToCrossDrive, appliedToPeer)
		if _, err := st.Unclaim(ctx, claim); err != nil {
			t.Fatal(err)
		}
		heard(t, f)
	})
}
