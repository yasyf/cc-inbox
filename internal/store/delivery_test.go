package store_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

type timed struct {
	after time.Duration
	rec   store.Record
}

func stall(lane, topic, text string) store.Record {
	return store.Record{Lane: lane, Kind: kinds.Urgent, Topic: topic, To: []string{"root"}, Text: text}
}

func delivered(t *testing.T, f store.Filter, corpus []timed) []string {
	t.Helper()
	st, clock := testutil.Store(t)
	start := clock.Now()
	for _, c := range corpus {
		clock.Advance(start.Add(c.after).Sub(clock.Now()))
		testutil.Post(t, st, c.rec)
	}
	got, err := st.Query(context.Background(), f)
	if err != nil {
		t.Fatal(err)
	}
	texts := make([]string, 0, len(got))
	for _, r := range got {
		texts = append(texts, r.Text)
	}
	return texts
}

func TestDeliveryMutesKindsAndHoldsUrgentRepeats(t *testing.T) {
	corpus := []timed{
		{0, stall("stall-watch", "go:1", "go 1 stalled 10 min")},
		{0, store.Record{Lane: "desk-runner", Kind: kinds.State, To: []string{"root"}, Text: "QUEUED go 1"}},
		{0, store.Record{Lane: "desk-runner", Kind: kinds.Ask, To: []string{"root"}, Text: "merge go 1?"}},
		{10 * time.Minute, stall("stall-watch", "go:1", "go 1 stalled 20 min")},
		{10 * time.Minute, stall("desk-runner", "go:1", "go 1 unqueued")},
		{10 * time.Minute, stall("stall-watch", "go:2", "go 2 stalled 10 min")},
		{10 * time.Minute, stall("stall-watch", "", "untopiced stall")},
		{20 * time.Minute, stall("stall-watch", "", "untopiced stall again")},
		{41 * time.Minute, stall("stall-watch", "go:1", "go 1 stalled 51 min")},
	}
	for _, tc := range []struct {
		name   string
		filter store.Filter
		want   []string
	}{
		{
			name:   "delivery",
			filter: store.Filter{Drive: "d", For: "root", Mute: []kinds.Kind{kinds.State}, RepeatWindow: store.UrgentRepeat},
			want:   []string{"go 1 stalled 10 min", "merge go 1?", "go 1 unqueued", "go 2 stalled 10 min", "untopiced stall", "untopiced stall again", "go 1 stalled 51 min"},
		},
		{
			name:   "tail",
			filter: store.Filter{Drive: "d", For: "root"},
			want:   []string{"go 1 stalled 10 min", "QUEUED go 1", "merge go 1?", "go 1 stalled 20 min", "go 1 unqueued", "go 2 stalled 10 min", "untopiced stall", "untopiced stall again", "go 1 stalled 51 min"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := delivered(t, tc.filter, corpus); !slices.Equal(got, tc.want) {
				t.Fatalf("delivered %q, want %q", got, tc.want)
			}
		})
	}
}

func TestEveryKindAddressedToTheReaderArrivesAndMuteDropsOnlyOthers(t *testing.T) {
	st, _ := testutil.Store(t)
	ctx := t.Context()
	for _, r := range []store.Record{
		{Lane: "desk-runner", Kind: kinds.State, To: []string{"root"}, Text: "state to root"},
		{Lane: "ship-lane", Kind: kinds.Report, To: []string{"main"}, Text: "report to main"},
		{Lane: "ship-lane", Kind: kinds.Ask, To: []string{"main"}, Text: "ask to main"},
		{Lane: "coordinator", Kind: kinds.Go, To: []string{"root@d"}, Text: "go to root@d"},
		{Lane: "ship-lane", Kind: kinds.Head, Text: "head broadcast"},
		{Lane: "ship-lane", Kind: kinds.State, Text: "state broadcast"},
		{Lane: "ship-lane", Kind: kinds.Report, Text: "report to nobody"},
		{Lane: "ship-lane", Kind: kinds.Report, To: []string{"all"}, Text: "report to all"},
		{Lane: "peer-lane", Kind: kinds.Report, To: []string{"peer:s1"}, Text: "report to peer"},
	} {
		testutil.Post(t, st, r)
	}
	model, err := st.BuildReadModel(ctx, noPace)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = model.Close() })
	reports := []kinds.Kind{kinds.Report}
	for _, tc := range []struct {
		name   string
		filter store.Filter
		want   []string
	}{
		{
			name:   "subscription",
			filter: store.Subscription{Drive: "d", Session: "s1", Reader: "root", Kinds: []kinds.Kind{kinds.State, kinds.Report}, Mute: reports}.Filter(),
			want:   []string{"state to root", "report to main", "ask to main", "go to root@d", "state broadcast", "report to peer"},
		},
		{
			name:   "hook",
			filter: store.Filter{Drive: "d", Peer: "s1", To: "root", MuteBroadcasts: reports},
			want:   []string{"state to root", "report to main", "ask to main", "go to root@d", "report to peer"},
		},
		{
			name:   "tail",
			filter: store.Filter{Drive: "d", Peer: "s1", For: "root", Kinds: []kinds.Kind{kinds.State, kinds.Report}},
			want:   []string{"state to root", "report to main", "ask to main", "go to root@d", "state broadcast", "report to nobody", "report to all", "report to peer"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored, err := st.Query(ctx, tc.filter)
			if err != nil {
				t.Fatal(err)
			}
			modeled, answered, err := model.Answer(ctx, st, tc.filter)
			if err != nil || !answered {
				t.Fatalf("model answered %t, %v", answered, err)
			}
			for path, got := range map[string][]store.Record{"store": stored, "model": modeled} {
				texts := make([]string, 0, len(got))
				for _, r := range got {
					texts = append(texts, r.Text)
				}
				if !slices.Equal(texts, tc.want) {
					t.Errorf("the %s delivered %q, want %q", path, texts, tc.want)
				}
			}
		})
	}
}

func TestALaneHearsRecordsAddressedToAllButNotItsOwn(t *testing.T) {
	corpus := []timed{
		{0, store.Record{Lane: "root", Kind: kinds.Correction, To: []string{"all"}, Text: "withdraw go 1"}},
		{0, store.Record{Lane: "api", Kind: kinds.Decide, To: []string{"all"}, Text: "api ruling"}},
		{0, store.Record{Lane: "root", Kind: kinds.Go, To: []string{"api"}, Text: "api go"}},
		{0, store.Record{Lane: "root", Kind: kinds.Go, To: []string{"web"}, Text: "web go"}},
	}
	want := []string{"withdraw go 1", "api go"}
	if got := delivered(t, store.Filter{Drive: "d", To: "api"}, corpus); !slices.Equal(got, want) {
		t.Fatalf("delivered %q, want %q", got, want)
	}
	if got := delivered(t, store.LaneMail(store.PeerKey{Session: "s1"}, store.Binding{Drive: "d", Lane: "api"}), corpus); !slices.Equal(got, want) {
		t.Fatalf("lane mail delivered %q, want %q", got, want)
	}
}

func TestAReplyReachesOnlyTheLanesItsRecipientsName(t *testing.T) {
	st, _ := testutil.Store(t)
	ctx := t.Context()
	handed := testutil.Post(t, st, store.Record{Lane: "communicator", Kind: kinds.Owner, To: []string{"root"}, Text: "his words, handed to root"})
	onward := testutil.Post(t, st, store.Record{Lane: "root", Kind: kinds.Owner, To: []string{"worker"}, Re: handed.Seq, Text: "his words, sent on to worker"})
	model, err := st.BuildReadModel(ctx, noPace)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = model.Close() })
	for reader, want := range map[string][]int64{"communicator": nil, "root": {handed.Seq}, "worker": {onward.Seq}} {
		for _, f := range []store.Filter{{Drive: "d", For: reader}, {Drive: "d", Addressed: reader}} {
			stored, err := st.Query(ctx, f)
			if err != nil {
				t.Fatal(err)
			}
			modeled, answered, err := model.Answer(ctx, st, f)
			if err != nil || !answered {
				t.Fatalf("model answered %t, %v", answered, err)
			}
			for path, got := range map[string][]store.Record{"store": stored, "model": modeled} {
				seqs := make([]int64, 0, len(got))
				for _, r := range got {
					seqs = append(seqs, r.Seq)
				}
				if !slices.Equal(seqs, want) {
					t.Errorf("the %s's read %+v = %v, want %v", path, f, seqs, want)
				}
			}
		}
	}
}

func TestAFollowedDriveDeliversOnlyItsBroadcastsOfTheFollowedKinds(t *testing.T) {
	corpus := []timed{
		{0, store.Record{Drive: "oncall", Lane: "ai-oncall", Kind: kinds.Incident, Text: "page opened"}},
		{0, store.Record{Drive: "oncall", Lane: "ai-oncall", Kind: kinds.Incident, To: []string{"all"}, Text: "page resolved"}},
		{0, store.Record{Drive: "oncall", Lane: "ai-oncall", Kind: kinds.Note, Text: "oncall note"}},
		{0, store.Record{Drive: "oncall", Lane: "ai-oncall", Kind: kinds.Incident, To: []string{"responder"}, Text: "page to its responder"}},
		{0, store.Record{Drive: "other", Lane: "ai-oncall", Kind: kinds.Incident, Text: "unfollowed drive"}},
		{0, store.Record{Lane: "fix-lane", Kind: kinds.Incident, To: []string{"root"}, Text: "incident to root"}},
	}
	follow := []store.Follow{{Drive: "oncall", Kinds: []kinds.Kind{kinds.Incident}}}
	for _, tc := range []struct {
		name   string
		filter store.Filter
		want   []string
	}{
		{
			name:   "subscription",
			filter: store.Subscription{Drive: "d", Session: "s1", Reader: "root", Follow: follow}.Filter(),
			want:   []string{"page opened", "page resolved", "incident to root"},
		},
		{
			name:   "unfollowed",
			filter: store.Subscription{Drive: "d", Session: "s1", Reader: "root"}.Filter(),
			want:   []string{"incident to root"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := delivered(t, tc.filter, corpus); !slices.Equal(got, tc.want) {
				t.Fatalf("delivered %q, want %q", got, tc.want)
			}
		})
	}
}
