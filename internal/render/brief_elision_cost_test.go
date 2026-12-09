package render_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/render"
	"github.com/yasyf/cc-inbox/internal/store"
)

var briefElisionCost string

func BenchmarkBriefUnusedElisionAllocations(b *testing.B) {
	at := time.Date(2026, 11, 1, 6, 22, 0, 0, time.UTC)
	r := store.Record{Seq: 10000, Num: "#10000", At: at, Kind: kinds.Report, Lane: "desk", Text: "selected-10000"}
	if got, want := render.Brief(r, at, 0), render.Line(r, at); got != want {
		b.Fatalf("no-reference Brief output=%q want=%q", got, want)
	}
	var line, brief float64
	for range b.N {
		line = testing.AllocsPerRun(100, func() { briefElisionCost = render.Line(r, at) })
		brief = testing.AllocsPerRun(100, func() { briefElisionCost = render.Brief(r, at, 0) })
		if brief > line {
			b.Fatalf("BRIEF_UNUSED_ELISION_ALLOCATION_EXCEEDED brief=%g line=%g", brief, line)
		}
	}
	b.ReportMetric(line, "line-allocs/op")
	b.ReportMetric(brief, "brief-allocs/op")
	b.Logf("BRIEF_UNUSED_ELISION_ALLOCATIONS brief=%g line=%g CPU_gain=UNKNOWN", brief, line)
}

func BenchmarkBriefElision(b *testing.B) {
	at := time.Date(2026, 11, 1, 6, 22, 0, 0, time.UTC)
	for _, references := range []bool{false, true} {
		for _, population := range []int{32, 10000} {
			b.Run(fmt.Sprintf("references=%t/N%d", references, population), func(b *testing.B) {
				records := make([]store.Record, population)
				for i := range records {
					records[i] = store.Record{Seq: int64(i + 2), Num: fmt.Sprintf("#%d", i+2), At: at, Kind: kinds.Report, Lane: "desk-runner", Text: fmt.Sprintf("selected-%d", i+1)}
					if references {
						records[i].Topic = "rollout"
						records[i].Refs.PRs = []store.PR{{Number: 42}}
					}
				}
				b.ReportAllocs()
				for b.Loop() {
					for _, r := range records {
						briefElisionCost = render.Brief(r, at, 700)
					}
				}
			})
		}
	}
}
