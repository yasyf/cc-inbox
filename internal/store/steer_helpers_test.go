package store_test

import (
	"context"
	"testing"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func TestRecordsAfterAndInBackfill(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, clk := testutil.Store(t)

	r1, _, err := st.Post(ctx, store.Record{Drive: "a", Lane: "root", Kind: kinds.Note, Text: "first"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Backfill(ctx, []store.Row{{
		Origin:    "remote",
		OriginSeq: 1,
		Drive:     "b",
		Lane:      "root",
		Kind:      kinds.Note,
		Text:      "backfilled",
		At:        clk.Now(),
	}}, nil); err != nil {
		t.Fatal(err)
	}
	r3, _, err := st.Post(ctx, store.Record{Drive: "b", Lane: "root", Kind: kinds.Note, Text: "third"}, 0)
	if err != nil {
		t.Fatal(err)
	}

	page1, err := st.RecordsAfter(ctx, 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(page1) != 2 || page1[0].Seq != r1.Seq || page1[0].Num == "" || page1[1].Text != "backfilled" {
		t.Fatalf("page1 = %+v", page1)
	}
	page2, err := st.RecordsAfter(ctx, page1[1].Seq, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(page2) != 1 || page2[0].Seq != r3.Seq || page2[0].Num == "" {
		t.Fatalf("page2 = %+v", page2)
	}

	in1, err := st.InBackfill(ctx, r1.Seq)
	if err != nil || in1 {
		t.Fatalf("InBackfill(r1) = %v, %v; want false", in1, err)
	}
	in2, err := st.InBackfill(ctx, page1[1].Seq)
	if err != nil || !in2 {
		t.Fatalf("InBackfill(backfilled) = %v, %v; want true", in2, err)
	}
	in3, err := st.InBackfill(ctx, r3.Seq)
	if err != nil || in3 {
		t.Fatalf("InBackfill(r3) = %v, %v; want false", in3, err)
	}
}
