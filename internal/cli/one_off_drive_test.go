package cli_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
)

func TestARootsPostOrCloseOnANamedDriveBindsNothing(t *testing.T) {
	const test = "TestARootsPostOrCloseOnANamedDriveBindsNothing"
	if step := os.Getenv("CCI_TEST_ONE_OFF"); step != "" {
		if step == "close" {
			out, isErr := callTool(t, "close", map[string]any{"drive": "x", "lane": "root", "seqs": []any{1}, "how": "answer", "text": "yes"})
			fmt.Printf("out=%s isErr=%v\n", out, isErr)
			return
		}
		drive, lane, _ := strings.Cut(step, "/")
		_, err := run(t, "post", "--drive", drive, "--lane", lane, "--kind", "note", "--text", "one-off on "+drive)
		fmt.Printf("err=%v\n", err)
		return
	}
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	ctx := context.Background()
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Post(ctx, store.Record{Drive: "x", Lane: "lane-a", Kind: kinds.Ask, Text: "ready?"}, 0); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Post(ctx, store.Record{Drive: "y", Lane: "root", Kind: kinds.Spawn, Text: "SPAWNED docs-lane", Refs: store.Refs{Lanes: []string{"docs-lane"}}, Fields: store.Fields{Attrs: map[string]string{"brief": "/briefs/docs.md", "model": "opus"}}}, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimLane(ctx, store.PeerKey{Session: "019a3c3e-subscribed"}, "x", "lane-s", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	const root = "019a3c3e-root"
	if out := inWindow(t, test, home, root, "CCI_TEST_ONE_OFF=close"); !strings.Contains(out, "isErr=false") {
		t.Fatalf("the root's close on x = %s; want it stored", out)
	}
	for _, step := range []string{"x/root", "y/root"} {
		if out := inWindow(t, test, home, root, "CCI_TEST_ONE_OFF="+step); !strings.Contains(out, "err=<nil>") {
			t.Fatalf("the root's post %s = %s; want it stored", step, out)
		}
	}
	if out := inWindow(t, test, home, root, "CCI_TEST_ONE_OFF=y/docs-lane", "CCI_AGENT_ID=agent-docs"); !strings.Contains(out, "err=<nil>") {
		t.Fatalf("the root's subagent posting on y = %s; want it stored", out)
	}
	if out := inWindow(t, test, home, "019a3c3e-subscribed", "CCI_TEST_ONE_OFF=y/lane-s"); !strings.Contains(out, "--drive y is not x") {
		t.Fatalf("a lane subscribed on x posting on y = %s; want it refused", out)
	}
	st, err = store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	if b, bound, err := st.Binding(ctx, store.PeerKey{Session: root}); err != nil || bound {
		t.Fatalf("root binding after one-off posts = %+v, %v, %v; want none", b, bound, err)
	}
	if b, bound, err := st.Binding(ctx, store.PeerKey{Session: root, Agent: "agent-docs"}); err != nil || !bound || b.Drive != "y" || b.Lane != "docs-lane" {
		t.Fatalf("subagent binding = %+v, %v, %v; want docs-lane on y", b, bound, err)
	}
}
