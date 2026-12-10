package cli_test

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/cli"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
)

func inClaudeWindow(t *testing.T, test, home, id string, env ...string) {
	t.Helper()
	cmd := exec.Command("bash", "-c", `"$@" & wait $!`, "--", os.Args[0], "-test.run=^"+test+"$")
	cmd.Args[0] = "claude"
	cmd.Env = append(os.Environ(), "CCI_HOME="+home, "CLAUDE_CONFIG_DIR="+t.TempDir(), "CLAUDE_CODE_SESSION_ID="+id, "CCI_AGENT_ID=", "CLAUDE_LONG_RUNNING_LANE=")
	for _, name := range peers.IdentityEnv {
		cmd.Env = append(cmd.Env, name+"=")
	}
	cmd.Env = append(cmd.Env, env...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%s: %v\n%s", id, err, out)
	}
}

func runSplit(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	var out, errOut bytes.Buffer
	root := cli.NewRootCmd()
	root.SetOut(&out)
	root.SetErr(&errOut)
	root.SetArgs(args)
	err := root.ExecuteContext(t.Context())
	return out.String(), errOut.String(), err
}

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
	ctx := t.Context()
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
	if b, bound, err := st.Binding(ctx, store.PeerKey{Session: root, Agent: "agent-docs"}); err != nil || bound {
		t.Fatalf("subagent binding after --drive post = %+v, %v, %v; want none", b, bound, err)
	}
}

func TestNamedDrivePostOrCloseBindsNothingAcrossPaths(t *testing.T) {
	const (
		test    = "TestNamedDrivePostOrCloseBindsNothingAcrossPaths"
		session = "019a3c3e-unbound"
	)
	if os.Getenv("CCI_TEST_NAMED_DRIVE_PATHS") == "1" {
		home := os.Getenv("CCI_HOME")
		ctx := t.Context()
		assertUnbound := func(step string) {
			t.Helper()
			st, err := store.Open(ctx, home)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = st.Close() }()
			if b, bound, err := st.Binding(ctx, store.PeerKey{Session: session}); err != nil || bound {
				t.Fatalf("%s bound session: %+v, %v, %v; want none", step, b, bound, err)
			}
			if held, err := st.LanePeers(ctx, []string{"worker"}); err != nil || len(held) != 0 {
				t.Fatalf("%s bound worker peers: %+v, %v; want none", step, held, err)
			}
		}

		if _, _, err := runSplit(t, "post", "--drive", "a", "--lane", "worker", "--kind", "note", "--text", "cli post"); err != nil {
			t.Fatalf("cli post: %v", err)
		}
		assertUnbound("cli post")

		if _, _, err := runSplit(t, "post", "--drive", "a", "--lane", "worker", "--kind", "answer", "--resolves", "1", "--to", "lane-a", "--text", "cli close"); err != nil {
			t.Fatalf("cli close: %v", err)
		}
		assertUnbound("cli close")

		batchPath := filepath.Join(t.TempDir(), "batch.json")
		if err := os.WriteFile(batchPath, []byte(`[{"kind":"note","text":"batch one"},{"kind":"note","text":"batch two"}]`), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, _, err := runSplit(t, "post", "--drive", "a", "--lane", "worker", "--batch", batchPath); err != nil {
			t.Fatalf("cli batch: %v", err)
		}
		assertUnbound("cli batch")

		if text, isErr := callTool(t, "post", map[string]any{"drive": "a", "lane": "worker", "kind": "note", "text": "mcp single"}); isErr {
			t.Fatalf("mcp post = %q", text)
		}
		assertUnbound("mcp post")

		if text, isErr := callTool(t, "post", map[string]any{
			"drive": "a", "lane": "worker", "kind": "note",
			"records": []map[string]any{{"text": "mcp batch one"}, {"text": "mcp batch two"}},
		}); isErr {
			t.Fatalf("mcp batch = %q", text)
		}
		assertUnbound("mcp batch")

		if text, isErr := callTool(t, "close", map[string]any{"drive": "a", "lane": "worker", "seqs": []any{2}, "how": "answer", "text": "mcp close"}); isErr {
			t.Fatalf("mcp close = %q", text)
		}
		assertUnbound("mcp close")

		if _, _, err := runSplit(t, "post", "--drive", "b", "--lane", "worker", "--kind", "note", "--text", "now on b"); err != nil {
			t.Fatalf("drive b post: %v", err)
		}
		assertUnbound("drive b post")
		return
	}

	home := t.TempDir()
	ctx := t.Context()
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	for _, ask := range []string{"ready for cli?", "ready for mcp?"} {
		if _, _, err := st.Post(ctx, store.Record{Drive: "a", Lane: "lane-a", Kind: kinds.Ask, Text: ask}, 0); err != nil {
			t.Fatal(err)
		}
	}
	for _, drive := range []string{"a", "b"} {
		if _, _, err := st.Post(ctx, store.Record{Drive: drive, Lane: "root", Kind: kinds.Spawn, Text: "SPAWNED worker", Refs: store.Refs{Lanes: []string{"worker"}}, Fields: store.Fields{Attrs: map[string]string{"brief": "/briefs/worker.md", "model": "opus"}}}, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	inClaudeWindow(t, test, home, session, "CCI_TEST_NAMED_DRIVE_PATHS=1")

	st, err = store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	if b, bound, err := st.Binding(ctx, store.PeerKey{Session: session}); err != nil || bound {
		t.Fatalf("session binding = %+v, %v, %v; want none", b, bound, err)
	}
	if held, err := st.LanePeers(ctx, []string{"worker"}); err != nil || len(held) != 0 {
		t.Fatalf("worker lane peers = %+v, %v; want none", held, err)
	}
	recs, err := st.Query(ctx, store.Filter{Drive: "b", Lanes: []string{"worker"}})
	if err != nil || len(recs) != 1 || recs[0].Text != "now on b" {
		t.Fatalf("drive b worker records = %+v, %v; want one record 'now on b'", recs, err)
	}
}

func TestBoundThreadStillRefusesForeignDrive(t *testing.T) {
	const test = "TestBoundThreadStillRefusesForeignDrive"
	if mode := os.Getenv("CCI_TEST_BOUND_FOREIGN"); mode != "" {
		session := os.Getenv("CLAUDE_CODE_SESSION_ID")
		switch mode {
		case "subscribe":
			if _, _, err := runSplit(t, "subscribe", "--drive", "a", "--reader", "api"); err != nil {
				t.Fatalf("subscribe: %v", err)
			}
		case "register":
			fakeTmux(t)
			if _, _, err := runSplit(t, "session", "register", "api-reg", "--drive", "a", "--reader", "api", "--command", "claude"); err != nil {
				t.Fatalf("session register: %v", err)
			}
		default:
			t.Fatalf("unknown mode %q", mode)
		}

		ctx := t.Context()
		st, err := store.Open(ctx, os.Getenv("CCI_HOME"))
		if err != nil {
			t.Fatal(err)
		}
		if b, bound, err := st.Binding(ctx, store.PeerKey{Session: session}); err != nil || !bound || b.Drive != "a" || b.Lane != "api" {
			_ = st.Close()
			t.Fatalf("%s binding = %+v, %v, %v; want api on a", mode, b, bound, err)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}

		_, _, err = runSplit(t, "post", "--drive", "b", "--lane", "api", "--kind", "note", "--text", "foreign")
		if err == nil || !strings.Contains(err.Error(), "--drive b is not a") || cli.ExitCode(err) != 1 {
			t.Fatalf("%s cli foreign post = %v (exit %d); want refusal with exit 1", mode, err, cli.ExitCode(err))
		}
		if text, isErr := callTool(t, "post", map[string]any{"drive": "b", "lane": "api", "kind": "note", "text": "foreign mcp"}); !isErr || !strings.Contains(text, "--drive b is not a") {
			t.Fatalf("%s mcp foreign post = %q, %v; want refusal", mode, text, isErr)
		}
		return
	}

	for _, mode := range []string{"subscribe", "register"} {
		t.Run(mode, func(t *testing.T) {
			home := t.TempDir()
			session := "019a3c3e-bound-" + mode
			inClaudeWindow(t, test, home, session, "CCI_TEST_BOUND_FOREIGN="+mode)

			ctx := t.Context()
			st, err := store.Open(ctx, home)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = st.Close() }()
			if b, bound, err := st.Binding(ctx, store.PeerKey{Session: session}); err != nil || !bound || b.Drive != "a" || b.Lane != "api" {
				t.Fatalf("binding after refusal = %+v, %v, %v; want api on a", b, bound, err)
			}
			recs, err := st.Query(ctx, store.Filter{Drive: "b"})
			if err != nil || len(recs) != 0 {
				t.Fatalf("drive b records = %+v, %v; want none", recs, err)
			}
		})
	}
}

func TestPostWithoutNamedDriveStillBinds(t *testing.T) {
	const (
		test    = "TestPostWithoutNamedDriveStillBinds"
		session = "019a3c3e-implicit"
	)
	if os.Getenv("CCI_TEST_IMPLICIT_BIND") == "1" {
		out, errOut, err := runSplit(t, "post", "--lane", "worker", "--kind", "note", "--text", "implicit bind")
		if err != nil || strings.TrimSpace(out) != "#1" || strings.Contains(errOut, "--drive binds nothing") {
			t.Fatalf("post without --drive = out %q errOut %q err %v; want #1 and no hint", out, errOut, err)
		}
		return
	}

	home := t.TempDir()
	inClaudeWindow(t, test, home, session, "CCI_TEST_IMPLICIT_BIND=1", "CLAUDE_LONG_RUNNING_DRIVE=a")

	ctx := t.Context()
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	if b, bound, err := st.Binding(ctx, store.PeerKey{Session: session}); err != nil || !bound || b.Drive != "a" || b.Lane != "worker" {
		t.Fatalf("binding after post without --drive = %+v, %v, %v; want worker on a", b, bound, err)
	}
}

func TestNamedDriveHintMatchesCaller(t *testing.T) {
	const test = "TestNamedDriveHintMatchesCaller"
	switch os.Getenv("CCI_TEST_HINT") {
	case "claude-main":
		const (
			wantCLI = "cci: --drive binds nothing; to hear replies to claude-api run cci subscribe --drive x --reader claude-api"
			wantMCP = "hint: --drive binds nothing; to hear replies to claude-api run cci subscribe --drive x --reader claude-api"
		)
		out, errOut, err := runSplit(t, "post", "--drive", "x", "--lane", "claude-api", "--kind", "note", "--text", "cli")
		if err != nil || strings.Contains(out, "--drive binds nothing") || !strings.Contains(errOut, wantCLI) {
			t.Fatalf("claude cli post = out %q errOut %q err %v; want hint %q on stderr only", out, errOut, err, wantCLI)
		}

		batchPath := filepath.Join(t.TempDir(), "batch.json")
		if err := os.WriteFile(batchPath, []byte(`[{"kind":"note","text":"b1"},{"kind":"note","text":"b2"}]`), 0o600); err != nil {
			t.Fatal(err)
		}
		out, errOut, err = runSplit(t, "post", "--drive", "x", "--lane", "claude-api", "--batch", batchPath)
		if err != nil || strings.Contains(out, "--drive binds nothing") || strings.Count(errOut, wantCLI) != 1 {
			t.Fatalf("claude cli batch = out %q errOut %q err %v; want hint once on stderr", out, errOut, err)
		}

		if got, isErr := callTool(t, "post", map[string]any{"drive": "x", "lane": "claude-api", "kind": "note", "text": "mcp"}); isErr || !strings.Contains(got, wantMCP) {
			t.Fatalf("claude mcp post = %q, %v; want %q", got, isErr, wantMCP)
		}
		if got, isErr := callTool(t, "close", map[string]any{"drive": "x", "lane": "claude-api", "seqs": []any{1}, "how": "answer", "text": "yes"}); isErr || !strings.Contains(got, wantMCP) {
			t.Fatalf("claude mcp close = %q, %v; want %q", got, isErr, wantMCP)
		}

		for _, lane := range []string{"root", "owner"} {
			_, errOut, err = runSplit(t, "post", "--drive", "x", "--lane", lane, "--kind", "note", "--text", "no hint")
			if err != nil || strings.Contains(errOut, "--drive binds nothing") {
				t.Fatalf("cli %s post = errOut %q err %v; want no hint", lane, errOut, err)
			}
			if got, isErr := callTool(t, "post", map[string]any{"drive": "x", "lane": lane, "kind": "note", "text": "no hint"}); isErr || strings.Contains(got, "--drive binds nothing") {
				t.Fatalf("mcp %s post = %q, %v; want no hint", lane, got, isErr)
			}
		}

		if _, _, err := runSplit(t, "subscribe", "--drive", "x", "--reader", "claude-api"); err != nil {
			t.Fatalf("hinted subscribe: %v", err)
		}
		if _, errOut, err := runSplit(t, "post", "--drive", "x", "--lane", "claude-api", "--kind", "note", "--text", "bound"); err != nil || strings.Contains(errOut, "--drive binds nothing") {
			t.Fatalf("bound cli post = errOut %q err %v; want no hint", errOut, err)
		}
		if got, isErr := callTool(t, "post", map[string]any{"drive": "x", "lane": "claude-api", "kind": "note", "text": "bound mcp"}); isErr || strings.Contains(got, "--drive binds nothing") {
			t.Fatalf("bound mcp post = %q, %v; want no hint", got, isErr)
		}
		return

	case "claude-subagent":
		const wantCLI = "cci: --drive binds nothing; to hear replies to sub-worker run cci announce --drive x --lane sub-worker"
		out, errOut, err := runSplit(t, "post", "--drive", "x", "--lane", "sub-worker", "--kind", "note", "--text", "sub")
		if err != nil || strings.Contains(out, "--drive binds nothing") || !strings.Contains(errOut, wantCLI) {
			t.Fatalf("subagent cli post = out %q errOut %q err %v; want hint %q on stderr only", out, errOut, err, wantCLI)
		}
		if _, _, err := runSplit(t, "announce", "--drive", "x", "--lane", "sub-worker"); err != nil {
			t.Fatalf("hinted announce: %v", err)
		}
		if _, errOut, err := runSplit(t, "post", "--drive", "x", "--lane", "sub-worker", "--kind", "note", "--text", "bound"); err != nil || strings.Contains(errOut, "--drive binds nothing") {
			t.Fatalf("bound subagent post = errOut %q err %v; want no hint", errOut, err)
		}
		return

	case "codex":
		const (
			wantCLI = "cci: --drive binds nothing; to hear replies to codex-lane run cci announce --drive x --lane codex-lane"
			wantMCP = "hint: --drive binds nothing; to hear replies to codex-lane run cci announce --drive x --lane codex-lane"
		)
		out, errOut, err := runSplit(t, "post", "--drive", "x", "--lane", "codex-lane", "--kind", "note", "--text", "codex")
		if err != nil || strings.Contains(out, "--drive binds nothing") || !strings.Contains(errOut, wantCLI) {
			t.Fatalf("codex cli post = out %q errOut %q err %v; want hint %q on stderr only", out, errOut, err, wantCLI)
		}
		if got, isErr := callTool(t, "post", map[string]any{"drive": "x", "lane": "codex-lane", "kind": "note", "text": "codex mcp"}); isErr || !strings.Contains(got, wantMCP) {
			t.Fatalf("codex mcp post = %q, %v; want %q", got, isErr, wantMCP)
		}
		if _, _, err := runSplit(t, "announce", "--drive", "x", "--lane", "codex-lane"); err != nil {
			t.Fatalf("hinted announce: %v", err)
		}
		if _, errOut, err := runSplit(t, "post", "--drive", "x", "--lane", "codex-lane", "--kind", "note", "--text", "bound"); err != nil || strings.Contains(errOut, "--drive binds nothing") {
			t.Fatalf("bound codex post = errOut %q err %v; want no hint", errOut, err)
		}
		if got, isErr := callTool(t, "post", map[string]any{"drive": "x", "lane": "codex-lane", "kind": "note", "text": "bound mcp"}); isErr || strings.Contains(got, "--drive binds nothing") {
			t.Fatalf("bound codex mcp post = %q, %v; want no hint", got, isErr)
		}
		return
	}

	home := t.TempDir()
	ctx := t.Context()
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Post(ctx, store.Record{Drive: "x", Lane: "lane-a", Kind: kinds.Ask, Text: "ready?"}, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	inClaudeWindow(t, test, home, "019a3c3e-claude-main", "CCI_TEST_HINT=claude-main")
	inClaudeWindow(t, test, home, "019a3c3e-claude-sub", "CCI_TEST_HINT=claude-subagent", "CCI_AGENT_ID=agent-sub")
	inWindow(t, test, home, "019a3c3e-codex", "CCI_TEST_HINT=codex")

	st, err = store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	for _, want := range []struct {
		key  store.PeerKey
		lane string
	}{
		{store.PeerKey{Session: "019a3c3e-claude-main"}, "claude-api"},
		{store.PeerKey{Session: "019a3c3e-claude-sub", Agent: "agent-sub"}, "sub-worker"},
		{store.PeerKey{Session: "019a3c3e-codex"}, "codex-lane"},
	} {
		if b, bound, err := st.Binding(ctx, want.key); err != nil || !bound || b.Drive != "x" || b.Lane != want.lane {
			t.Fatalf("binding of %s after hinted command = %+v, %v, %v; want %s on x", want.key, b, bound, err, want.lane)
		}
	}
}
