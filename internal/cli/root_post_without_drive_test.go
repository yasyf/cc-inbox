package cli_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
)

func showRecordJSON(t *testing.T, seq string) store.Record {
	t.Helper()
	out, _, err := runSplit(t, "show", strings.TrimPrefix(seq, "#"), "--json")
	if err != nil {
		t.Fatalf("show %s --json: %v", seq, err)
	}
	var r store.Record
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &r); err != nil {
		t.Fatalf("unmarshal record %s (%q): %v", seq, out, err)
	}
	return r
}

func firstLineOf(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	return line
}

func TestUnboundRootSessionPostsToAddressedLaneAndRepliesWithoutFlags(t *testing.T) {
	home := t.TempDir()
	const rootSession = "085e175a-d7bc-42e1-b209-10acc5267efc"
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	t.Setenv("CLAUDE_CODE_SESSION_ID", rootSession)
	t.Setenv("CCI_AGENT_ID", "")
	t.Setenv("CLAUDE_LONG_RUNNING_DRIVE", "")
	t.Setenv("CLAUDE_LONG_RUNNING_LANE", "")
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}

	ctx := context.Background()
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Post(ctx, store.Record{Drive: "other", Lane: "other-lane", Kind: kinds.Note, Text: "second drive"}, 0); err != nil {
		t.Fatal(err)
	}
	peerAddr := store.PeerAddressOn(st.Self(), rootSession)
	ask1, _, err := st.Post(ctx, store.Record{Drive: "seqscan", Lane: "seqscan-release", Kind: kinds.Ask, To: []string{peerAddr}, Text: "first ask"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	ask2, _, err := st.Post(ctx, store.Record{Drive: "seqscan", Lane: "seqscan-release", Kind: kinds.Ask, To: []string{peerAddr}, Text: "second ask"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name         string
		args         map[string]any
		wantRe       int64
		wantResolves []int64
		wantTo       []string
	}{
		{
			name:   "ask addressed to lane with no lane or drive",
			args:   map[string]any{"kind": "ask", "to": []string{"seqscan-release"}, "topic": "seqscan", "text": "repro 1"},
			wantTo: []string{"seqscan-release"},
		},
		{
			name:   "ask with lane root and no drive",
			args:   map[string]any{"kind": "ask", "lane": "root", "to": []string{"seqscan-release"}, "topic": "seqscan", "text": "repro 2"},
			wantTo: []string{"seqscan-release"},
		},
		{
			name:   "ask reply with lane root and no drive",
			args:   map[string]any{"kind": "ask", "lane": "root", "re": ask2.Seq, "text": "repro 3"},
			wantRe: ask2.Seq,
			wantTo: []string{"seqscan-release"},
		},
		{
			name:   "ask reply with no lane or drive",
			args:   map[string]any{"kind": "ask", "re": ask2.Seq, "text": "repro 4"},
			wantRe: ask2.Seq,
			wantTo: []string{"seqscan-release"},
		},
		{
			name:         "answer resolving ask with no lane or drive",
			args:         map[string]any{"kind": "answer", "re": ask1.Seq, "resolves": []int64{ask1.Seq}, "to": []string{"seqscan-release"}, "text": "repro 5"},
			wantRe:       ask1.Seq,
			wantResolves: []int64{ask1.Seq},
			wantTo:       []string{"seqscan-release"},
		},
		{
			name: "bare note resolved from peer mail",
			args: map[string]any{"kind": "note", "text": "repro 6"},
		},
	}
	for _, tc := range cases {
		seq := firstLineOf(mustTool(t, "post", tc.args))
		r := showRecordJSON(t, seq)
		if r.Lane != "root" || r.Drive != "seqscan" {
			t.Errorf("%s: got lane=%q drive=%q, want root on seqscan", tc.name, r.Lane, r.Drive)
		}
		if r.Re != tc.wantRe {
			t.Errorf("%s: got re=%d, want %d", tc.name, r.Re, tc.wantRe)
		}
		resolves := r.AlsoResolves
		if r.Resolves != 0 {
			resolves = append([]int64{r.Resolves}, resolves...)
		}
		if !slices.Equal(resolves, tc.wantResolves) {
			t.Errorf("%s: got resolves=%v, want %v", tc.name, resolves, tc.wantResolves)
		}
		if len(tc.wantTo) > 0 && !slices.Equal(r.To, tc.wantTo) {
			t.Errorf("%s: got to=%v, want %v", tc.name, r.To, tc.wantTo)
		}
	}

	for _, cliArgs := range [][]string{
		{"post", "--json", "--kind", "ask", "--to", "seqscan-release", "--text", "cli repro 1"},
		{"post", "--json", "--kind", "ask", "--re", strconv.FormatInt(ask2.Seq, 10), "--text", "cli repro 4"},
	} {
		out, _, err := runSplit(t, cliArgs...)
		if err != nil {
			t.Fatalf("%v: %v", cliArgs, err)
		}
		var r store.Record
		if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &r); err != nil {
			t.Fatalf("%v unmarshal (%q): %v", cliArgs, out, err)
		}
		if r.Lane != "root" || r.Drive != "seqscan" || !slices.Equal(r.To, []string{"seqscan-release"}) {
			t.Errorf("%v: got lane=%q drive=%q to=%v, want root on seqscan to seqscan-release", cliArgs, r.Lane, r.Drive, r.To)
		}
	}

	st, err = store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	if b, bound, err := st.Binding(ctx, store.PeerKey{Session: rootSession}); err != nil || bound {
		t.Fatalf("unbound root binding after derived posts = %+v, %v, %v; want none", b, bound, err)
	}
}

func TestLongTextSpillsOnlyWhenPostSucceeds(t *testing.T) {
	home := t.TempDir()
	const rootSession = "085e175a-long-text"
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	t.Setenv("CLAUDE_CODE_SESSION_ID", rootSession)
	t.Setenv("CCI_AGENT_ID", "")
	t.Setenv("CLAUDE_LONG_RUNNING_DRIVE", "")
	t.Setenv("CLAUDE_LONG_RUNNING_LANE", "")

	ctx := context.Background()
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Post(ctx, store.Record{Drive: "seqscan", Lane: "seqscan-release", Kind: kinds.Note, Text: "alive"}, 0); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Post(ctx, store.Record{Drive: "other", Lane: "other-lane", Kind: kinds.Note, Text: "second"}, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	longText := strings.Repeat("a", store.MaxText+1)
	seq := firstLineOf(mustTool(t, "post", map[string]any{"kind": "ask", "to": []string{"seqscan-release"}, "text": longText}))
	r := showRecordJSON(t, seq)
	if r.Drive != "seqscan" || r.Lane != "root" || r.Refs.Path == "" {
		t.Fatalf("401-char post = drive %q lane %q path %q; want seqscan root with blob path", r.Drive, r.Lane, r.Refs.Path)
	}
	body, err := os.ReadFile(r.Refs.Path)
	if err != nil || !strings.Contains(string(body), longText) {
		t.Fatalf("blob %s = %q, %v; want full 401-char text", r.Refs.Path, string(body), err)
	}

	t.Setenv("CLAUDE_CODE_SESSION_ID", "bound-session")
	if _, err := run(t, "drive", "use", "a"); err != nil {
		t.Fatal(err)
	}
	beforeBlobs, err := filepath.Glob(filepath.Join(home, "blobs", "*"))
	if err != nil {
		t.Fatal(err)
	}
	if got, isErr := callTool(t, "post", map[string]any{"drive": "b", "lane": "worker", "kind": "note", "text": longText}); !isErr || !strings.Contains(got, "--drive b is not a") || strings.Contains(got, "text over 400 characters") {
		t.Fatalf("refused 401-char MCP post = %q, %v; want foreign drive refusal without spill notice", got, isErr)
	}
	if _, errOut, err := runSplit(t, "post", "--drive", "b", "--lane", "worker", "--kind", "note", "--text", longText); err == nil || !strings.Contains(err.Error(), "--drive b is not a") || strings.Contains(errOut, "text over 400 characters") {
		t.Fatalf("refused 401-char CLI post = errOut %q err %v; want foreign drive refusal without spill notice", errOut, err)
	}
	afterBlobs, err := filepath.Glob(filepath.Join(home, "blobs", "*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(afterBlobs) != len(beforeBlobs) {
		t.Fatalf("refused 401-char posts left orphan blobs: before=%d after=%d", len(beforeBlobs), len(afterBlobs))
	}
}

func TestUnboundSessionVerbsWorkWithoutDriveOrLaneFlags(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	t.Setenv("CLAUDE_CODE_SESSION_ID", "unbound-verbs-session")
	t.Setenv("CCI_AGENT_ID", "")
	t.Setenv("CLAUDE_LONG_RUNNING_DRIVE", "")
	t.Setenv("CLAUDE_LONG_RUNNING_LANE", "")
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}

	out, _, err := runSplit(t, "post", "--json", "--kind", "note", "--text", "bare note")
	if err != nil {
		t.Fatalf("bare post: %v", err)
	}
	var bare store.Record
	if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &bare); err != nil {
		t.Fatalf("unmarshal bare post (%q): %v", out, err)
	}
	if bare.Drive != "default" || bare.Lane != "root" {
		t.Fatalf("bare post = drive %q lane %q; want default root", bare.Drive, bare.Lane)
	}

	askSeq := firstLineOf(mustTool(t, "post", map[string]any{"lane": "worker", "kind": "ask", "to": []string{"root"}, "text": "ready?"}))
	if got := mustTool(t, "read", map[string]any{"seqs": []any{askSeq}}); !strings.Contains(got, "ready?") {
		t.Fatalf("read = %q; want ready?", got)
	}
	closedSeq := firstLineOf(mustTool(t, "close", map[string]any{"seqs": []any{askSeq}, "how": "answer", "text": "yes"}))
	closed := showRecordJSON(t, closedSeq)
	if closed.Drive != "default" || closed.Lane != "root" || !slices.Equal(closed.To, []string{"worker"}) {
		t.Fatalf("close = drive %q lane %q to %v; want default root to worker", closed.Drive, closed.Lane, closed.To)
	}
	if got := mustTool(t, "inbox", map[string]any{}); !strings.Contains(got, "ready?") {
		t.Fatalf("inbox = %q; want ready?", got)
	}
	if got := mustTool(t, "find", map[string]any{}); !strings.Contains(got, "bare note") {
		t.Fatalf("find = %q; want bare note", got)
	}
	if got := mustTool(t, "digest", map[string]any{}); !strings.Contains(got, "default") {
		t.Fatalf("digest = %q; want drive default", got)
	}
	_ = mustTool(t, "who", map[string]any{})

	for _, args := range [][]string{
		{"tail", "--since", "0"},
		{"tail", "--open"},
		{"grep", "bare"},
		{"digest"},
		{"state"},
		{"find", "last:note:root"},
		{"cursor", "set", "c", "1"},
		{"cursor", "show", "c"},
		{"compact"},
		{"announce", "--lane", "helper"},
	} {
		if _, err := run(t, args...); err != nil {
			t.Fatalf("cci %v without drive/lane failed: %v", args, err)
		}
	}
}
