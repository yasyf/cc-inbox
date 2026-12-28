package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	mcp "github.com/yasyf/cc-interact/channel"

	"github.com/yasyf/cc-inbox/internal/cli"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
)

func callTool(t *testing.T, name string, args map[string]any) (string, bool) {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range cli.ChannelTools() {
		if tool.Name == name {
			return tool.Handler(t.Context(), raw, nil)
		}
	}
	t.Fatalf("no tool %s", name)
	return "", true
}

func mustTool(t *testing.T, name string, args map[string]any) string {
	t.Helper()
	text, isErr := callTool(t, name, args)
	if isErr {
		t.Fatalf("%s(%v) = %q, an error", name, args, text)
	}
	return text
}

func TestThePostToolPostsStructuredRecordsInOneCall(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	got := mustTool(t, "post", map[string]any{
		"drive": "d", "lane": "desk",
		"records": []map[string]any{
			{"kind": "REPORT", "text": "it's done; `quotes` and $vars stay as typed", "to": []string{"root"}, "pr": []any{42}},
			{"kind": "note", "text": "the summary", "body": "the summary\nline two of the body\n"},
		},
	})
	if got != "1 2" {
		t.Fatalf("post records = %q, want both seqs", got)
	}
	out := mustTool(t, "read", map[string]any{"seqs": []any{1, "2"}})
	if !strings.Contains(out, "1 report desk>root #42 it's done; `quotes` and $vars stay as typed") || strings.Count(out, "the summary") != 1 || !strings.Contains(out, "line two of the body") {
		t.Errorf("read 1 2 = %q, want each compact line once and #2's body", out)
	}
	if text, isErr := callTool(t, "post", map[string]any{"drive": "d", "lane": "desk", "kind": "nonsense", "text": "x"}); !isErr || !strings.Contains(text, "nonsense") {
		t.Errorf("post with an unknown kind = %q, %v; want cci's refusal", text, isErr)
	}
}

func TestThePostToolKeepsEachBatchedRecordsOwnAttrs(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	got := mustTool(t, "post", map[string]any{
		"drive": "d", "lane": "desk",
		"records": []map[string]any{
			{"kind": "report", "text": "first", "attrs": map[string]string{"job": "j1", "order": "o1"}},
			{"kind": "report", "text": "second", "attrs": map[string]string{"job": "j2", "thread": "t2"}},
		},
	})
	if got != "1 2" {
		t.Fatalf("post records = %q, want both seqs", got)
	}
	out, err := run(t, "show", "--json", "1", "2")
	if err != nil {
		t.Fatal(err)
	}
	attrs := map[int64]map[string]string{}
	for _, line := range strings.Split(out, "\n") {
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var r store.Record
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("show --json line %q: %v", line, err)
		}
		attrs[r.Seq] = r.Fields.Attrs
	}
	if want := map[int64]map[string]string{1: {"job": "j1", "order": "o1"}, 2: {"job": "j2", "thread": "t2"}}; !maps.EqualFunc(attrs, want, maps.Equal) {
		t.Errorf("stored attrs = %v, want %v", attrs, want)
	}
}

func TestThePostToolFillsEachListedRecordFromTheFieldsBesideTheList(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	got := mustTool(t, "post", map[string]any{
		"drive": "d", "lane": "meta", "kind": "report", "to": []string{"communicator"}, "attrs": map[string]string{"order": "o1"},
		"records": []map[string]any{
			{"text": "first", "attrs": map[string]string{"job": "j1"}},
			{"kind": "note", "text": "second", "to": []string{"root"}},
		},
	})
	if got != "1 2\nwarning: --to communicator: no live session reads communicator on drive d, never seen; the record is stored and waits until one subscribes" {
		t.Fatalf("post records = %q, want the two listed records with the unread warning and no record of the call itself", got)
	}
	stored := tailed(t)
	if len(stored) != 2 {
		t.Fatalf("records = %+v, want two", stored)
	}
	for i, want := range []struct {
		kind, to string
		attrs    map[string]string
	}{
		{"report", "communicator", map[string]string{"order": "o1", "job": "j1"}},
		{"note", "root", map[string]string{"order": "o1"}},
	} {
		if r := stored[i]; string(r.Kind) != want.kind || !slices.Equal(r.To, []string{want.to}) || !maps.Equal(r.Fields.Attrs, want.attrs) {
			t.Errorf("record %d = kind %s to %v attrs %v; want kind %s to %s attrs %v", i+1, r.Kind, r.To, r.Fields.Attrs, want.kind, want.to, want.attrs)
		}
	}
	keyed := map[string]any{"drive": "d", "lane": "meta", "kind": "note", "id": "k1", "records": []map[string]any{{"text": "keyed one"}, {"text": "keyed two"}}}
	if got := mustTool(t, "post", keyed); got != "3 4" {
		t.Fatalf("post records under one id = %q, want two records, each keyed by its place", got)
	}
	if again := mustTool(t, "post", keyed); again != "3 (duplicate) 4 (duplicate)" {
		t.Errorf("the same list again = %q, want both records returned as duplicates", again)
	}
	text, isErr := callTool(t, "post", map[string]any{
		"drive": "d", "lane": "meta", "kind": "report",
		"records": []map[string]any{{"text": "third"}, {"kind": "nonsense", "text": "refused"}},
	})
	if !isErr || !strings.Contains(text, "record 2:") || !strings.Contains(text, "none posted") {
		t.Errorf("post with one bad record = %q, %v; want it named and none posted", text, isErr)
	}
	if after := tailed(t); len(after) != 4 {
		t.Errorf("records after the refused list = %+v, want still four", after)
	}
}

func TestThePostToolStampsALeadingLabel(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	stale := time.Now().Add(-2 * time.Hour).Format("3:04 PM")
	seq := mustTool(t, "post", map[string]any{"drive": "d", "lane": "desk", "kind": "report", "text": stale + ": merged"})
	if out := mustTool(t, "read", map[string]any{"seqs": []any{seq}}); strings.Contains(out, stale) || !strings.Contains(out, "merged") {
		t.Errorf("read %s = %q, want cci's own label in place of %s", seq, out, stale)
	}
}

func TestTheReadToolSplitsItsBudgetAcrossBodies(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	mustTool(t, "post", map[string]any{"drive": "d", "lane": "desk", "kind": "report", "text": "big", "body": strings.Repeat("detail ", 400) + "LAST"})
	out := mustTool(t, "read", map[string]any{"seqs": []any{1}, "budget": 300})
	if strings.Contains(out, "LAST") || !strings.Contains(out, "read seqs [1] budget") {
		t.Errorf("read 1 budget 300 = %q, want the body cut with the read that returns it whole", out)
	}
}

func TestTheCloseToolClosesEverySeqAddressedToTheirWriters(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	mustTool(t, "post", map[string]any{"drive": "d", "lane": "api", "kind": "ask", "text": "which branch?", "to": []string{"root"}})
	mustTool(t, "post", map[string]any{"drive": "d", "lane": "web", "kind": "ask", "text": "which env?", "to": []string{"root"}})
	if got := mustTool(t, "close", map[string]any{"drive": "d", "lane": "root", "seqs": []any{1, 2}, "how": "answer", "text": "main, staging"}); got != "3\nwarning: --to api: no live session reads api on drive d, never seen; the record is stored and waits until one subscribes\nwarning: --to web: no live session reads web on drive d, never seen; the record is stored and waits until one subscribes" {
		t.Fatalf("close = %q, want one record and unread warnings for api and web", got)
	}
	out := mustTool(t, "find", map[string]any{"drive": "d", "pattern": "main, staging"})
	if !strings.Contains(out, "3 answer root>api,web x1 x2 main, staging") {
		t.Errorf("find the close = %q, want one answer to both writers closing both asks", out)
	}
}

func TestTheCloseToolWithdrawsItsOwnReportAndResolvesAnAsk(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	mustTool(t, "post", map[string]any{"drive": "d", "lane": "root", "kind": "report", "text": "POST o946 is done", "to": []string{"communicator"}})
	mustTool(t, "post", map[string]any{"drive": "d", "lane": "api", "kind": "ask", "text": "which branch?", "to": []string{"root"}})
	if got := mustTool(t, "close", map[string]any{"drive": "d", "lane": "root", "seqs": []any{1, 2}, "how": "withdraw", "text": "o946 is not done"}); got != "3\nwarning: --to api: no live session reads api on drive d, never seen; the record is stored and waits until one subscribes" {
		t.Fatalf("close = %q, want one record and unread warning for api", got)
	}
	out, err := run(t, "show", "--json", "3")
	if err != nil {
		t.Fatal(err)
	}
	var withdraw store.Record
	if err := json.Unmarshal([]byte(out), &withdraw); err != nil {
		t.Fatal(err)
	}
	if withdraw.Kind != "withdraw" || withdraw.Re != 1 || withdraw.Resolves != 2 || !slices.Equal(withdraw.To, []string{"api"}) {
		t.Errorf("withdraw = %+v, want re the report, resolving the ask, to the ask's writer", withdraw)
	}
}

func TestTheCloseToolAnswersAWriterOnAnotherDriveOnItsDrive(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	mustTool(t, "post", map[string]any{"drive": "other", "lane": "root", "kind": "ask", "text": "ship it?", "to": []string{"root@d"}})
	mustTool(t, "post", map[string]any{"drive": "other", "lane": "api", "kind": "ask", "text": "which branch?", "to": []string{"root@d"}})
	for _, tt := range []struct {
		name         string
		seq          int64
		writer, text string
	}{
		{"same lane name", 1, "root", "yes, ship it"},
		{"another lane name", 2, "api", "branch main"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			res := mustTool(t, "close", map[string]any{"drive": "d", "lane": "root", "seqs": []any{tt.seq}, "how": "answer", "text": tt.text})
			seq, warn, _ := strings.Cut(res, "\n")
			if tt.writer == "root" && warn != "" || tt.writer != "root" && warn != "warning: --to "+tt.writer+"@other: no live session reads "+tt.writer+" on drive other, never seen; the record is stored and waits until one subscribes" {
				t.Fatalf("close %s = %q; unexpected warning", tt.name, res)
			}
			out, err := run(t, "show", "--json", seq)
			if err != nil {
				t.Fatal(err)
			}
			var answer store.Record
			if err := json.Unmarshal([]byte(out), &answer); err != nil {
				t.Fatal(err)
			}
			if want := []string{tt.writer + "@other"}; answer.Drive != "d" || answer.Resolves != tt.seq || !slices.Equal(answer.To, want) {
				t.Errorf("close of #%d = drive %s resolves %d to %v; want drive d resolving it, to %v", tt.seq, answer.Drive, answer.Resolves, answer.To, want)
			}
			read, err := run(t, "tail", "--drive", "other", "--since", "0", "--reader", tt.writer)
			if err != nil || !strings.Contains(read, tt.text) {
				t.Errorf("%s on drive other reads %q, %v; want the answer %q", tt.writer, read, err, tt.text)
			}
		})
	}
}

func TestTheInboxToolReturnsOnlyNewRecordsAndCutsBroadcasts(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	long := strings.Repeat("word ", 60) + "END"
	mustTool(t, "post", map[string]any{"drive": "d", "lane": "root", "kind": "note", "text": long, "to": []string{"api"}})
	mustTool(t, "post", map[string]any{"drive": "d", "lane": "root", "kind": "report", "text": long, "to": []string{"all"}})
	first := mustTool(t, "inbox", map[string]any{"drive": "d", "lane": "api", "kinds": []string{"report"}})
	if strings.Count(first, "END") != 1 || !strings.Contains(first, "1 note root ") || !strings.Contains(first, "2 report root ") {
		t.Errorf("first inbox = %q, want the go whole and the broadcast cut", first)
	}
	if again := mustTool(t, "inbox", map[string]any{"drive": "d", "lane": "api"}); again != "none" {
		t.Errorf("second inbox = %q, want nothing new", again)
	}
}

func TestTheFindToolAnswersSeveralPullRequestsInOneCall(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	mustTool(t, "post", map[string]any{"drive": "d", "lane": "desk", "kind": "head", "text": "head one", "pr": []any{"owner/repo#7"}})
	mustTool(t, "post", map[string]any{"drive": "d", "lane": "desk", "kind": "head", "text": "head two", "pr": []any{"owner/repo#8"}})
	out := mustTool(t, "find", map[string]any{"drive": "d", "prs": []any{"owner/repo#7", "owner/repo#8"}})
	seven, eight := strings.Index(out, "pr owner/repo#7\n"), strings.Index(out, "pr owner/repo#8\n")
	if seven < 0 || eight < seven || !strings.Contains(out[seven:eight], "1 head desk repo#7 head one") || !strings.Contains(out[eight:], "2 head desk repo#8 head two") {
		t.Errorf("find prs 7 8 = %q, want each pull request's records under its own header", out)
	}
}

func TestTheFindToolReadsAPatternOpeningWithDashesAsThePattern(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	mustTool(t, "post", map[string]any{"drive": "d", "lane": "desk", "kind": "note", "text": "orca send refused --from term-1", "pr": []any{"owner/repo#7"}})
	mustTool(t, "post", map[string]any{"drive": "d", "lane": "desk", "kind": "note", "text": "ran orca orchestration check"})
	mustTool(t, "post", map[string]any{"drive": "d", "lane": "desk", "kind": "note", "text": "unrelated -n line"})
	out := mustTool(t, "find", map[string]any{"drive": "d", "pattern": "--from|orchestration check"})
	if !strings.Contains(out, "refused --from term-1") || !strings.Contains(out, "ran orca orchestration check") || strings.Contains(out, "unrelated") {
		t.Errorf("find --from|orchestration check = %q, want both matching records and no other", out)
	}
	if out := mustTool(t, "find", map[string]any{"drive": "d", "pattern": "--from", "prs": []any{"owner/repo#7"}}); !strings.Contains(out, "refused --from term-1") {
		t.Errorf("find --from on repo#7 = %q, want its record", out)
	}
	if out := mustTool(t, "find", map[string]any{"drive": "d", "pattern": "-n"}); !strings.Contains(out, "unrelated -n line") || strings.Contains(out, "orchestration") {
		t.Errorf("find -n = %q, want only the record holding -n", out)
	}
}

func inputSchema(t *testing.T, name string) map[string]any {
	t.Helper()
	for _, tool := range cli.ChannelTools() {
		if tool.Name == name {
			return tool.InputSchema
		}
	}
	t.Fatalf("no tool %s", name)
	return nil
}

func TestThePostToolAdvertisesOnlyTheFieldsLanesPass(t *testing.T) {
	post := inputSchema(t, "post")
	props, _ := post["properties"].(map[string]any)
	if got, want := slices.Sorted(maps.Keys(props)), []string{"attrs", "body", "build", "ccn", "commit", "drive", "head", "id", "kind", "lane", "lane_ref", "outcome", "path", "pr", "re", "records", "resolves", "text", "to", "topic", "url"}; !slices.Equal(got, want) {
		t.Errorf("post fields = %v, want %v: no hidden flag and no field a lane passes only in Bash", got, want)
	}
	records, _ := props["records"].(map[string]any)
	items, _ := records["items"].(map[string]any)
	fields, _ := items["properties"].(map[string]any)
	single := slices.DeleteFunc(slices.Sorted(maps.Keys(props)), func(name string) bool { return name == "lane" || name == "drive" || name == "records" })
	if got := slices.Sorted(maps.Keys(fields)); !slices.Equal(got, single) {
		t.Errorf("records item fields = %v, want every field of a single post but lane and drive, %v", got, single)
	}
	for _, name := range []string{"post", "close"} {
		if required, _ := inputSchema(t, name)["required"].([]string); slices.Contains(required, "lane") {
			t.Errorf("%s requires lane, which defaults to the window's", name)
		}
	}
}

func TestTheToolListStaysUnderItsCeiling(t *testing.T) {
	const ceiling = 6600
	var out bytes.Buffer
	if err := mcp.NewServer(mcp.ServerInfo{Name: "cci"}, cli.ChannelTools()).Serve(t.Context(), strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`+"\n"), &out); err != nil {
		t.Fatal(err)
	}
	var reply struct {
		Result struct {
			Tools json.RawMessage `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(out.Bytes(), &reply); err != nil {
		t.Fatal(err)
	}
	if n := len(reply.Result.Tools); n == 0 || n > ceiling {
		t.Errorf("tools/list carries %d bytes of tools, over the %d ceiling: every Claude Code session loads this list, so trim a field or description before raising it", n, ceiling)
	}
}

func TestThePostToolPassesTheFieldsItAdvertises(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	args := map[string]any{"drive": "d", "lane": "desk", "kind": "report", "text": "once", "id": "k1", "lane_ref": []string{"web"}, "attrs": map[string]string{"step": "one"}}
	first := mustTool(t, "post", args)
	if second := mustTool(t, "post", args); second != first+" (duplicate)" {
		t.Errorf("a repost with the same id = %q, want the first record %q marked a duplicate", second, first)
	}
	if out := mustTool(t, "read", map[string]any{"seqs": []any{first}}); !strings.Contains(out, "once") {
		t.Errorf("read %s = %q", first, out)
	}
	for _, tt := range []struct {
		name string
		args map[string]any
		want string
	}{
		{"unknown", map[string]any{"drive": "d", "lane": "desk", "kind": "report", "text": "x", "bogus": "y"}, "post: no field bogus"},
		{"bash only", map[string]any{"drive": "d", "lane": "desk", "kind": "decide", "text": "x", "owned_by": "desk"}, "post: no field owned_by"},
		{"inherited", map[string]any{"drive": "d", "lane": "desk", "records": []map[string]any{{"kind": "note", "text": "x", "drive": "e"}}}, "records[0]: post: no field drive"},
	} {
		if text, isErr := callTool(t, "post", tt.args); !isErr || text != tt.want {
			t.Errorf("%s: post = %q, %v; want %q", tt.name, text, isErr, tt.want)
		}
	}
}

func TestPostAndCloseDefaultTheLaneToTheWindowsBinding(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CCI_AGENT_ID", "")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	ask, _, _ := strings.Cut(mustTool(t, "post", map[string]any{"drive": "d", "lane": "api", "kind": "ask", "text": "which branch?", "to": []string{"desk"}}), "\n")
	st, err := store.Open(context.Background(), home)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.BindLane(context.Background(), store.PeerKey{Session: "desk-session"}, "d", "desk", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CLAUDE_CODE_SESSION_ID", "desk-session")
	note := mustTool(t, "post", map[string]any{"kind": "note", "text": "from the window"})
	answer, _, _ := strings.Cut(mustTool(t, "close", map[string]any{"seqs": []any{ask}, "how": "answer", "text": "main"}), "\n")
	out := mustTool(t, "find", map[string]any{"drive": "d"})
	if !strings.Contains(out, note+" note desk from the window") || !strings.Contains(out, answer+" answer desk>api x"+ask+" main") {
		t.Errorf("find = %q, want the note and the close both posted as desk", out)
	}
	t.Setenv("CLAUDE_CODE_SESSION_ID", "stray-session")
	strayNote, _, _ := strings.Cut(mustTool(t, "post", map[string]any{"kind": "note", "text": "from nowhere"}), "\n")
	strayClose, _, _ := strings.Cut(mustTool(t, "close", map[string]any{"seqs": []any{ask}, "how": "answer", "text": "main again"}), "\n")
	out = mustTool(t, "find", map[string]any{"drive": "d"})
	if !strings.Contains(out, strayNote+" note root from nowhere") || !strings.Contains(out, strayClose+" answer root>api x"+ask+" main again") {
		t.Errorf("find after unbound post and close = %q, want both posted as root on d", out)
	}
}

func TestTheWhoToolListsOnlyTheWindowsDrive(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	t.Setenv("CCI_AGENT_ID", "")
	for _, w := range []struct{ session, drive string }{{"aaaa1111-other", "other"}, {"bbbb2222-mine", "d"}} {
		t.Setenv("CLAUDE_CODE_SESSION_ID", w.session)
		if _, err := run(t, "drive", "use", w.drive, "--root"); err != nil {
			t.Fatal(err)
		}
		if _, err := run(t, "announce"); err != nil {
			t.Fatal(err)
		}
	}
	if out := mustTool(t, "who", map[string]any{}); !strings.Contains(out, "session=bbbb2222") || strings.Contains(out, "session=aaaa1111") {
		t.Errorf("who = %q, want only the session on this window's drive d", out)
	}
	if out := mustTool(t, "who", map[string]any{"drive": "other"}); !strings.Contains(out, "session=aaaa1111") {
		t.Errorf("who drive other = %q, want the session on other", out)
	}
}

func TestTheToolsServerServesEveryToolAndNeverClaimsAWindowsChannel(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	var out bytes.Buffer
	root := cli.NewRootCmd()
	root.SetIn(strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}` + "\n" + `{"jsonrpc":"2.0","id":2,"method":"tools/list"}` + "\n"))
	root.SetOut(&out)
	root.SetArgs([]string{"mcp"})
	if err := root.Execute(); err != nil {
		t.Fatal(err)
	}
	var reply struct {
		Result struct {
			Instructions string `json:"instructions"`
			Tools        []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if err := json.Unmarshal([]byte(lines[0]), &reply); err != nil || len(reply.Result.Instructions) == 0 || len(reply.Result.Instructions) > 600 {
		t.Fatalf("cci mcp initialize (err=%v) instructions = %d bytes, want 1..600", err, len(reply.Result.Instructions))
	}
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &reply); err != nil {
		t.Fatal(err)
	}
	if got, want := len(reply.Result.Tools), len(cli.ChannelTools()); got == 0 || got != want {
		t.Fatalf("cci mcp lists %d tools, want all %d", got, want)
	}
	if _, err := os.Stat(filepath.Join(home, "channels")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("cci mcp touched the channel claims under %s: %v", home, err)
	}
}

func TestMCPPostAndCloseWarnOnUnreadLanes(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv("CCI_AGENT_ID", "")

	got := mustTool(t, "post", map[string]any{"drive": "d", "lane": "operator", "kind": "go", "to": []string{"fix-landing"}, "text": "land #42"})
	want := "1\nwarning: --to fix-landing: no live session reads fix-landing on drive d, never seen; the record is stored and waits until one subscribes"
	if got != want {
		t.Fatalf("post single unread = %q, want %q", got, want)
	}

	got = mustTool(t, "post", map[string]any{
		"drive": "d", "lane": "operator", "kind": "note", "to": []string{"fix-landing"},
		"records": []map[string]any{{"text": "one"}, {"text": "two"}},
	})
	want = "2 3\nwarning: --to fix-landing: no live session reads fix-landing on drive d, never seen; the record is stored and waits until one subscribes"
	if got != want {
		t.Fatalf("post records unread = %q, want %q", got, want)
	}

	ask := mustTool(t, "post", map[string]any{"drive": "d", "lane": "api", "kind": "ask", "to": []string{"root"}, "text": "ready?"})
	if ask != "4" {
		t.Fatalf("post ask to root = %q, want 4", ask)
	}
	got = mustTool(t, "close", map[string]any{"drive": "d", "lane": "root", "seqs": []any{ask}, "how": "answer", "text": "yes"})
	want = "5\nwarning: --to api: no live session reads api on drive d, never seen; the record is stored and waits until one subscribes"
	if got != want {
		t.Fatalf("close unread = %q, want %q", got, want)
	}

	ctx := context.Background()
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	k := store.PeerKey{Session: "live-sess", Agent: "alive"}
	if err := st.BindLane(ctx, k, "d", "live-lane", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Announce(ctx, store.Peer{Session: k.Session, Agent: k.Agent}); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	if got = mustTool(t, "post", map[string]any{"drive": "d", "lane": "operator", "kind": "go", "to": []string{"live-lane"}, "text": "go"}); got != "6" {
		t.Fatalf("post single live = %q, want 6", got)
	}
	if got = mustTool(t, "post", map[string]any{
		"drive": "d", "lane": "operator", "kind": "note", "to": []string{"live-lane"},
		"records": []map[string]any{{"text": "first"}, {"text": "second"}},
	}); got != "7 8" {
		t.Fatalf("post records live = %q, want 7 8", got)
	}
	liveAsk := mustTool(t, "post", map[string]any{"drive": "d", "lane": "live-lane", "kind": "ask", "to": []string{"root"}, "text": "ship?"})
	if liveAsk != "9" {
		t.Fatalf("post live ask = %q, want 9", liveAsk)
	}
	if got = mustTool(t, "close", map[string]any{"drive": "d", "lane": "root", "seqs": []any{liveAsk}, "how": "answer", "text": "yes"}); got != "10" {
		t.Fatalf("close live = %q, want 10", got)
	}
}

func TestMCPCloseIgnoresWarningMarkerInResolvedText(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv("CCI_AGENT_ID", "")

	ctx := context.Background()
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	k := store.PeerKey{Session: "api-sess", Agent: "aapi"}
	if err := st.BindLane(ctx, k, "d", "api", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Announce(ctx, store.Peer{Session: k.Session, Agent: k.Agent}); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	ask := mustTool(t, "post", map[string]any{"drive": "d", "lane": "api", "kind": "ask", "to": []string{"root"}, "text": "saw : no live session reads api"})
	if ask != "1" {
		t.Fatalf("post ask = %q, want 1", ask)
	}
	if got := mustTool(t, "close", map[string]any{"drive": "d", "lane": "root", "seqs": []any{ask}, "how": "answer", "text": "ok"}); got != "2" {
		t.Fatalf("close = %q, want 2", got)
	}
}

func TestMCPPostBatchDedupsUnreadWarningAcrossBareAndQualifiedTargets(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv("CCI_AGENT_ID", "")

	got := mustTool(t, "post", map[string]any{
		"drive": "d", "lane": "operator", "kind": "note",
		"records": []map[string]any{
			{"text": "bare", "to": []string{"ghost"}},
			{"text": "qualified", "to": []string{"ghost@d"}},
		},
	})
	want := "1 2\nwarning: --to ghost: no live session reads ghost on drive d, never seen; the record is stored and waits until one subscribes"
	if got != want {
		t.Fatalf("post batch bare and qualified = %q, want %q", got, want)
	}
}
