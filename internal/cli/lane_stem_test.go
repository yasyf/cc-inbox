package cli_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/hook"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
)

func TestAPostToALaneNoLiveLaneReadsTellsThePoster(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	t.Setenv("CLAUDE_CODE_SESSION_ID", "aaaa1111-root")
	t.Setenv("CCI_AGENT_ID", "")
	if _, err := run(t, "drive", "use", "d", "--root"); err != nil {
		t.Fatal(err)
	}
	for _, lane := range []string{"sv-2", "sv-3"} {
		if _, err := run(t, "post", "--lane", lane, "--kind", "state", "--text", lane+" up"); err != nil {
			t.Fatal(err)
		}
	}
	out, err := run(t, "post", "--lane", "root", "--kind", "note", "--to", "sv", "--text", "pool word")
	if err != nil || !strings.HasPrefix(out, "cci: --to sv: sv-3, sv-2 run under sv at once; this reaches sv-3\ncci: --to sv: no live session reads sv on drive d, never seen; the record is stored and waits until one subscribes\n") {
		t.Fatalf("post to a stem two running lanes share = %q, %v; want the pool named and unread warning", out, err)
	}
	if _, err := run(t, "post", "--lane", "root", "--kind", "stand-down", "--to", "sv-2", "--text", "sv-2 stands down"); err != nil {
		t.Fatal(err)
	}
	out, err = run(t, "tail", "--drive", "d", "--since", "0", "--reader", "sv-3")
	if err != nil || !strings.Contains(out, "note root>sv pool word") {
		t.Fatalf("tail --reader sv-3 = %q, %v; want the stem's mail", out, err)
	}
	if _, err := run(t, "post", "--lane", "root", "--kind", "stand-down", "--to", "sv-3", "--text", "sv-3 stands down"); err != nil {
		t.Fatal(err)
	}
	out, err = run(t, "post", "--lane", "root", "--kind", "note", "--to", "fresh", "--text", "anyone?")
	if err != nil || !strings.HasPrefix(out, "cci: --to fresh: no lane holds fresh; the first lane to register as fresh or fresh-<n> reads this\ncci: --to fresh: no live session reads fresh on drive d, never seen; the record is stored and waits until one subscribes\n") {
		t.Fatalf("post to a stem no lane ever held = %q, %v; want the poster told", out, err)
	}
	if _, err := run(t, "post", "--lane", "sv-4", "--kind", "state", "--text", "sv-4 up"); err != nil {
		t.Fatal(err)
	}
	out, err = run(t, "post", "--lane", "root", "--kind", "note", "--to", "sv", "--text", "welcome")
	if err != nil || !strings.HasPrefix(out, "cci: --to sv: no live session reads sv on drive d, never seen; the record is stored and waits until one subscribes\n#") {
		t.Fatalf("post to a stem one registered but unbound lane holds = %q, %v; want unread warning", out, err)
	}
	out, err = run(t, "tail", "--drive", "d", "--since", "0", "--reader", "sv-4")
	if err != nil || !strings.Contains(out, "note root>sv welcome") {
		t.Fatalf("tail --reader sv-4 = %q, %v; want the stem's mail", out, err)
	}
}

func TestAPostToANumberedLaneIsStoredForItsStemWhileTheStemReachesThatLane(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	if _, err := run(t, "post", "--drive", "d", "--lane", "sv-2", "--kind", "state", "--text", "sv-2 up"); err != nil {
		t.Fatal(err)
	}
	to := func(name, text string) string {
		t.Helper()
		out, err := run(t, "post", "--drive", "d", "--lane", "root", "--kind", "note", "--to", name, "--text", text, "--json")
		if err != nil {
			t.Fatal(err)
		}
		_, stored, _ := strings.Cut(out, `"to":`)
		stored, _, _ = strings.Cut(stored, "]")
		return stored + "]"
	}

	alone := to("sv-2", "first")
	if _, err := run(t, "post", "--drive", "d", "--lane", "sv-3", "--kind", "state", "--text", "sv-3 up"); err != nil {
		t.Fatal(err)
	}
	older, newer, unregistered := to("sv-2", "second"), to("sv-3", "third"), to("other-1", "fourth")

	if alone != `["sv"]` || older != `["sv-2"]` || newer != `["sv"]` || unregistered != `["other-1"]` {
		t.Fatalf("stored recipients alone %s, older %s, newer %s, unregistered %s; want sv while the stem reaches the named lane, the name otherwise", alone, older, newer, unregistered)
	}
	owned, err := run(t, "post", "--drive", "d", "--lane", "root", "--kind", "decide", "--owned-by", "sv-desk", "--to", "sv-3", "--text", "sv-desk owns sv-3", "--json")
	if err != nil || !strings.Contains(owned, `"to":["sv-3"]`) {
		t.Fatalf("an owned-by decide = %q, %v; want the owned lane kept by name", owned, err)
	}
	out, err := run(t, "tail", "--drive", "d", "--since", "0", "--reader", "sv-3")
	if err != nil || !strings.Contains(out, "note root>sv first") || !strings.Contains(out, "note root>sv third") || strings.Contains(out, "second") {
		t.Fatalf("tail --reader sv-3 = %q, %v; want the stem's mail and none sent to the running sv-2", out, err)
	}
}

func TestAReaderNamesAWriterByTheStemItHoldsAndAnOlderLaneByItsNumber(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	if _, err := run(t, "post", "--drive", "d", "--lane", "sv-2", "--kind", "state", "--text", "first word"); err != nil {
		t.Fatal(err)
	}
	alone, err := run(t, "tail", "--drive", "d", "--since", "0")
	if err != nil || !strings.Contains(alone, "state sv first word") {
		t.Fatalf("tail with sv-2 alone = %q, %v; want sv-2 named by its stem", alone, err)
	}

	if _, err := run(t, "post", "--drive", "d", "--lane", "sv-3", "--kind", "state", "--text", "second word"); err != nil {
		t.Fatal(err)
	}
	both, err := run(t, "tail", "--drive", "d", "--since", "0")
	if err != nil || !strings.Contains(both, "state sv-2 first word") || !strings.Contains(both, "state sv second word") {
		t.Fatalf("tail with sv-3 newer = %q, %v; want sv-2 by its number and sv-3 by the stem", both, err)
	}
	asJSON, err := run(t, "tail", "--drive", "d", "--since", "0", "--json")
	if err != nil || strings.Count(asJSON, `"stem":"sv"`) != 1 || !strings.Contains(asJSON, `"lane":"sv-3"`) {
		t.Fatalf("tail --json = %q, %v; want the stem on sv-3's record alone and every lane exact", asJSON, err)
	}
}

func heldPastAFinishedFallback(t *testing.T) *store.Store {
	t.Helper()
	ctx := context.Background()
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	t.Setenv("CLAUDE_CODE_SESSION_ID", "session-1")
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	for _, lane := range []string{"bugs-1", "bugs-2-opus"} {
		if _, err := run(t, "post", "--drive", "d", "--lane", lane, "--kind", "state", "--text", lane+" up"); err != nil {
			t.Fatal(err)
		}
	}
	k := store.PeerKey{Session: "session-1"}
	if err := st.BindLane(ctx, k, "d", "bugs-2", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := st.SetCursor(ctx, store.LaneCursor(k), "d", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := run(t, "post", "--drive", "d", "--lane", "root", "--kind", "stand-down", "--to", "bugs-2-opus", "--text", "bugs-2-opus stands down"); err != nil {
		t.Fatal(err)
	}
	if _, err := run(t, "post", "--drive", "d", "--lane", "root", "--kind", "stand-down", "--to", "bugs-1", "--successor", "bugs-2-opus", "--text", "bugs-1 stands down"); err != nil {
		t.Fatal(err)
	}
	if _, err := run(t, "post", "--drive", "d", "--lane", "root", "--kind", "go", "--to", "bugs", "--text", "the order for the alias"); err != nil {
		t.Fatal(err)
	}
	return st
}

func TestTailListsAnAliasOrderForTheLaneHoldingIt(t *testing.T) {
	heldPastAFinishedFallback(t)
	out, err := run(t, "tail", "--drive", "d", "--since", "0", "--reader", "bugs-2", "--to", "bugs-2")
	if err != nil || !strings.Contains(out, "the order for the alias") {
		t.Fatalf("tail --reader bugs-2 --to bugs-2 = %q, %v; want the order addressed to bugs", out, err)
	}
}

func TestLrWaitsReadReturnsAnAliasOrderForTheLaneHoldingIt(t *testing.T) {
	heldPastAFinishedFallback(t)
	out, err := run(t, "tail", "--drive", "d", "--cursor", "bugs-2-wake", "--seed", "bugs-2", "--to", "bugs-2", "--mail")
	if err != nil || !strings.Contains(out, "the order for the alias") {
		t.Fatalf("lr wait's read = %q, %v; want the order addressed to bugs", out, err)
	}
}

func TestTheHookDeliversAnAliasOrderToTheLaneHoldingIt(t *testing.T) {
	st := heldPastAFinishedFallback(t)
	var out bytes.Buffer
	window := func() (store.Window, error) { return store.Window{PID: 1}, nil }
	if err := hook.PostToolUse(context.Background(), st, hook.Payload{SessionID: "session-1", Event: "PostToolUse"}, window, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "the order for the alias") {
		t.Fatalf("hook = %q; want the order addressed to bugs", out.String())
	}
}

func TestAStemOrderTheHookShowedDoesNotWakeTheLanesStemWait(t *testing.T) {
	st := heldPastAFinishedFallback(t)
	if err := st.SetCursor(context.Background(), "bugs-2-stem-wake", "d", 0); err != nil {
		t.Fatal(err)
	}
	hookReads := func() string {
		t.Helper()
		var out bytes.Buffer
		window := func() (store.Window, error) { return store.Window{PID: 1}, nil }
		if err := hook.PostToolUse(context.Background(), st, hook.Payload{SessionID: "session-1", Event: "PostToolUse"}, window, &out); err != nil {
			t.Fatal(err)
		}
		return out.String()
	}
	stemWait := func() string {
		t.Helper()
		out, err := run(t, "tail", "--drive", "d", "--cursor", "bugs-2-stem-wake", "--seed", "bugs-2-stem-wake", "--to", "bugs", "--mail")
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	order := func(text string) {
		t.Helper()
		if _, err := run(t, "post", "--drive", "d", "--lane", "root", "--kind", "go", "--to", "bugs", "--text", text); err != nil {
			t.Fatal(err)
		}
	}
	if got := hookReads(); !strings.Contains(got, "the order for the alias") {
		t.Fatalf("hook = %q; want the order addressed to bugs", got)
	}
	if got := stemWait(); strings.Contains(got, "the order for the alias") {
		t.Fatalf("stem wait = %q; the hook already showed this order", got)
	}
	order("the hook shows this one")
	if got := hookReads(); !strings.Contains(got, "the hook shows this one") {
		t.Fatalf("hook = %q", got)
	}
	if got := stemWait(); got != "" {
		t.Fatalf("stem wait after the hook showed the order = %q; want nothing", got)
	}
	order("the wait reads this one")
	if got := stemWait(); !strings.Contains(got, "the wait reads this one") {
		t.Fatalf("stem wait = %q; want the new order", got)
	}
	if got := hookReads(); strings.Contains(got, "the wait reads this one") {
		t.Fatalf("hook redelivered what the stem wait printed: %q", got)
	}
}

const handedSuccessor = "dev-red-d12370de07-fix-case2"

var handedReaders = []struct{ lane, hears, misses string }{
	{"red-sweep-7", "the order for the stem", "the note for the successor"},
	{handedSuccessor, "the note for the successor", "the order for the stem"},
}

func handedToAnotherStem(t *testing.T) (*store.Store, map[string]store.PeerKey) {
	t.Helper()
	ctx := context.Background()
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	post := func(args ...string) string {
		t.Helper()
		out, err := run(t, append([]string{"post", "--drive", "d"}, args...)...)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	threads := map[string]store.PeerKey{"red-sweep-7": {Session: "session-7"}, handedSuccessor: {Session: "session-successor"}}
	bind := func(lane string) {
		t.Helper()
		if err := st.BindLane(ctx, threads[lane], "d", lane, time.Now()); err != nil {
			t.Fatal(err)
		}
		if _, err := st.Announce(ctx, store.Peer{Session: threads[lane].Session}); err != nil {
			t.Fatal(err)
		}
		if err := st.SetCursor(ctx, store.LaneCursor(threads[lane]), "d", 0); err != nil {
			t.Fatal(err)
		}
	}
	post("--lane", "red-sweep-5", "--kind", "state", "--text", "red-sweep-5 up")
	post("--lane", "red-sweep-7", "--kind", "state", "--text", "red-sweep-7 up")
	bind("red-sweep-7")
	post("--lane", "root", "--kind", "stand-down", "--to", "red-sweep-5", "--successor", handedSuccessor, "--text", "stand-down red-sweep-5 for "+handedSuccessor)
	bind(handedSuccessor)
	if out := post("--lane", "root", "--kind", "go", "--to", "red-sweep", "--text", "the order for the stem"); strings.HasPrefix(out, "cci:") {
		t.Fatalf("post --to red-sweep = %q; want no notice, red-sweep-7 alone holding red-sweep", out)
	}
	if _, err := run(t, "post", "--drive", "d", "--lane", "root", "--kind", "note", "--to", "red-sweep-5", "--text", "late"); err == nil || !strings.HasSuffix(err.Error(), "post to its successor "+handedSuccessor+", or to root") {
		t.Fatalf("post --to red-sweep-5 = %v; want it refused naming %s", err, handedSuccessor)
	}
	post("--lane", "root", "--kind", "note", "--to", handedSuccessor, "--text", "the note for the successor")
	post("--lane", handedSuccessor, "--kind", "state", "--text", "the successor works")
	post("--lane", "red-sweep-7", "--kind", "state", "--text", "red-sweep-7 works")
	return st, threads
}

func TestTheHookDeliversAStemOrderToTheStemsLiveLaneNotAnotherStemsSuccessor(t *testing.T) {
	st, threads := handedToAnotherStem(t)
	window := func() (store.Window, error) { return store.Window{PID: 1}, nil }
	for _, reader := range handedReaders {
		var out bytes.Buffer
		if err := hook.PostToolUse(context.Background(), st, hook.Payload{SessionID: threads[reader.lane].Session, Event: "PostToolUse"}, window, &out); err != nil {
			t.Fatal(err)
		}
		if got := out.String(); !strings.Contains(got, reader.hears) || strings.Contains(got, reader.misses) {
			t.Errorf("%s's hook = %q; want %q and not %q", reader.lane, got, reader.hears, reader.misses)
		}
	}
}

func TestTailMailReadsAStemOrderForTheStemsLiveLaneNotAnotherStemsSuccessor(t *testing.T) {
	_, threads := handedToAnotherStem(t)
	for _, reader := range handedReaders {
		t.Setenv("CLAUDE_CODE_SESSION_ID", threads[reader.lane].Session)
		out, err := run(t, "tail", "--drive", "d", "--cursor", reader.lane+"-wake", "--seed", reader.lane, "--to", reader.lane, "--mail")
		if err != nil || !strings.Contains(out, reader.hears) || strings.Contains(out, reader.misses) {
			t.Errorf("%s's tail --mail = %q, %v; want %q and not %q", reader.lane, out, err, reader.hears, reader.misses)
		}
	}
}

func TestALaneFilterReadsEveryLaneThatHeldTheAlias(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	for _, lane := range []string{"sv-2", "sv-3", "fallback-1", "other"} {
		if _, err := run(t, "post", "--drive", "d", "--lane", lane, "--kind", "state", "--text", "word from "+lane); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := run(t, "post", "--drive", "d", "--lane", "root", "--kind", "stand-down", "--to", "sv-3", "--successor", "fallback-1", "--text", "sv-3 hands over"); err != nil {
		t.Fatal(err)
	}
	for _, read := range [][]string{
		{"tail", "--drive", "d", "--since", "0", "--lane", "sv"},
		{"grep", "word", "--drive", "d", "--lane", "sv"},
		{"state", "--drive", "d", "--lane", "sv"},
		{"watch", "--drive", "d", "--since", "1h", "--lane", "sv", "--for", "1s", "--interval", "10ms"},
	} {
		out, err := run(t, read...)
		if err != nil || !strings.Contains(out, "word from sv-2") || !strings.Contains(out, "word from sv-3") || !strings.Contains(out, "word from fallback-1") || strings.Contains(out, "word from other") {
			t.Fatalf("%v = %q, %v; want every lane that held sv and no other", read, out, err)
		}
	}
	out, err := run(t, "tail", "--drive", "d", "--since", "0", "--lane", "sv-2")
	if err != nil || !strings.Contains(out, "word from sv-2") || strings.Contains(out, "word from sv-3") {
		t.Fatalf("tail --lane sv-2 = %q, %v; want that lane alone", out, err)
	}
}

func TestWhoFindsALaneByItsAlias(t *testing.T) {
	heldPastAFinishedFallback(t)
	out, err := run(t, "who", "--all", "--lane", "bugs")
	if err != nil || !strings.Contains(out, "lane=bugs-") {
		t.Fatalf("who --all --lane bugs = %q, %v; want the session bound under bugs", out, err)
	}
}

func TestALaneFilterHoldsForMailFromAnotherDrive(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	for _, post := range [][]string{
		{"--drive", "d", "--lane", "relay", "--kind", "state", "--text", "relay up"},
		{"--drive", "d", "--lane", "sv-2", "--kind", "note", "--to", "relay", "--text", "from the lane"},
		{"--drive", "scratch", "--lane", "stranger", "--kind", "note", "--to", "relay@d", "--text", "from another drive"},
	} {
		if _, err := run(t, append([]string{"post"}, post...)...); err != nil {
			t.Fatal(err)
		}
	}
	out, err := run(t, "tail", "--drive", "d", "--since", "0", "--to", "relay", "--lane", "sv")
	if err != nil || !strings.Contains(out, "from the lane") || strings.Contains(out, "from another drive") {
		t.Fatalf("tail --to relay --lane sv = %q, %v; want sv's mail and no other lane's", out, err)
	}
	out, err = run(t, "tail", "--drive", "d", "--since", "0", "--to", "relay")
	if err != nil || !strings.Contains(out, "from the lane") || !strings.Contains(out, "from another drive") {
		t.Fatalf("tail --to relay = %q, %v; want mail from either drive", out, err)
	}
}

func TestAnAliasStaysOnTheDriveWhereALaneHoldsIt(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	for _, lane := range []string{"watchdog", "loner"} {
		k := store.PeerKey{Session: "session-elsewhere", Agent: "a" + lane}
		if err := st.BindLane(ctx, k, "elsewhere", lane, time.Now()); err != nil {
			t.Fatal(err)
		}
		if _, err := st.Announce(ctx, store.Peer{Session: k.Session, Agent: k.Agent}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := run(t, "post", "--drive", "here", "--lane", "watchdog-4", "--kind", "state", "--text", "watchdog-4 up"); err != nil {
		t.Fatal(err)
	}
	out, err := run(t, "post", "--drive", "here", "--lane", "root", "--kind", "note", "--to", "watchdog", "--text", "for the lane here", "--json")
	if err != nil || !strings.Contains(out, `"to":["watchdog"]`) {
		t.Fatalf("post --to watchdog = %q, %v; want the alias kept on drive here", out, err)
	}
	out, err = run(t, "tail", "--drive", "here", "--since", "0", "--reader", "watchdog-4")
	if err != nil || !strings.Contains(out, "for the lane here") {
		t.Fatalf("tail --reader watchdog-4 = %q, %v; want the mail", out, err)
	}
	out, err = run(t, "post", "--drive", "here", "--lane", "root", "--kind", "note", "--to", "loner", "--text", "for the lane elsewhere", "--json")
	if err != nil || !strings.Contains(out, `"to":["loner@elsewhere"]`) {
		t.Fatalf("post --to loner = %q, %v; want it sent to the only drive holding loner", out, err)
	}
}
