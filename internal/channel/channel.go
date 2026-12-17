package channel

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	mcp "github.com/yasyf/cc-interact/channel"

	"github.com/yasyf/cc-inbox/internal/harness"
	"github.com/yasyf/cc-inbox/internal/hook"
	"github.com/yasyf/cc-inbox/internal/inbox"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/render"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/supervisor"
	"github.com/yasyf/cc-inbox/internal/version"
)

const (
	Plugin       = "plugin:cc-inbox:"
	Server       = "channel"
	Source       = Plugin + Server
	notifyMethod = "notifications/claude/channel"
	disconnectTo = "communicator"
	batchKind    = "batch"
	skippedKind  = "skipped"
	releaseTicks = 12
	batchBudget  = 3072
	wholeRest    = 2000
)

// Resumed is the channel flag a re-executed channel server runs with: Claude
// Code finished the MCP handshake with the binary it replaced.
const Resumed = "resumed"

// NoTools is the channel flag of the plugin's tool-less channel server, which
// no tool call ever starts; the plugin's cci server serves the tools.
const NoTools = "no-tools"

var (
	now       = time.Now
	idle      = 5 * time.Second
	beatEvery = 15 * time.Second
	interval  = time.Second

	exitSettle = 5 * time.Second

	deafAfter         = 3 * time.Minute
	reconnectsPerHour = 3

	batchWindow = 5 * time.Minute

	newerInstall = defaultNewerInstall
	execve       = syscall.Exec
)

func defaultNewerInstall() (version.Install, bool, error) {
	roots, err := version.DefaultRoots()
	if err != nil {
		return version.Install{}, false, err
	}
	return roots.NewerThan(version.String())
}

type upgrade struct{ version.Install }

func (u upgrade) Error() string {
	return "cci " + u.Version + " is installed at " + u.Path
}

const instructions = `This MCP server is cci's channel. From this session's start each record addressed to its peer: address arrives, and after it runs ` + "`cci subscribe`" + ` each record for its reader too, as a <channel source="` + Source + `" seq kind lane> tag whose body is its compact line under an ` + "`@<time>`" + ` line, ` + "`<seq> <kind> <lane> [^<re>] [x<closed>] [<repo>#<pr>] [t:<topic>] [+] <text>`" + `; act on it as on a ` + "`cci tail`" + ` line. A ` + "`+`" + ` marks text or a body the line leaves out, and the read tool prints the record whole; a record addressed to its reader carries that rest under its line when it fits 2,000 bytes, so it needs no read. A ` + "`" + batchKind + "`" + ` tag carries several records, one compact line each: the newest per lane and topic, per pull request for head, and per pull request and check for github, within about 3 KB, ending in a ` + "`+N more`" + ` line naming the cci tail that reads the rest. A ` + "`" + skippedKind + "`" + ` tag counts the records addressed to the reader from before this channel started, which the inbox tool reads; a session ` + "`cci session register`" + ` keeps gets them instead, its owner records one tag each, then the rest as one ` + "`" + batchKind + "`" + ` tag. Answer a record with the post tool's ` + "`re`" + ` or ` + "`cci post --re <seq>`" + `, and close an ask, decide, hold or blocker with ` + "`resolves`" + `, ` + "`--resolves <seq>`" + ` or the close tool; post and close default ` + "`lane`" + ` to this window's. The PostToolUse hook skips each record the channel sent, unless the session stops hearing the channel; a record's cursor moves once this session's transcript shows its tag, so a restarted channel repeats one it sent before then: skip a seq you have already handled. Outside a subscribed session the channel is silent and needs nothing from you.`

var (
	errStale    = errors.New("subscription replaced")
	errReplaced = errors.New("a newer channel server owns the window")
)

type hostedKey struct{}

// Hosted marks ctx as a channel the daemon runs for a client while daemon
// lives: the daemon's own upgrade moves it to the new release, so it never
// re-executes, and a channel the daemon ends that way never disconnected.
func Hosted(ctx, daemon context.Context) context.Context {
	return context.WithValue(ctx, hostedKey{}, daemon)
}

func hosted(ctx context.Context) bool {
	return ctx.Value(hostedKey{}) != nil
}

func stopping(ctx context.Context) bool {
	daemon, ok := ctx.Value(hostedKey{}).(context.Context)
	return ok && daemon.Err() != nil
}

// Serve answers the MCP session on in and out and streams the window's
// subscription once Claude Code reports it initialized, or at once when
// resumed; a newer install re-executes on the same stdio. It returns once a
// server that outranks it claims the window, and one serving tools that starts
// while a toolless server owns the window serves only its tools. A subscribed
// channel ending any other way than a daemon's stop posts a disconnect to the
// communicator.
func Serve(ctx context.Context, st *store.Store, window, proc store.Window, channeled, resumed bool, in io.Reader, out io.Writer, tools ...mcp.Tool) error {
	toolless := len(tools) == 0
	owner, err := st.ClaimChannel(window, proc, toolless)
	if err != nil {
		return err
	}
	srv := mcp.NewServer(mcp.ServerInfo{Name: "cci", Version: version.String(), Instructions: instructions, Resumed: resumed}, tools)
	if owner != proc {
		if toolless {
			return nil
		}
		return srv.Serve(ctx, in, out)
	}
	var started *int64
	if !resumed {
		head, err := st.MaxSeq(ctx)
		if err != nil {
			return err
		}
		started = &head
	}
	initialized := make(chan struct{})
	watch := initialized
	if resumed {
		close(initialized)
		watch = nil
	}
	requests, relay := io.Pipe()
	go func() { _ = relay.CloseWithError(untilInitialized(in, relay, watch)) }()
	streamCtx, stop := context.WithCancel(ctx)
	owns := func() error {
		owner, err := st.ClaimChannel(window, proc, toolless)
		if err != nil || owner == proc {
			return err
		}
		slog.Info("cci channel: a channel server that outranks this one owns the window", "pid", window.PID, "owner", owner.PID)
		stop()
		_ = relay.Close()
		return errReplaced
	}
	notify := func(method string, params any) error {
		if err := owns(); err != nil {
			return err
		}
		return srv.Notify(method, params)
	}
	again := []string{"channel", "--" + Resumed}
	if toolless {
		again = append(again, "--"+NoTools)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-initialized:
			beating := make(chan struct{})
			go func() {
				defer close(beating)
				beat(streamCtx, st, window, owns)
			}()
			Stream(streamCtx, st, window, channeled, started, again, notify)
			<-beating
		case <-streamCtx.Done():
		}
	}()
	err = srv.Serve(ctx, requests, out)
	stop()
	<-done
	if stopping(ctx) || owns() != nil {
		return err
	}
	return errors.Join(err, disconnected(context.WithoutCancel(ctx), st, window, owns))
}

type target struct {
	reg store.Registration
	job string
}

func (t target) registered() bool {
	return t.reg.Alias != ""
}

func (t target) repairable() bool {
	return t.registered() || t.job != ""
}

func (t target) where() string {
	if t.registered() {
		return "tmux session " + t.reg.Alias
	}
	return "background session " + t.job
}

func (t target) name() string {
	if t.registered() {
		return t.reg.Alias
	}
	return t.job
}

func (t target) up(ctx context.Context) (bool, error) {
	if t.registered() {
		return supervisor.Up(ctx, t.reg)
	}
	return supervisor.JobUp(ctx, t.job)
}

func (t target) typeLine(ctx context.Context, line string) error {
	if t.registered() {
		return supervisor.Type(ctx, t.reg, line)
	}
	return supervisor.TypeJob(ctx, t.job, line)
}

func (t target) deafText(lost string) string {
	if t.registered() {
		return fmt.Sprintf("%s, so cci types %s into %s once its turn ends, and its next channel replays from the record it last heard", lost, hook.ReconnectCommand, t.where())
	}
	return fmt.Sprintf("%s, so cci types %s into %s once its turn ends", lost, hook.ReconnectCommand, t.where())
}

func repairTarget(ctx context.Context, st *store.Store, sub store.Subscription, window store.Window) (target, error) {
	r, registered, err := registration(ctx, st, sub)
	if err != nil || registered {
		return target{reg: r}, err
	}
	job, ok, err := harness.Job(ctx, window.PID)
	if err != nil || !ok {
		return target{}, err
	}
	return target{job: job}, nil
}

func disconnected(ctx context.Context, st *store.Store, window store.Window, owns func() error) error {
	sub, ok, err := st.Subscription(ctx, window)
	if err != nil || !ok {
		return err
	}
	t, err := repairTarget(ctx, st, sub, window)
	if err != nil {
		return err
	}
	if sub.PeerOnly() {
		if !t.registered() {
			return nil
		}
		if exited(window) {
			_, err := supervisor.Launch(ctx, t.reg)
			return err
		}
		if owns() != nil {
			return nil
		}
		up, err := t.up(ctx)
		if err != nil || !up {
			return err
		}
		return t.typeLine(ctx, hook.ReconnectCommand)
	}
	lost := fmt.Sprintf("%s's cci channel disconnected: Claude Code closed it in window %d (session %s)", sub.Reader, window.PID, sub.Session)
	text := lost + fmt.Sprintf(", so records to %s reach it only through its PostToolUse hook until it reconnects with %s", sub.Reader, hook.ReconnectCommand)
	var repaired error
	if t.repairable() {
		if text, repaired = supervise(ctx, st, sub, t, window, owns, lost, text); text == "" {
			return repaired
		}
	}
	_, _, err = st.Post(ctx, store.Record{Drive: sub.Drive, Lane: sub.Reader, Kind: kinds.Disconnect, To: notified(t.reg, sub.Reader), Text: text}, 0)
	return errors.Join(repaired, err)
}

func supervise(ctx context.Context, st *store.Store, sub store.Subscription, t target, window store.Window, owns func() error, lost, unrepaired string) (string, error) {
	if exited(window) {
		if !t.registered() {
			return fmt.Sprintf("%s's Claude Code exited in window %d (session %s)", sub.Reader, window.PID, sub.Session), nil
		}
		_, err := supervisor.Launch(ctx, t.reg)
		return fmt.Sprintf("%s's Claude Code exited in window %d (session %s); cci session run starts it again in tmux session %s", sub.Reader, window.PID, sub.Session, t.reg.Alias), err
	}
	if owns() != nil {
		return "", nil
	}
	up, err := t.up(ctx)
	if err != nil || !up {
		return unrepaired, err
	}
	_, open, err := openDisconnect(ctx, st, sub)
	if err != nil || open {
		return "", err
	}
	if spent, err := reconnectsSpent(ctx, st, sub); err != nil || spent {
		if err != nil {
			return unrepaired, err
		}
		return lost + fmt.Sprintf("; cci typed no reconnect, since it types at most %d an hour into %s", reconnectsPerHour, t.where()), nil
	}
	if err := t.typeLine(ctx, hook.ReconnectCommand); err != nil {
		return unrepaired, err
	}
	return fmt.Sprintf("%s while it runs on, so cci typed %s into %s", lost, hook.ReconnectCommand, t.where()), nil
}

func exited(w store.Window) bool {
	for settled := time.Now().Add(exitSettle); (harness.Procs{}).Alive(w.PID, w.Started); time.Sleep(interval) {
		if time.Now().After(settled) {
			return false
		}
	}
	return true
}

func registration(ctx context.Context, st *store.Store, sub store.Subscription) (store.Registration, bool, error) {
	if sub.Alias == "" {
		return store.Registration{}, false, nil
	}
	return st.Registration(ctx, sub.Alias)
}

func notified(r store.Registration, reader string) []string {
	if len(r.Notify) > 0 {
		return r.Notify
	}
	to := make([]string, 0, 2)
	for _, lane := range []string{disconnectTo, "root"} {
		if !store.SameLane(lane, reader) {
			to = append(to, lane)
		}
	}
	return to
}

func openDisconnect(ctx context.Context, st *store.Store, sub store.Subscription) (int64, bool, error) {
	last, err := st.Query(ctx, store.Filter{Drive: sub.Drive, Kinds: []kinds.Kind{kinds.Disconnect}, Lanes: []string{sub.Reader}, Descending: true, Limit: 1})
	if err != nil || len(last) == 0 {
		return 0, false, err
	}
	open, err := st.OpenAmong(ctx, sub.Drive, []int64{last[0].Seq})
	return last[0].Seq, len(open) > 0, err
}

func deafened(ctx context.Context, st *store.Store, window store.Window, t tag, atRest bool) (target, bool, error) {
	sub, ok, err := st.Subscription(ctx, window)
	if err != nil || !ok {
		return target{}, false, err
	}
	heard, _, err := st.Cursor(ctx, sub.Cursor, sub.Drive)
	if err != nil {
		return target{}, false, err
	}
	if err := st.MoveCursors(ctx, []store.CursorMove{{Name: sub.SentCursor(), Drive: sub.Drive, Seq: heard, Exact: true}}); err != nil {
		return target{}, false, err
	}
	floor, _, err := st.Cursor(ctx, sub.FloorCursor(), sub.Drive)
	if err != nil {
		return target{}, false, err
	}
	if err := inbox.Rewind(ctx, st, store.LaneCursor(store.PeerKey{Session: sub.Session}), sub.Drive, max(heard, floor)); err != nil {
		return target{}, false, err
	}
	if sub.PeerOnly() {
		tgt, err := repairTarget(ctx, st, sub, window)
		if err != nil || !tgt.registered() {
			return target{}, false, err
		}
		up, err := tgt.up(ctx)
		return tgt, up && err == nil, err
	}
	if _, open, err := openDisconnect(ctx, st, sub); err != nil || open {
		return target{}, false, err
	}
	tgt, err := repairTarget(ctx, st, sub, window)
	if err != nil {
		return target{}, false, err
	}
	lost := fmt.Sprintf("%s stopped hearing its cci channel in window %d (session %s): #%d is not in its transcript after two requests that began after the channel sent it, the later one %s after", sub.Reader, window.PID, sub.Session, t.seq, deafAfter)
	if atRest {
		lost = fmt.Sprintf("%s stopped hearing its cci channel in window %d (session %s): #%d is not in its transcript %s after the channel sent it while the session sits idle at a turn end", sub.Reader, window.PID, sub.Session, t.seq, deafAfter)
	}
	text := lost + fmt.Sprintf(", so records to %s reach it only through its PostToolUse hook until it reconnects with %s", sub.Reader, hook.ReconnectCommand)
	owe := false
	var checked error
	if tgt.repairable() {
		up, err := tgt.up(ctx)
		spent, counted := reconnectsSpent(ctx, st, sub)
		checked = errors.Join(err, counted)
		switch {
		case up && spent:
			text = lost + fmt.Sprintf("; cci typed no reconnect, since it types at most %d an hour into %s", reconnectsPerHour, tgt.where())
		case up:
			owe = true
			text = tgt.deafText(lost)
		}
	}
	_, _, err = st.Post(ctx, store.Record{Drive: sub.Drive, Lane: sub.Reader, Kind: kinds.Disconnect, To: notified(tgt.reg, sub.Reader), Text: text}, 0)
	return tgt, owe && err == nil, errors.Join(checked, err)
}

func reconnectsSpent(ctx context.Context, st *store.Store, sub store.Subscription) (bool, error) {
	recent, err := st.Query(ctx, store.Filter{Drive: sub.Drive, Kinds: []kinds.Kind{kinds.Disconnect}, Lanes: []string{sub.Reader}, Since: st.Now().Add(-time.Hour), IncludeExpired: true})
	return len(recent) >= reconnectsPerHour, err
}

func reconnected(ctx context.Context, st *store.Store, window store.Window) error {
	sub, ok, err := st.Subscription(ctx, window)
	if err != nil || !ok || sub.PeerOnly() {
		return err
	}
	last, open, err := openDisconnect(ctx, st, sub)
	if err != nil || !open {
		return err
	}
	r, _, err := registration(ctx, st, sub)
	if err != nil {
		return err
	}
	_, _, err = st.Post(ctx, store.Record{
		Drive: sub.Drive, Lane: sub.Reader, Kind: kinds.Recovered, To: notified(r, sub.Reader), Resolves: last,
		Text: fmt.Sprintf("%s hears its cci channel again in window %d (session %s)", sub.Reader, window.PID, sub.Session),
	}, 0)
	return err
}

func untilInitialized(in io.Reader, out io.Writer, initialized chan<- struct{}) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		if initialized != nil {
			var msg struct {
				Method string `json:"method"`
			}
			if json.Unmarshal(sc.Bytes(), &msg) == nil && msg.Method == "notifications/initialized" {
				close(initialized)
				initialized = nil
			}
		}
		if _, err := out.Write(append(sc.Bytes(), '\n')); err != nil {
			return err
		}
	}
	return sc.Err()
}

func beat(ctx context.Context, st *store.Store, window store.Window, owns func() error) {
	for ctx.Err() == nil {
		err := owns()
		if err == nil {
			err = st.BeatChannel(window)
		}
		if err != nil && ctx.Err() == nil {
			slog.Warn("cci channel: beat", "pid", window.PID, "err", err)
		}
		sleep(ctx, beatEvery)
	}
}

// Stream delivers window's subscription through notify until ctx ends, moving
// each cursor only as the session's transcript shows the tags it sent. A tag
// the transcript lacks once Claude Code answered two requests built after the
// send posts a disconnect and, for a registered session, types its reconnect;
// the next tag the session hears resolves that disconnect. A new channel
// passes the head it started at as started and begins live, or, for a
// registered session, replays from its cursor; a resumed one passes nil and
// keeps its predecessor's position. A newer install re-executes it with again
// as its arguments.
func Stream(ctx context.Context, st *store.Store, window store.Window, channeled bool, started *int64, again []string, notify func(method string, params any) error) {
	var l *ledger
	var live *store.Subscription
	for tick := 1; ctx.Err() == nil; tick++ {
		sub, ok, err := st.Subscription(ctx, window)
		switch {
		case err == nil && ok:
			if l == nil || l.session != sub.Session {
				l, err = newLedger(ctx, st, sub)
			}
			if err == nil {
				err = l.listen(ctx, func(ctx context.Context) error {
					if live == nil && started == nil {
						live = &sub
					}
					if live == nil || live.Session != sub.Session || live.Drive != sub.Drive || live.Cursor != sub.Cursor {
						var head int64
						if started != nil {
							head = *started
						}
						if err := startLive(ctx, st, sub, channeled, head, l, notify); err != nil {
							return err
						}
						started, live = nil, &sub
					}
					return follow(ctx, st, sub, channeled, l, notify)
				})
			}
		case err == nil && tick%releaseTicks == 0 && !hosted(ctx):
			err = newerRelease()
		}
		var newer upgrade
		if errors.As(err, &newer) {
			err = execve(newer.Path, append([]string{newer.Path}, again...), os.Environ())
		}
		if err != nil && ctx.Err() == nil {
			slog.Warn("cci channel", "pid", window.PID, "err", err)
		}
		sleep(ctx, idle)
	}
}

func startLive(ctx context.Context, st *store.Store, sub store.Subscription, channeled bool, started int64, l *ledger, notify func(string, any) error) error {
	from, err := l.position(ctx, sub.Cursor, sub.Drive)
	if err != nil {
		return err
	}
	head := max(started, sub.Head)
	if sub.Alias != "" {
		return replay(ctx, st, sub, channeled, from, head, l, notify)
	}
	n, err := st.Count(ctx, store.Filter{Drive: sub.Drive, Addressed: sub.Reader, Peer: sub.Session, Mute: sub.Batch, After: from, Before: head + 1})
	if err != nil {
		return err
	}
	since := from
	moves := []store.CursorMove{{Name: sub.Cursor, Drive: sub.Drive, Seq: head}}
	if len(sub.Batch) > 0 {
		held := sub.BatchFilter()
		if held.After, err = l.position(ctx, sub.BatchCursor(), sub.Drive); err != nil {
			return err
		}
		held.Before = head + 1
		pending, err := st.Count(ctx, held)
		if err != nil {
			return err
		}
		n, since = n+pending, min(since, held.After)
		moves = append(moves, store.CursorMove{Name: sub.BatchCursor(), Drive: sub.Drive, Seq: head})
	}
	if channeled {
		if err := st.MoveCursors(ctx, []store.CursorMove{{Name: sub.FloorCursor(), Drive: sub.Drive, Seq: max(from, head), Exact: true}}); err != nil {
			return err
		}
	}
	if n == 0 {
		return l.pass(ctx, moves...)
	}
	text := fmt.Sprintf("%d records addressed to %s, #%d through #%d, came before this channel started and were not replayed; the inbox tool reads them, as does cci tail --reader %s --since %d", n, cmp.Or(sub.Reader, store.PeerAddress(sub.Session)), since+1, head, sub.Reader, since)
	l.owe(tag{kind: skippedKind, seq: head}, moves...)
	return notify(notifyMethod, map[string]any{"content": text, "meta": map[string]string{"seq": strconv.FormatInt(head, 10), "kind": skippedKind}})
}

func replay(ctx context.Context, st *store.Store, sub store.Subscription, channeled bool, from, head int64, l *ledger, notify func(string, any) error) error {
	if channeled {
		if err := st.MoveCursors(ctx, []store.CursorMove{{Name: sub.FloorCursor(), Drive: sub.Drive, Seq: from, Exact: true}}); err != nil {
			return err
		}
	}
	f := sub.Filter()
	f.After, f.Before = from, head+1
	missed, err := st.Query(ctx, f)
	if err != nil {
		return err
	}
	mail, shared, err := hookMail(ctx, st, sub, channeled)
	if err != nil {
		return err
	}
	if shared {
		seen, _, err := st.Cursor(ctx, mail.cursor, mail.filter.Drive)
		if err != nil {
			return err
		}
		hooked := mail.filter
		hooked.After, hooked.Before = from, min(seen, head)+1
		delivered, err := st.Query(ctx, hooked)
		if err != nil {
			return err
		}
		missed = slices.DeleteFunc(missed, func(r store.Record) bool {
			_, found := slices.BinarySearchFunc(delivered, r.Seq, func(d store.Record, seq int64) int { return cmp.Compare(d.Seq, seq) })
			return found
		})
	}
	through := store.CursorMove{Name: sub.Cursor, Drive: sub.Drive, Seq: head}
	if len(missed) == 0 {
		return l.pass(ctx, through)
	}
	owner := slices.DeleteFunc(slices.Clone(missed), func(r store.Record) bool { return r.Kind != kinds.Owner })
	rest := slices.DeleteFunc(missed, func(r store.Record) bool { return r.Kind == kinds.Owner })
	for i, r := range owner {
		content, err := tagContent((&render.Wire{Now: st.Now()}).Line(r, 0), r, sub, st.Self())
		if err != nil {
			return err
		}
		var moves []store.CursorMove
		if i == len(owner)-1 && len(rest) == 0 {
			moves = append(moves, through)
		}
		l.owe(tag{kind: string(r.Kind), seq: r.Seq}, moves...)
		if err := notify(notifyMethod, map[string]any{"content": content, "meta": tagMeta(r)}); err != nil {
			return err
		}
		if err := l.delivered(ctx, sub, r.Seq); err != nil {
			return err
		}
	}
	if len(rest) == 0 {
		return nil
	}
	last := rest[len(rest)-1].Seq
	content := batchContent(rest, st.Now(), func(more int, since int64) string {
		return fmt.Sprintf("+%d more; cci tail --reader %s --since %d reads them", more, sub.Reader, since)
	})
	l.owe(tag{kind: batchKind, seq: last}, through)
	return notify(notifyMethod, map[string]any{"content": content, "meta": map[string]string{"seq": strconv.FormatInt(last, 10), "kind": batchKind}})
}

type batch struct {
	st     *store.Store
	sent   *ledger
	filter store.Filter
	cursor string
	notify func(string, any) error
	tick   *time.Ticker
	mu     sync.Mutex
}

func (b *batch) run(ctx context.Context, stop context.CancelFunc) error {
	if len(b.filter.Kinds) == 0 {
		return nil
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-b.tick.C:
			if err := b.flush(ctx); err != nil && ctx.Err() == nil {
				stop()
				return err
			}
		}
	}
}

func (b *batch) flush(ctx context.Context) error {
	if len(b.filter.Kinds) == 0 {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	f := b.filter
	var err error
	if f.After, err = b.sent.position(ctx, b.cursor, f.Drive); err != nil {
		return err
	}
	head, err := b.st.MaxSeq(ctx)
	if err != nil {
		return err
	}
	f.Before = head + 1
	records, err := b.st.Query(ctx, f)
	if err != nil {
		return err
	}
	if len(records) == 0 {
		if head <= f.After {
			return nil
		}
		return b.sent.pass(ctx, store.CursorMove{Name: b.cursor, Drive: f.Drive, Seq: head})
	}
	names := make([]string, len(f.Kinds))
	for j, k := range f.Kinds {
		names[j] = string(k)
	}
	content := batchContent(records, b.st.Now(), func(more int, since int64) string {
		return fmt.Sprintf("+%d more; cci tail --to %s --claimed --kind %s --since %d reads them", more, f.Addressed, strings.Join(names, ","), since)
	})
	last := records[len(records)-1].Seq
	b.sent.owe(tag{kind: batchKind, seq: last}, store.CursorMove{Name: b.cursor, Drive: f.Drive, Seq: last})
	if err := b.notify(notifyMethod, map[string]any{"content": content, "meta": map[string]string{"seq": strconv.FormatInt(last, 10), "kind": batchKind}}); err != nil {
		return err
	}
	b.tick.Reset(batchWindow)
	return nil
}

func batchContent(records []store.Record, now time.Time, rest func(more int, since int64) string) string {
	kept := newest(records)
	wire := render.Wire{Now: now}
	var content strings.Builder
	budget := render.NewBudget(&content, batchBudget)
	for i, r := range kept {
		line := r
		line.To = nil
		if !budget.Line(render.WithBody(wire.Line(line, 0), r)) {
			budget.Trailer(rest(len(kept)-i, kept[i].Seq-1))
			break
		}
	}
	return strings.TrimSuffix(content.String(), "\n")
}

func newest(records []store.Record) []store.Record {
	seen := map[supersede]bool{}
	var kept []store.Record
	for _, r := range slices.Backward(records) {
		keys := supersedes(r)
		if len(keys) > 0 && !slices.ContainsFunc(keys, func(k supersede) bool { return !seen[k] }) {
			continue
		}
		for _, k := range keys {
			seen[k] = true
		}
		kept = append(kept, r)
	}
	slices.Reverse(kept)
	return kept
}

type supersede struct {
	kind                       kinds.Kind
	lane, topic, commit, about string
	pr                         store.PR
}

func supersedes(r store.Record) []supersede {
	if r.Kind == kinds.Github {
		key := supersede{kind: r.Kind, lane: r.Lane, topic: r.Topic, about: cmp.Or(r.Fields.Attrs["check"], r.Fields.Attrs["reviewer"])}
		if len(r.Refs.PRs) == 0 {
			key.commit = r.Fields.Commit
			return []supersede{key}
		}
		keys := make([]supersede, len(r.Refs.PRs))
		for i, pr := range r.Refs.PRs {
			keys[i] = key
			keys[i].pr = pr
		}
		return keys
	}
	if r.Kind == kinds.Head && len(r.Refs.PRs) > 0 {
		keys := make([]supersede, len(r.Refs.PRs))
		for i, pr := range r.Refs.PRs {
			keys[i] = supersede{kind: r.Kind, pr: pr}
		}
		return keys
	}
	if r.Topic == "" {
		return nil
	}
	return []supersede{{kind: r.Kind, lane: r.Lane, topic: r.Topic}}
}

func follow(ctx context.Context, st *store.Store, sub store.Subscription, channeled bool, l *ledger, notify func(string, any) error) error {
	mail, shared, err := hookMail(ctx, st, sub, channeled)
	f := sub.Filter()
	if err == nil {
		f.After, err = l.position(ctx, sub.Cursor, sub.Drive)
	}
	if ctx.Err() != nil {
		return nil
	}
	if err != nil {
		return err
	}
	watchCtx, stop := context.WithCancel(ctx)
	defer stop()
	changed := make(chan error, 1)
	go func() { changed <- untilChanged(watchCtx, st, sub, stop) }()
	held := &batch{st: st, sent: l, filter: sub.BatchFilter(), cursor: sub.BatchCursor(), notify: notify, tick: time.NewTicker(batchWindow)}
	defer held.tick.Stop()
	batched := make(chan error, 1)
	go func() { batched <- held.run(watchCtx, stop) }()
	err = inbox.Watch(watchCtx, st, inbox.WatchOptions{Filter: f, Positioned: true, Interval: interval, Compact: true}, func(r store.Record, line string) error {
		now, ok, err := st.Subscription(watchCtx, sub.Window)
		if err != nil {
			return err
		}
		if !ok || !reflect.DeepEqual(now, sub) {
			return errStale
		}
		var seen int64
		if shared {
			b, ok, err := st.Binding(watchCtx, mail.key)
			if err != nil {
				return err
			}
			if !ok || b != mail.binding {
				return errStale
			}
			if seen, _, err = st.Cursor(watchCtx, mail.cursor, mail.filter.Drive); err != nil {
				return err
			}
			if r.Seq <= seen {
				delivered, err := mail.has(watchCtx, st, r)
				if err != nil {
					return err
				}
				if delivered {
					return l.pass(watchCtx, store.CursorMove{Name: sub.Cursor, Drive: sub.Drive, Seq: r.Seq})
				}
			}
		}
		if err := held.flush(watchCtx); err != nil {
			if watchCtx.Err() != nil {
				return errStale
			}
			return err
		}
		wire := render.Wire{Now: st.Now()}
		content, err := tagContent(wire.Headed(r.At, line), r, sub, st.Self())
		if err != nil {
			return err
		}
		moves := []store.CursorMove{{Name: sub.Cursor, Drive: sub.Drive, Seq: r.Seq}}
		if shared && seen >= mail.start {
			moves = append(moves, store.CursorMove{Name: mail.cursor, Drive: mail.filter.Drive, Seq: r.Seq})
		}
		l.owe(tag{kind: string(r.Kind), seq: r.Seq}, moves...)
		if err := notify(notifyMethod, map[string]any{"content": content, "meta": tagMeta(r)}); err != nil {
			return err
		}
		return l.delivered(watchCtx, sub, r.Seq)
	})
	if errors.Is(err, errStale) || watchCtx.Err() != nil {
		err = nil
	}
	stop()
	return errors.Join(err, <-changed, <-batched)
}

func tagMeta(r store.Record) map[string]string {
	meta := map[string]string{"seq": strconv.FormatInt(r.Seq, 10), "kind": string(r.Kind), "lane": r.Lane}
	if r.ID != "" {
		meta["id"] = r.ID
	}
	return meta
}

func tagContent(line string, r store.Record, sub store.Subscription, self string) (string, error) {
	f := sub.Filter()
	addressed := slices.ContainsFunc(r.To, func(to string) bool {
		if f.AddressesPeer(self, to) {
			return true
		}
		if sub.Reader == "" {
			return false
		}
		name, drive, _ := strings.Cut(to, "@")
		return (drive == "" || drive == r.Drive) && store.SameLane(name, sub.Reader)
	})
	if !addressed {
		return render.WithBody(line, r), nil
	}
	rest, err := inbox.ShownBody(r)
	if err != nil || len(rest) == 0 || len(rest) > wholeRest {
		return render.WithBody(line, r), err
	}
	return line + "\n" + strings.TrimRight(string(rest), "\n"), nil
}

type laneMail struct {
	key     store.PeerKey
	binding store.Binding
	cursor  string
	filter  store.Filter
	start   int64
}

func hookMail(ctx context.Context, st *store.Store, sub store.Subscription, channeled bool) (laneMail, bool, error) {
	if !channeled {
		return laneMail{}, false, nil
	}
	k := store.PeerKey{Session: sub.Session}
	b, ok, err := st.Binding(ctx, k)
	if err != nil || !ok || b.Lane == "" || b.Drive != sub.Drive || !store.SameLane(b.Lane, sub.Reader) {
		return laneMail{}, false, err
	}
	start, _, err := st.Cursor(ctx, sub.Cursor, sub.Drive)
	if err != nil {
		return laneMail{}, false, err
	}
	return laneMail{key: k, binding: b, cursor: store.LaneCursor(k), filter: store.LaneMail(k, b), start: start}, true, nil
}

func (m laneMail) has(ctx context.Context, st *store.Store, r store.Record) (bool, error) {
	if r.Kind.Opens() && r.Tracked() {
		open, err := st.OpenAmong(ctx, r.Drive, []int64{r.Seq})
		if err != nil || len(open) == 0 {
			return false, err
		}
	}
	f := m.filter
	f.After, f.Before = r.Seq-1, r.Seq+1
	n, err := st.Count(ctx, f)
	return n > 0, err
}

func untilChanged(ctx context.Context, st *store.Store, sub store.Subscription, stop context.CancelFunc) error {
	var seen store.SubscriptionStamp
	for tick := 1; sleep(ctx, idle); tick++ {
		stamp, err := st.SubscriptionStamp(sub.Window)
		if err == nil && stamp != seen {
			seen = stamp
			var now store.Subscription
			var ok bool
			now, ok, err = st.Subscription(ctx, sub.Window)
			if err == nil && (!ok || !reflect.DeepEqual(now, sub)) {
				stop()
				return nil
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			stop()
			return err
		}
		if tick%releaseTicks == 0 && !hosted(ctx) {
			if err := newerRelease(); err != nil {
				stop()
				return err
			}
		}
	}
	return nil
}

func newerRelease() error {
	newer, found, err := newerInstall()
	if err != nil || !found {
		return err
	}
	return upgrade{newer}
}

func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
