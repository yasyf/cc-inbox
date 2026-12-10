package channel

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/yasyf/cc-inbox/internal/harness"
	"github.com/yasyf/cc-inbox/internal/hook"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/supervisor"
)

var (
	transcriptOf = harness.Transcript
	tagOpening   = regexp.MustCompile(`^<channel source="` + regexp.QuoteMeta(Plugin) + `[^"]*"([^>]*)>`)
	tagAttribute = regexp.MustCompile(`([a-z]+)="([^"]*)"`)
)

type tag struct {
	kind string
	seq  int64
}

type owed struct {
	tag     tag
	moves   []store.CursorMove
	sent    time.Time
	answers int
	heard   bool
}

type ledger struct {
	st      *store.Store
	session string
	window  store.Window
	path    string
	read    int64
	asked   time.Time
	request string
	ended   time.Time
	retype  *store.Registration
	mu      sync.Mutex
	owed    []owed
	sent    map[string]int64
	heard   bool
	deaf    bool
}

const tailInspect = 64 << 10

func newLedger(ctx context.Context, st *store.Store, sub store.Subscription) (*ledger, error) {
	path, err := transcriptOf(ctx, sub.Session)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("stat the session's transcript: %w", err)
	}
	return &ledger{
		st:      st,
		session: sub.Session,
		window:  sub.Window,
		path:    path,
		read:    info.Size(),
		ended:   lastEnded(path, info.Size(), now()),
		sent:    map[string]int64{},
	}, nil
}

func lastEnded(path string, size int64, at time.Time) time.Time {
	if size == 0 {
		return time.Time{}
	}
	f, err := os.Open(path) //nolint:gosec // G304: path is the session's transcript under the Claude config dir.
	if err != nil {
		return time.Time{}
	}
	defer func() { _ = f.Close() }()
	start := max(int64(0), size-tailInspect)
	if start > 0 {
		if _, err := f.Seek(start, io.SeekStart); err != nil {
			return time.Time{}
		}
	}
	r := bufio.NewReader(io.LimitReader(f, size-start))
	if start > 0 {
		if _, err := r.ReadBytes('\n'); err != nil {
			return time.Time{}
		}
	}
	var ended time.Time
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 {
			if e, ok := transcriptEvent(line); ok {
				switch {
				case e.Type == "user", e.Type == "assistant" && e.RequestID != "":
					ended = time.Time{}
				case isTurnEnd(e):
					ended = at
				}
			}
		}
		if err != nil {
			return ended
		}
	}
}

func (l *ledger) listen(ctx context.Context, fn func(context.Context) error) error {
	f, err := os.Open(l.path)
	if err != nil {
		return fmt.Errorf("open the session's transcript: %w", err)
	}
	defer func() { _ = f.Close() }()
	if _, err := f.Seek(l.read, io.SeekStart); err != nil {
		return fmt.Errorf("seek the session's transcript: %w", err)
	}
	listening, stop := context.WithCancel(ctx)
	defer stop()
	heard := make(chan error, 1)
	go func() {
		err := l.hearAll(listening, f)
		stop()
		heard <- err
	}()
	err = fn(listening)
	stop()
	return errors.Join(err, <-heard)
}

func (l *ledger) hearAll(ctx context.Context, transcript io.Reader) error {
	r := bufio.NewReader(transcript)
	var line []byte
	for {
		chunk, err := r.ReadBytes('\n')
		line = append(line, chunk...)
		switch {
		case err == nil:
			l.read += int64(len(line))
			l.hear(ctx, line)
			line = line[:0]
		case !errors.Is(err, io.EOF):
			return fmt.Errorf("read the session's transcript: %w", err)
		case ctx.Err() != nil:
			return nil
		default:
			l.rest(ctx)
			sleep(ctx, interval)
		}
	}
}

type event struct {
	Type                  string    `json:"type"`
	Subtype               string    `json:"subtype"`
	IsSidechain           bool      `json:"isSidechain"`
	PreventedContinuation bool      `json:"preventedContinuation"`
	Timestamp             time.Time `json:"timestamp"`
	RequestID             string    `json:"requestId"`
	Message               struct {
		Content json.RawMessage `json:"content"`
	} `json:"message"`
	Attachment struct {
		Type   string          `json:"type"`
		Prompt json.RawMessage `json:"prompt"`
	} `json:"attachment"`
}

func isTurnEnd(e event) bool {
	return e.Type == "system" && ((e.Subtype == "stop_hook_summary" && !e.PreventedContinuation) || e.Subtype == "turn_duration")
}

func transcriptEvent(line []byte) (event, bool) {
	var e event
	return e, json.Unmarshal(line, &e) == nil && !e.IsSidechain
}

func (e event) tag() (tag, bool) {
	var prompt json.RawMessage
	switch {
	case e.Type == "user":
		prompt = e.Message.Content
	case e.Type == "attachment" && e.Attachment.Type == "queued_command":
		prompt = e.Attachment.Prompt
	default:
		return tag{}, false
	}
	return openingTag(promptText(prompt))
}

func (l *ledger) hear(ctx context.Context, line []byte) {
	e, ok := transcriptEvent(line)
	if !ok {
		return
	}
	if t, ok := e.tag(); ok {
		if err := l.receive(ctx, t); err != nil {
			slog.Warn("cci channel: move the cursors of a heard tag", "seq", t.seq, "err", err)
		}
	}
	switch {
	case e.Type == "user":
		l.asked, l.ended = e.Timestamp, time.Time{}
	case isTurnEnd(e):
		l.ended = now()
	case e.Type == "assistant" && e.RequestID != "" && e.RequestID != l.request:
		l.request, l.ended = e.RequestID, time.Time{}
		if l.asked.IsZero() {
			return
		}
		t, lost := l.answered(l.asked)
		l.asked = time.Time{}
		if !lost {
			return
		}
		l.markDeaf(ctx, t, false)
	}
}

func (l *ledger) markDeaf(ctx context.Context, t tag, atRest bool) {
	r, owe, err := deafened(ctx, l.st, l.window, t, atRest)
	if err != nil {
		slog.Warn("cci channel: tell the session's notify lanes it stopped hearing", "seq", t.seq, "err", err)
	}
	if owe {
		l.retype = &r
	}
}

func (l *ledger) rest(ctx context.Context) {
	at := now()
	if l.ended.IsZero() || at.Sub(l.ended) < idle {
		return
	}
	if t, lost := l.idleDeaf(at); lost {
		l.markDeaf(ctx, t, true)
	}
	if l.retype == nil {
		return
	}
	r := *l.retype
	l.retype = nil
	if err := supervisor.Type(ctx, r, hook.ReconnectCommand); err != nil {
		slog.Warn("cci channel: type the reconnect at the session's turn end", "alias", r.Alias, "err", err)
	}
}

func openingTag(text string) (tag, bool) {
	opening := tagOpening.FindStringSubmatch(text)
	if opening == nil {
		return tag{}, false
	}
	attrs := map[string]string{}
	for _, a := range tagAttribute.FindAllStringSubmatch(opening[1], -1) {
		attrs[a[1]] = a[2]
	}
	seq, err := strconv.ParseInt(attrs["seq"], 10, 64)
	if err != nil || attrs["kind"] == "" {
		return tag{}, false
	}
	return tag{kind: attrs["kind"], seq: seq}, true
}

func promptText(raw json.RawMessage) string {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return text
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &blocks) != nil || len(blocks) == 0 || blocks[0].Type != "text" {
		return ""
	}
	return blocks[0].Text
}

func (l *ledger) position(ctx context.Context, name, drive string) (int64, error) {
	stored, _, err := l.st.Cursor(ctx, name, drive)
	l.mu.Lock()
	defer l.mu.Unlock()
	return max(stored, l.sent[name]), err
}

func (l *ledger) owe(t tag, moves ...store.CursorMove) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.note(moves)
	l.owed = append(l.owed, owed{tag: t, moves: moves, sent: now()})
}

func (l *ledger) delivered(ctx context.Context, sub store.Subscription, seq int64) error {
	l.mu.Lock()
	deaf := l.deaf
	l.mu.Unlock()
	if deaf {
		return nil
	}
	return l.st.MoveCursors(ctx, []store.CursorMove{{Name: sub.SentCursor(), Drive: sub.Drive, Seq: seq}})
}

func (l *ledger) pass(ctx context.Context, moves ...store.CursorMove) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.note(moves)
	l.owed = append(l.owed, owed{moves: moves, heard: true})
	return l.settle(ctx)
}

func (l *ledger) receive(ctx context.Context, t tag) error {
	l.mu.Lock()
	i := slices.IndexFunc(l.owed, func(o owed) bool { return o.tag == t && !o.heard })
	if i < 0 {
		l.mu.Unlock()
		return nil
	}
	l.owed[i].heard = true
	regained := !l.heard || l.deaf
	l.heard, l.deaf = true, false
	if regained {
		l.retype = nil
	}
	err := l.settle(ctx)
	l.mu.Unlock()
	if regained {
		err = errors.Join(err, reconnected(context.WithoutCancel(ctx), l.st, l.window))
	}
	return err
}

func (l *ledger) answered(asked time.Time) (tag, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	lost := -1
	for i := range l.owed {
		if o := &l.owed[i]; !o.heard && o.sent.Before(asked) {
			if o.answers++; o.answers >= 2 && asked.Sub(o.sent) >= deafAfter && lost < 0 {
				lost = i
			}
		}
	}
	if l.deaf || lost < 0 {
		return tag{}, false
	}
	l.deaf = true
	return l.owed[lost].tag, true
}

func (l *ledger) idleDeaf(at time.Time) (tag, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.deaf {
		return tag{}, false
	}
	for i := range l.owed {
		if o := &l.owed[i]; !o.heard && at.Sub(o.sent) >= deafAfter {
			l.deaf = true
			return o.tag, true
		}
	}
	return tag{}, false
}

func (l *ledger) note(moves []store.CursorMove) {
	for _, m := range moves {
		l.sent[m.Name] = max(l.sent[m.Name], m.Seq)
	}
}

func (l *ledger) settle(ctx context.Context) error {
	n := 0
	var moves []store.CursorMove
	for ; n < len(l.owed) && l.owed[n].heard; n++ {
		moves = append(moves, l.owed[n].moves...)
	}
	if err := l.st.MoveCursors(context.WithoutCancel(ctx), moves); err != nil {
		return err
	}
	l.owed = l.owed[n:]
	return nil
}
