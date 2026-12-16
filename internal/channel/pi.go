package channel

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/yasyf/cc-interact/delivery"

	"github.com/yasyf/cc-inbox/internal/inbox"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/render"
	"github.com/yasyf/cc-inbox/internal/store"
)

const piWaitSubInterval = 100 * time.Millisecond

func ServePi(ctx context.Context, st *store.Store, window, proc store.Window, sink *delivery.PiChannelSink, in io.Reader) error {
	owner, err := st.ClaimChannel(window, proc, true)
	if err != nil {
		return err
	}
	if owner != proc {
		return nil
	}
	head, err := st.MaxSeq(ctx)
	if err != nil {
		return err
	}
	started := &head
	streamCtx, stop := context.WithCancel(ctx)
	defer stop()
	owns := func() error {
		owner, err := st.ClaimChannel(window, proc, true)
		if err != nil || owner == proc {
			return err
		}
		stop()
		return errReplaced
	}
	if in != nil {
		go func() {
			_, _ = io.Copy(io.Discard, in)
			stop()
		}()
	}
	beating := make(chan struct{})
	go func() {
		defer close(beating)
		beat(streamCtx, st, window, owns)
	}()
	StreamPi(streamCtx, st, window, started, owns, sink)
	<-beating
	return nil
}

func StreamPi(ctx context.Context, st *store.Store, window store.Window, started *int64, owns func() error, sink *delivery.PiChannelSink) {
	var live *store.Subscription
	for ctx.Err() == nil {
		sub, ok, err := st.Subscription(ctx, window)
		if err == nil && ok {
			if live == nil || live.Session != sub.Session || live.Drive != sub.Drive || live.Cursor != sub.Cursor {
				var head int64
				if started != nil {
					head = *started
				}
				err = startLivePi(ctx, st, sub, head, owns, sink)
				if err == nil {
					started, live = nil, &sub
				}
			}
			if err == nil {
				err = followPi(ctx, st, sub, owns, sink)
			}
		}
		if errors.Is(err, errReplaced) {
			return
		}
		if err != nil && ctx.Err() == nil {
			slog.Warn("cci channel pi", "pid", window.PID, "err", err)
		}
		delay := idle
		if !ok && live == nil {
			delay = piWaitSubInterval
		}
		sleep(ctx, delay)
	}
}

func startLivePi(ctx context.Context, st *store.Store, sub store.Subscription, started int64, owns func() error, sink *delivery.PiChannelSink) error {
	from, _, err := st.Cursor(ctx, sub.Cursor, sub.Drive)
	if err != nil {
		return err
	}
	head := max(started, sub.Head)
	if sub.Alias != "" {
		return replayPi(ctx, st, sub, from, head, owns, sink)
	}
	n, err := st.Count(ctx, store.Filter{Drive: sub.Drive, Addressed: sub.Reader, Peer: sub.Session, Mute: sub.Batch, After: from, Before: head + 1})
	if err != nil {
		return err
	}
	since := from
	moves := []store.CursorMove{{Name: sub.Cursor, Drive: sub.Drive, Seq: head}}
	if len(sub.Batch) > 0 {
		held := sub.BatchFilter()
		if held.After, _, err = st.Cursor(ctx, sub.BatchCursor(), sub.Drive); err != nil {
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
	if err := st.MoveCursors(ctx, []store.CursorMove{{Name: sub.FloorCursor(), Drive: sub.Drive, Seq: max(from, head), Exact: true}}); err != nil {
		return err
	}
	if n == 0 {
		return st.MoveCursors(ctx, moves)
	}
	if err := owns(); err != nil {
		return err
	}
	text := fmt.Sprintf("%d records addressed to %s, #%d through #%d, came before this channel started and were not replayed; the inbox tool reads them, as does cci tail --reader %s --since %d", n, cmp.Or(sub.Reader, store.PeerAddress(sub.Session)), since+1, head, sub.Reader, since)
	if _, err := sink.DeliverRaw(ctx, delivery.PiDeliveryRequest{
		Source:    Source,
		SubjectID: sub.Drive,
		Seq:       head,
		Type:      skippedKind,
		Content:   text,
		Meta:      map[string]string{"seq": strconv.FormatInt(head, 10), "kind": skippedKind},
		DeliverAs: delivery.PiDeliverAuto,
	}); err != nil {
		return err
	}
	return st.MoveCursors(context.WithoutCancel(ctx), moves)
}

func replayPi(ctx context.Context, st *store.Store, sub store.Subscription, from, head int64, owns func() error, sink *delivery.PiChannelSink) error {
	if err := st.MoveCursors(ctx, []store.CursorMove{{Name: sub.FloorCursor(), Drive: sub.Drive, Seq: from, Exact: true}}); err != nil {
		return err
	}
	f := sub.Filter()
	f.After, f.Before = from, head+1
	missed, err := st.Query(ctx, f)
	if err != nil {
		return err
	}
	mail, shared, err := hookMail(ctx, st, sub, true)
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
		return st.MoveCursors(ctx, []store.CursorMove{through})
	}
	owner := slices.DeleteFunc(slices.Clone(missed), func(r store.Record) bool { return r.Kind != kinds.Owner })
	rest := slices.DeleteFunc(missed, func(r store.Record) bool { return r.Kind == kinds.Owner })
	for i, r := range owner {
		content, err := tagContent((&render.Wire{Now: st.Now()}).Line(r, 0), r, sub.Reader)
		if err != nil {
			return err
		}
		if err := owns(); err != nil {
			return err
		}
		if _, err := sink.DeliverRaw(ctx, delivery.PiDeliveryRequest{
			Source:    Source,
			SubjectID: sub.Drive,
			Seq:       r.Seq,
			Type:      string(r.Kind),
			Content:   content,
			Meta:      tagMeta(r),
			DeliverAs: delivery.PiDeliverAuto,
		}); err != nil {
			return err
		}
		moves := []store.CursorMove{{Name: sub.SentCursor(), Drive: sub.Drive, Seq: r.Seq}}
		if i == len(owner)-1 && len(rest) == 0 {
			moves = append(moves, through)
		}
		if err := st.MoveCursors(context.WithoutCancel(ctx), moves); err != nil {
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
	if err := owns(); err != nil {
		return err
	}
	if _, err := sink.DeliverRaw(ctx, delivery.PiDeliveryRequest{
		Source:    Source,
		SubjectID: sub.Drive,
		Seq:       last,
		Type:      batchKind,
		Content:   content,
		Meta:      map[string]string{"seq": strconv.FormatInt(last, 10), "kind": batchKind},
		DeliverAs: delivery.PiDeliverAuto,
	}); err != nil {
		return err
	}
	return st.MoveCursors(context.WithoutCancel(ctx), []store.CursorMove{through})
}

type piBatch struct {
	st     *store.Store
	filter store.Filter
	cursor string
	drive  string
	owns   func() error
	sink   *delivery.PiChannelSink
	tick   *time.Ticker
	mu     sync.Mutex
}

func (b *piBatch) run(ctx context.Context, stop context.CancelFunc) error {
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

func (b *piBatch) flush(ctx context.Context) error {
	if len(b.filter.Kinds) == 0 {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	f := b.filter
	var err error
	if f.After, _, err = b.st.Cursor(ctx, b.cursor, f.Drive); err != nil {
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
		return b.st.MoveCursors(ctx, []store.CursorMove{{Name: b.cursor, Drive: f.Drive, Seq: head}})
	}
	names := make([]string, len(f.Kinds))
	for j, k := range f.Kinds {
		names[j] = string(k)
	}
	content := batchContent(records, b.st.Now(), func(more int, since int64) string {
		return fmt.Sprintf("+%d more; cci tail --to %s --claimed --kind %s --since %d reads them", more, f.Addressed, strings.Join(names, ","), since)
	})
	last := records[len(records)-1].Seq
	if err := b.owns(); err != nil {
		return err
	}
	if _, err := b.sink.DeliverRaw(ctx, delivery.PiDeliveryRequest{
		Source:    Source,
		SubjectID: b.drive,
		Seq:       last,
		Type:      batchKind,
		Content:   content,
		Meta:      map[string]string{"seq": strconv.FormatInt(last, 10), "kind": batchKind},
		DeliverAs: delivery.PiDeliverAuto,
	}); err != nil {
		return err
	}
	if err := b.st.MoveCursors(context.WithoutCancel(ctx), []store.CursorMove{{Name: b.cursor, Drive: f.Drive, Seq: last}}); err != nil {
		return err
	}
	b.tick.Reset(batchWindow)
	return nil
}

func followPi(ctx context.Context, st *store.Store, sub store.Subscription, owns func() error, sink *delivery.PiChannelSink) error {
	mail, shared, err := hookMail(ctx, st, sub, true)
	f := sub.Filter()
	if err == nil {
		f.After, _, err = st.Cursor(ctx, sub.Cursor, sub.Drive)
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
	held := &piBatch{st: st, filter: sub.BatchFilter(), cursor: sub.BatchCursor(), drive: sub.Drive, owns: owns, sink: sink, tick: time.NewTicker(batchWindow)}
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
					return st.MoveCursors(watchCtx, []store.CursorMove{{Name: sub.Cursor, Drive: sub.Drive, Seq: r.Seq}})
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
		content, err := tagContent(wire.Headed(r.At, line), r, sub.Reader)
		if err != nil {
			return err
		}
		if err := owns(); err != nil {
			return err
		}
		if _, err := sink.DeliverRaw(watchCtx, delivery.PiDeliveryRequest{
			Source:    Source,
			SubjectID: sub.Drive,
			Seq:       r.Seq,
			Type:      string(r.Kind),
			Content:   content,
			Meta:      tagMeta(r),
			DeliverAs: delivery.PiDeliverAuto,
		}); err != nil {
			return err
		}
		moves := []store.CursorMove{
			{Name: sub.Cursor, Drive: sub.Drive, Seq: r.Seq},
			{Name: sub.SentCursor(), Drive: sub.Drive, Seq: r.Seq},
		}
		if shared && seen >= mail.start {
			moves = append(moves, store.CursorMove{Name: mail.cursor, Drive: mail.filter.Drive, Seq: r.Seq})
		}
		return st.MoveCursors(context.WithoutCancel(watchCtx), moves)
	})
	if errors.Is(err, errStale) || watchCtx.Err() != nil {
		err = nil
	}
	stop()
	return errors.Join(err, <-changed, <-batched)
}
