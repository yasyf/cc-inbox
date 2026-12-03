package steer

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
)

const scanBatchSize = 64

type retryItem struct {
	attempts int
	nextAt   time.Time
}

// Watcher follows new records in a store and automatically steers addressed
// Cursor Cloud agents when Config is enabled.
type Watcher struct {
	st     *store.Store
	cfg    Config
	led    *ledger
	kickCh chan struct{}

	mu        sync.Mutex
	watermark int64
	ready     bool
	retries   map[int64]retryItem
}

// NewWatcher builds a Watcher backed by the ledger under home.
func NewWatcher(home string, st *store.Store, cfg Config) *Watcher {
	return &Watcher{
		st:      st,
		cfg:     cfg,
		led:     newLedger(home),
		kickCh:  make(chan struct{}, 1),
		retries: map[int64]retryItem{},
	}
}

// Enabled reports whether the watcher's configuration is active.
func (w *Watcher) Enabled() bool {
	return w != nil && w.st != nil && w.cfg.Enabled()
}

// Kick wakes the watcher to inspect newly written or synced records.
func (w *Watcher) Kick() {
	if !w.Enabled() {
		return
	}
	select {
	case w.kickCh <- struct{}{}:
	default:
	}
}

// Run watches the store until ctx is canceled. When disabled, it returns immediately.
func (w *Watcher) Run(ctx context.Context) {
	if !w.Enabled() {
		return
	}
	if err := w.init(ctx); err != nil && ctx.Err() == nil {
		slog.Warn("cursor auto-steer watcher init failed", "err", err)
	}
	changes, err := w.st.OpenChangeVersion(ctx)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("cursor auto-steer change observer unavailable", "err", err)
		}
		changes = nil
	} else {
		defer func() { _ = changes.Close() }()
	}
	var lastVer int64
	if changes != nil {
		if v, err := changes.Read(ctx); err == nil {
			lastVer = v
		}
	}
	tick := time.NewTicker(w.cfg.pollInterval())
	defer tick.Stop()
	for {
		if _, err := w.Step(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("cursor auto-steer step failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-w.kickCh:
			if changes != nil {
				if v, err := changes.Read(ctx); err == nil {
					lastVer = v
				}
			}
		case <-tick.C:
			if changes != nil {
				v, err := changes.Read(ctx)
				if err == nil && v == lastVer && !w.hasDueRetries() {
					continue
				}
				if err == nil {
					lastVer = v
				}
			}
		}
	}
}

// Step processes any records committed past the watermark and any due retries.
func (w *Watcher) Step(ctx context.Context) (DeliverySummary, error) {
	var sum DeliverySummary
	if !w.Enabled() {
		return sum, nil
	}
	if err := w.init(ctx); err != nil {
		return sum, err
	}
	for {
		w.mu.Lock()
		after := w.watermark
		w.mu.Unlock()
		recs, err := w.st.RecordsAfter(ctx, after, scanBatchSize)
		if err != nil {
			return sum, err
		}
		if len(recs) == 0 {
			break
		}
		for _, rec := range recs {
			if ctx.Err() != nil {
				return sum, ctx.Err()
			}
			part := w.handleRecord(ctx, rec)
			sum.Steered += part.Steered
			sum.Skipped += part.Skipped
			sum.Retryable += part.Retryable
			sum.Failed += part.Failed
			if part.Retryable > 0 {
				w.scheduleRetry(rec.Seq, 1)
			}
			if err := w.led.advanceWatermark(rec.Seq); err != nil {
				slog.Warn("cursor auto-steer watermark update failed", "seq", rec.Seq, "err", err)
			}
			w.mu.Lock()
			if rec.Seq > w.watermark {
				w.watermark = rec.Seq
			}
			w.mu.Unlock()
		}
		if len(recs) < scanBatchSize {
			break
		}
	}
	retrySum := w.processRetries(ctx)
	sum.Steered += retrySum.Steered
	sum.Skipped += retrySum.Skipped
	sum.Retryable += retrySum.Retryable
	sum.Failed += retrySum.Failed
	return sum, nil
}

func (w *Watcher) init(ctx context.Context) error {
	w.mu.Lock()
	if w.ready {
		w.mu.Unlock()
		return nil
	}
	w.mu.Unlock()

	head, err := w.st.MaxSeq(ctx)
	if err != nil {
		return err
	}
	mark, err := w.led.initWatermark(head)
	if err != nil {
		return err
	}
	w.mu.Lock()
	w.watermark = mark
	w.ready = true
	w.mu.Unlock()
	return nil
}

func (w *Watcher) handleRecord(ctx context.Context, rec store.Record) DeliverySummary {
	if rec.Kind == kinds.Digest || len(rec.To) == 0 {
		return DeliverySummary{}
	}
	if inBackfill, err := w.st.InBackfill(ctx, rec.Seq); err != nil {
		slog.Warn("cursor auto-steer backfill check failed", "seq", rec.Seq, "err", err)
	} else if inBackfill {
		return DeliverySummary{Skipped: 1}
	}
	if age := w.st.Now().Sub(rec.At); age > w.cfg.maxAge() {
		return DeliverySummary{Skipped: 1}
	}
	return deliverOne(ctx, w.st, w.led, rec, "", w.cfg)
}

func (w *Watcher) scheduleRetry(seq int64, attempts int) {
	if attempts >= w.cfg.maxAttempts() {
		return
	}
	delay := w.cfg.retryBase()
	for range attempts - 1 {
		delay *= 2
	}
	w.mu.Lock()
	w.retries[seq] = retryItem{
		attempts: attempts,
		nextAt:   w.st.Now().Add(delay),
	}
	w.mu.Unlock()
}

func (w *Watcher) hasDueRetries() bool {
	now := w.st.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, item := range w.retries {
		if !item.nextAt.After(now) {
			return true
		}
	}
	return false
}

func (w *Watcher) processRetries(ctx context.Context) DeliverySummary {
	now := w.st.Now()
	var due []struct {
		seq  int64
		item retryItem
	}
	w.mu.Lock()
	for seq, item := range w.retries {
		if !item.nextAt.After(now) {
			due = append(due, struct {
				seq  int64
				item retryItem
			}{seq: seq, item: item})
			delete(w.retries, seq)
		}
	}
	w.mu.Unlock()

	var sum DeliverySummary
	for _, d := range due {
		if ctx.Err() != nil {
			break
		}
		rec, err := w.st.Get(ctx, d.seq)
		if err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				slog.Warn("cursor auto-steer retry load failed", "seq", d.seq, "err", err)
			}
			continue
		}
		if w.st.Now().Sub(rec.At) > w.cfg.maxAge() {
			continue
		}
		part := deliverOne(ctx, w.st, w.led, rec, "", w.cfg)
		sum.Steered += part.Steered
		sum.Skipped += part.Skipped
		sum.Retryable += part.Retryable
		sum.Failed += part.Failed
		if part.Retryable > 0 {
			w.scheduleRetry(d.seq, d.item.attempts+1)
		}
	}
	return sum
}
