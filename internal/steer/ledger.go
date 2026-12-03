package steer

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"
)

const (
	ledgerDirName    = "cursor-steer"
	ledgerFileName   = "state.json"
	ledgerLockName   = "state.lock"
	inFlightTTL      = 2 * time.Minute
	retentionAge     = 7 * 24 * time.Hour
	maxLedgerEntries = 10000

	statusInFlight = "in_flight"
	statusSent     = "sent"
	statusRetry    = "retry"
	statusFailed   = "failed"
)

type ledgerState struct {
	Initialized bool                   `json:"initialized"`
	Watermark   int64                  `json:"watermark"`
	Entries     map[string]ledgerEntry `json:"entries,omitempty"`
}

type ledgerEntry struct {
	Status   string `json:"status"`
	Attempts int    `json:"attempts"`
	At       int64  `json:"at"`
}

type ledger struct {
	dir  string
	path string
	lock string
}

func newLedger(home string) *ledger {
	dir := filepath.Join(home, ledgerDirName)
	return &ledger{
		dir:  dir,
		path: filepath.Join(dir, ledgerFileName),
		lock: filepath.Join(dir, ledgerLockName),
	}
}

func (l *ledger) initWatermark(head int64) (int64, error) {
	var mark int64
	err := l.withLock(func(s *ledgerState) (bool, error) {
		if !s.Initialized {
			s.Initialized = true
			s.Watermark = head
			mark = head
			return true, nil
		}
		mark = s.Watermark
		return false, nil
	})
	return mark, err
}

func (l *ledger) advanceWatermark(seq int64) error {
	return l.withLock(func(s *ledgerState) (bool, error) {
		if s.Initialized && seq <= s.Watermark {
			return false, nil
		}
		s.Initialized = true
		if seq > s.Watermark {
			s.Watermark = seq
		}
		return true, nil
	})
}

func (l *ledger) claim(key string, now time.Time, maxAttempts int) (bool, error) {
	var claimed bool
	nowMS := now.UnixMilli()
	err := l.withLock(func(s *ledgerState) (bool, error) {
		if s.Entries == nil {
			s.Entries = map[string]ledgerEntry{}
		}
		e, ok := s.Entries[key]
		if ok {
			switch e.Status {
			case statusSent, statusFailed:
				return false, nil
			case statusInFlight:
				if nowMS-e.At < inFlightTTL.Milliseconds() {
					return false, nil
				}
			}
			if e.Attempts >= maxAttempts {
				return false, nil
			}
		}
		e.Status = statusInFlight
		e.Attempts++
		e.At = nowMS
		s.Entries[key] = e
		claimed = true
		return true, nil
	})
	return claimed, err
}

func (l *ledger) complete(key string, now time.Time, status string) error {
	nowMS := now.UnixMilli()
	return l.withLock(func(s *ledgerState) (bool, error) {
		if s.Entries == nil {
			s.Entries = map[string]ledgerEntry{}
		}
		e := s.Entries[key]
		e.Status = status
		e.At = nowMS
		s.Entries[key] = e
		pruneEntries(s.Entries, nowMS)
		return true, nil
	})
}

func (l *ledger) withLock(fn func(*ledgerState) (dirty bool, err error)) error {
	if err := os.MkdirAll(l.dir, 0o700); err != nil {
		return fmt.Errorf("create cursor-steer dir: %w", err)
	}
	f, err := os.OpenFile(l.lock, os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // G304: lock path is derived from the store home dir.
	if err != nil {
		return fmt.Errorf("open cursor-steer lock: %w", err)
	}
	defer func() { _ = f.Close() }()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return fmt.Errorf("lock cursor-steer state: %w", err)
	}
	defer func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN) }()

	state, err := l.readLocked()
	if err != nil {
		return err
	}
	dirty, err := fn(&state)
	if err != nil {
		return err
	}
	if !dirty {
		return nil
	}
	return l.writeLocked(state)
}

func (l *ledger) readLocked() (ledgerState, error) {
	raw, err := os.ReadFile(l.path) //nolint:gosec // G304: state path is derived from the store home dir.
	if errors.Is(err, fs.ErrNotExist) {
		return ledgerState{}, nil
	}
	if err != nil {
		return ledgerState{}, fmt.Errorf("read cursor-steer state: %w", err)
	}
	var s ledgerState
	if err := json.Unmarshal(raw, &s); err != nil {
		return ledgerState{}, fmt.Errorf("parse cursor-steer state: %w", err)
	}
	return s, nil
}

func (l *ledger) writeLocked(s ledgerState) error {
	raw, err := json.Marshal(s)
	if err != nil {
		return fmt.Errorf("encode cursor-steer state: %w", err)
	}
	raw = append(raw, '\n')
	tmp, err := os.CreateTemp(l.dir, "state.*.tmp")
	if err != nil {
		return fmt.Errorf("create cursor-steer temp file: %w", err)
	}
	tmpPath := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write cursor-steer state: %w", err)
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod cursor-steer state: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close cursor-steer state: %w", err)
	}
	if err := os.Rename(tmpPath, l.path); err != nil {
		return fmt.Errorf("replace cursor-steer state: %w", err)
	}
	ok = true
	return nil
}

func pruneEntries(entries map[string]ledgerEntry, nowMS int64) {
	cutoff := nowMS - retentionAge.Milliseconds()
	for k, e := range entries {
		if e.At < cutoff && e.Status != statusInFlight {
			delete(entries, k)
		}
	}
	if len(entries) <= maxLedgerEntries {
		return
	}
	type aged struct {
		key string
		at  int64
	}
	list := make([]aged, 0, len(entries))
	for k, e := range entries {
		list = append(list, aged{key: k, at: e.At})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].at < list[j].at })
	for i := range len(list) - maxLedgerEntries {
		delete(entries, list[i].key)
	}
}
