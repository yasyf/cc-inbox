package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const PiSessionsDirEnv = "PI_CC_SESSIONS_DIR"

type PiSession struct {
	ID            string `json:"id"`
	PID           int    `json:"pid"`
	Cwd           string `json:"cwd"`
	SessionFile   string `json:"session_file"`
	StartedAt     string `json:"started_at"`
	ChannelSocket string `json:"channel_socket"`
}

func (p PiSession) Session() Session {
	var updated int64
	if t, err := time.Parse(time.RFC3339Nano, p.StartedAt); err == nil {
		updated = t.UnixMilli()
	}
	return Session{
		PID:             p.PID,
		SessionID:       p.ID,
		Cwd:             p.Cwd,
		ProcStart:       p.StartedAt,
		Kind:            "pi",
		Socket:          p.ChannelSocket,
		Name:            "pi",
		StatusUpdatedAt: updated,
	}
}

type piDirKey struct{}

func WithPiDir(ctx context.Context, dir string) context.Context {
	return context.WithValue(ctx, piDirKey{}, dir)
}

func PiDir(ctx context.Context) (string, error) {
	dir, given := ctx.Value(piDirKey{}).(string)
	if !given {
		dir = os.Getenv(PiSessionsDirEnv)
	}
	if dir != "" {
		return dir, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home: %w", err)
	}
	return filepath.Join(home, ".local", "state", "pi-cc", "sessions"), nil
}

func PiSessions(dir string) (map[string]PiSession, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]PiSession{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read pi session registry: %w", err)
	}
	out := make(map[string]PiSession, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", e.Name(), err)
		}
		var s PiSession
		if err := json.Unmarshal(raw, &s); err != nil {
			slog.Warn("skipping a pi session registry file that does not decode", "file", e.Name(), "err", err)
			continue
		}
		if s.ID == "" {
			continue
		}
		out[s.ID] = s
	}
	return out, nil
}

func PiSessionByID(ctx context.Context, id string) (PiSession, bool, error) {
	if id == "" {
		return PiSession{}, false, nil
	}
	dir, err := PiDir(ctx)
	if err != nil {
		return PiSession{}, false, err
	}
	raw, err := os.ReadFile(filepath.Join(dir, id+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return PiSession{}, false, nil
	}
	if err != nil {
		return PiSession{}, false, fmt.Errorf("read pi session %s: %w", id, err)
	}
	var s PiSession
	if err := json.Unmarshal(raw, &s); err != nil {
		return PiSession{}, false, fmt.Errorf("decode pi session %s: %w", id, err)
	}
	return s, s.ID != "", nil
}

func PiSessionByPID(ctx context.Context, pid int) (PiSession, bool, error) {
	if pid <= 0 {
		return PiSession{}, false, nil
	}
	dir, err := PiDir(ctx)
	if err != nil {
		return PiSession{}, false, err
	}
	all, err := PiSessions(dir)
	if err != nil {
		return PiSession{}, false, err
	}
	for _, s := range all {
		if s.PID == pid {
			return s, true, nil
		}
	}
	return PiSession{}, false, nil
}
