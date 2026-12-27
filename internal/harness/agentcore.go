package harness

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/yasyf/cc-interact/delivery"
)

const AgentCoreSessionsDirEnv = delivery.AgentCoreSessionsDirEnv

type agentCoreDirKey struct{}

func WithAgentCoreDir(ctx context.Context, dir string) context.Context {
	return context.WithValue(ctx, agentCoreDirKey{}, dir)
}

func AgentCoreDirOverride(ctx context.Context) (string, bool) {
	dir, given := ctx.Value(agentCoreDirKey{}).(string)
	return dir, given
}

func AgentCoreDir(ctx context.Context) (string, error) {
	dir, given := AgentCoreDirOverride(ctx)
	if !given {
		dir = os.Getenv(AgentCoreSessionsDirEnv)
	}
	if dir != "" {
		return dir, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home: %w", err)
	}
	return filepath.Join(home, ".local", "state", "agent-core", "sessions"), nil
}

type AgentCoreSession struct {
	V              int            `json:"v"`
	ID             string         `json:"id"`
	Harness        string         `json:"harness"`
	PID            int            `json:"pid"`
	PIDStartedMs   int64          `json:"pid_started_ms,omitempty"`
	Cwd            string         `json:"cwd"`
	SessionFile    *string        `json:"session_file"`
	DeliverSocket  *string        `json:"deliver_socket"`
	RPCSocket      *string        `json:"rpc_socket,omitempty"`
	StartedAt      string         `json:"started_at"`
	UpdatedAt      string         `json:"updated_at,omitempty"`
	HarnessVersion string         `json:"harness_version,omitempty"`
	Name           string         `json:"name,omitempty"`
	Status         string         `json:"status,omitempty"`
	Meta           map[string]any `json:"meta,omitempty"`
}

func (s AgentCoreSession) DeliverSocketPath() string {
	if s.DeliverSocket == nil {
		return ""
	}
	return strings.TrimSpace(*s.DeliverSocket)
}

func (s AgentCoreSession) SessionFilePath() string {
	if s.SessionFile == nil {
		return ""
	}
	return strings.TrimSpace(*s.SessionFile)
}

func (s AgentCoreSession) Alive(procs Procs) bool {
	if s.V != delivery.ProtocolVersion || s.ID == "" || s.PID <= 0 {
		return false
	}
	return pidAliveV1(procs, s.PID, s.PIDStartedMs, s.StartedAt)
}

func (s AgentCoreSession) Healthy(ctx context.Context, procs Procs) bool {
	if !s.Alive(procs) {
		return false
	}
	sock := s.DeliverSocketPath()
	if sock == "" {
		return true
	}
	resp, err := delivery.HealthPingSocket(ctx, sock)
	return err == nil && resp.OK && resp.SessionID == s.ID
}

func (s AgentCoreSession) Session() Session {
	var updated int64
	if raw := cmp.Or(s.UpdatedAt, s.StartedAt); raw != "" {
		if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
			updated = t.UnixMilli()
		}
	}
	return Session{
		PID:             s.PID,
		SessionID:       s.ID,
		Cwd:             s.Cwd,
		ProcStart:       s.StartedAt,
		Name:            cmp.Or(s.Name, s.Harness),
		Status:          s.Status,
		StatusUpdatedAt: updated,
		Harness:         s.Harness,
		PIDStartedMs:    s.PIDStartedMs,
		DeliverSocket:   s.DeliverSocketPath(),
		SessionFile:     s.SessionFilePath(),
		HasV1Name:       s.Name != "",
	}
}

const pidStartToleranceMs int64 = 2000

func PIDStartMatches(recordedMs, actualMs int64) bool {
	if recordedMs <= 0 || actualMs <= 0 {
		return false
	}
	diff := actualMs - recordedMs
	return diff >= -pidStartToleranceMs && diff <= pidStartToleranceMs
}

func pidAliveV1(procs Procs, pid int, pidStartedMs int64, startedAt string) bool {
	if pid <= 0 {
		return false
	}
	if err := unix.Kill(pid, 0); err != nil && !errors.Is(err, unix.EPERM) {
		return false
	}
	created, ok := procs.createTime(pid)
	if !ok {
		return false
	}
	if pidStartedMs > 0 {
		return PIDStartMatches(pidStartedMs, created)
	}
	started, err := time.Parse(time.RFC3339Nano, startedAt)
	if err != nil {
		return false
	}
	return created <= started.UnixMilli()+pidStartToleranceMs
}

func AgentCoreSessions(dir string) (map[string]AgentCoreSession, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]AgentCoreSession{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read agent-core session registry: %w", err)
	}
	out := make(map[string]AgentCoreSession, len(entries))
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".json") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, name)) //nolint:gosec // G304: dir is the agent-core registry and name is one of its own .json entries.
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		var s AgentCoreSession
		if err := json.Unmarshal(raw, &s); err != nil {
			slog.Warn("skipping an agent-core session registry file that does not decode", "file", name, "err", err)
			continue
		}
		if s.V != delivery.ProtocolVersion || s.ID == "" {
			continue
		}
		out[s.ID] = s
	}
	return out, nil
}

func AgentCoreSessionByID(ctx context.Context, id string) (AgentCoreSession, bool, error) {
	if strings.TrimSpace(id) == "" {
		return AgentCoreSession{}, false, nil
	}
	dir, err := AgentCoreDir(ctx)
	if err != nil {
		return AgentCoreSession{}, false, err
	}
	path := filepath.Join(dir, delivery.SanitizeSessionID(id)+".json")
	raw, err := os.ReadFile(path) //nolint:gosec // G304: path is the registry dir joined with a sanitized session id.
	if errors.Is(err, os.ErrNotExist) {
		return AgentCoreSession{}, false, nil
	}
	if err != nil {
		return AgentCoreSession{}, false, fmt.Errorf("read agent-core session %s: %w", id, err)
	}
	var s AgentCoreSession
	if err := json.Unmarshal(raw, &s); err != nil {
		return AgentCoreSession{}, false, fmt.Errorf("decode agent-core session %s: %w", id, err)
	}
	if s.V != delivery.ProtocolVersion || s.ID == "" {
		return AgentCoreSession{}, false, nil
	}
	return s, true, nil
}

func AgentCoreSessionByPID(ctx context.Context, pid int) (AgentCoreSession, bool, error) {
	if pid <= 0 {
		return AgentCoreSession{}, false, nil
	}
	dir, err := AgentCoreDir(ctx)
	if err != nil {
		return AgentCoreSession{}, false, err
	}
	all, err := AgentCoreSessions(dir)
	if err != nil {
		return AgentCoreSession{}, false, err
	}
	procs := Procs{}
	var best AgentCoreSession
	var bestStamp string
	var found bool
	for _, s := range all {
		if s.PID != pid || !s.Alive(procs) {
			continue
		}
		stamp := cmp.Or(s.UpdatedAt, s.StartedAt)
		if !found || stamp > bestStamp {
			best, bestStamp, found = s, stamp, true
		}
	}
	return best, found, nil
}

func WriteAgentCoreSession(ctx context.Context, entry AgentCoreSession) (string, error) {
	if entry.V != delivery.ProtocolVersion {
		return "", fmt.Errorf("agent-core session v=%d, want %d", entry.V, delivery.ProtocolVersion)
	}
	if entry.ID == "" || entry.Harness == "" || entry.PID <= 0 || entry.Cwd == "" || entry.StartedAt == "" {
		return "", errors.New("agent-core session requires id, harness, pid, cwd, and started_at")
	}
	if sock := entry.DeliverSocketPath(); len(sock) > delivery.MaxSocketPathBytes {
		return "", fmt.Errorf("agent-core deliver_socket exceeds %d bytes", delivery.MaxSocketPathBytes)
	}
	dir, err := AgentCoreDir(ctx)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create agent-core sessions dir: %w", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil { //nolint:gosec // G302: 0o700 is a private directory, which needs the execute bit.
		return "", fmt.Errorf("chmod agent-core sessions dir: %w", err)
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return "", fmt.Errorf("encode agent-core session: %w", err)
	}
	raw = append(raw, '\n')
	sanitized := delivery.SanitizeSessionID(entry.ID)
	finalPath := filepath.Join(dir, sanitized+".json")
	tmpPath := filepath.Join(dir, "."+sanitized+"."+strconv.Itoa(os.Getpid())+".tmp")
	if err := os.WriteFile(tmpPath, raw, 0o600); err != nil {
		return "", fmt.Errorf("write agent-core session temp file: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("chmod agent-core session temp file: %w", err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("rename agent-core session file: %w", err)
	}
	return finalPath, nil
}

func RemoveAgentCoreSession(ctx context.Context, id string) error {
	if strings.TrimSpace(id) == "" {
		return nil
	}
	dir, err := AgentCoreDir(ctx)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, delivery.SanitizeSessionID(id)+".json")
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
