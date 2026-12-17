// Package harness reads the Claude Code session registry that the CLI keeps
// for its own peer messaging: one JSON file per window under
// <config dir>/sessions, naming the session, its process, cwd and socket.
package harness

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/shirou/gopsutil/v4/process"
)

// Session is one window's registry entry.
type Session struct {
	PID             int    `json:"pid"`
	SessionID       string `json:"sessionId"`
	JobID           string `json:"jobId"`
	Cwd             string `json:"cwd"`
	ProcStart       string `json:"procStart"`
	Kind            string `json:"kind"`
	Socket          string `json:"messagingSocketPath"`
	Name            string `json:"name"`
	Status          string `json:"status"`
	StatusUpdatedAt int64  `json:"statusUpdatedAt"`
	Harness         string `json:"-"`
	PIDStartedMs    int64  `json:"-"`
	DeliverSocket   string `json:"-"`
	SessionFile     string `json:"-"`
	HasV1Name       bool   `json:"-"`
}

// Address is the string SendMessage accepts for this window.
func (s Session) Address() string {
	if s.DeliverSocket != "" {
		return cmp.Or(s.Harness, "agent-core") + ":" + s.DeliverSocket
	}
	if s.Socket == "" {
		return ""
	}
	return "uds:" + s.Socket
}

// Alive reports whether the window's process still runs: the pid exists and
// was created when the registry says it was, to the second. The registry
// writes procStart as ANSIC in UTC, or on Linux as the process's start time
// in kernel ticks.
func (s Session) Alive(procs Procs) bool {
	if s.Harness != "" {
		return pidAliveV1(procs, s.PID, s.PIDStartedMs, s.ProcStart)
	}
	if procs.startTicks(s.PID) == s.ProcStart && s.ProcStart != "" {
		return true
	}
	started, err := time.ParseInLocation(time.ANSIC, s.ProcStart, time.UTC)
	if err != nil {
		return false
	}
	created, ok := procs.createTime(s.PID)
	if !ok {
		return false
	}
	delta := created - started.UnixMilli()
	return delta > -time.Second.Milliseconds() && delta < 2*time.Second.Milliseconds()
}

type configDirKey struct{}

// WithConfigDir has Dir read dir, the caller's CLAUDE_CONFIG_DIR, in place of
// this process's: a daemon answering a client reads the client's registry.
func WithConfigDir(ctx context.Context, dir string) context.Context {
	return context.WithValue(ctx, configDirKey{}, dir)
}

func ConfigDir(ctx context.Context) (string, bool) {
	dir, given := ctx.Value(configDirKey{}).(string)
	return dir, given
}

// Dir is the registry directory: <config dir>/sessions or ~/.claude/sessions.
func Dir(ctx context.Context) (string, error) {
	configDir, given := ConfigDir(ctx)
	if !given {
		configDir = os.Getenv("CLAUDE_CONFIG_DIR")
	}
	if configDir != "" {
		return filepath.Join(configDir, "sessions"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home: %w", err)
	}
	return filepath.Join(home, ".claude", "sessions"), nil
}

// ErrNoTranscript is Transcript's error for a session Claude Code has written
// no transcript of yet.
var ErrNoTranscript = errors.New("no transcript")

func Job(ctx context.Context, pid int) (string, bool, error) {
	sessions, err := Dir(ctx)
	if err != nil {
		return "", false, err
	}
	raw, err := os.ReadFile(filepath.Join(sessions, fmt.Sprintf("%d.json", pid))) //nolint:gosec // G304: sessions is the registry and the filename holds only a numeric pid.
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("read session %d: %w", pid, err)
	}
	var s Session
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false, fmt.Errorf("decode session %d: %w", pid, err)
	}
	if s.Kind != "bg" {
		return "", false, nil
	}
	job := jobID(s)
	if job == "" {
		return "", false, nil
	}
	_, err = os.Stat(filepath.Join(filepath.Dir(sessions), "jobs", job, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("stat job %s: %w", job, err)
	}
	return job, true, nil
}

func jobID(s Session) string {
	if s.JobID != "" {
		return s.JobID
	}
	return s.SessionID[:min(8, len(s.SessionID))]
}

// JobFlags returns the respawnFlags of the background job running in pid,
// reading <config dir>/sessions/<pid>.json for the session id and
// <config dir>/jobs/<first 8 chars>/state.json for its flags.
func JobFlags(ctx context.Context, pid int) ([]string, error) {
	sessions, err := Dir(ctx)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(filepath.Join(sessions, fmt.Sprintf("%d.json", pid))) //nolint:gosec // G304: sessions is the registry and the filename holds only a numeric pid.
	if err != nil {
		return nil, fmt.Errorf("read session %d: %w", pid, err)
	}
	var s Session
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, fmt.Errorf("decode session %d: %w", pid, err)
	}
	job := jobID(s)
	if job == "" {
		return nil, fmt.Errorf("session %d has no sessionId", pid)
	}
	raw, err = os.ReadFile(filepath.Join(filepath.Dir(sessions), "jobs", job, "state.json")) //nolint:gosec // G304: sessions is the registry and job is the 8-byte session prefix.
	if err != nil {
		return nil, fmt.Errorf("read job %s: %w", job, err)
	}
	var state struct {
		RespawnFlags []string `json:"respawnFlags"`
	}
	if err := json.Unmarshal(raw, &state); err != nil {
		return nil, fmt.Errorf("decode job %s: %w", job, err)
	}
	return state.RespawnFlags, nil
}

// Transcript is the path of session's transcript under the config dir's
// projects.
func Transcript(ctx context.Context, session string) (string, error) {
	if s, ok, err := AgentCoreSessionByID(ctx, session); err == nil && ok && s.SessionFilePath() != "" {
		return s.SessionFilePath(), nil
	}
	sessions, err := Dir(ctx)
	if err != nil {
		return "", err
	}
	found, err := filepath.Glob(filepath.Join(filepath.Dir(sessions), "projects", "*", session+".jsonl"))
	if err != nil {
		return "", err
	}
	if len(found) == 0 {
		return "", fmt.Errorf("%w of session %s under %s yet", ErrNoTranscript, session, filepath.Dir(sessions))
	}
	return found[0], nil
}

// Running finds the window session runs in, when its process still runs.
func Running(ctx context.Context, session string) (Session, bool, error) {
	if s, ok, err := AgentCoreSessionByID(ctx, session); err != nil {
		return Session{}, false, err
	} else if ok {
		if !s.Alive(Procs{}) {
			return Session{}, false, nil
		}
		return s.Session(), true, nil
	}
	dir, err := Dir(ctx)
	if err != nil {
		return Session{}, false, err
	}
	all, err := CurrentSessions(dir)
	if err != nil {
		return Session{}, false, err
	}
	s, ok := all[session]
	if !ok || !s.Alive(Procs{}) {
		return Session{}, false, nil
	}
	return s, true, nil
}

// Sessions reads every registry file in dir, keyed by session id. A missing
// dir is an empty registry, and a file that does not decode, such as one its
// writer is still writing, is skipped with a warning.
func Sessions(dir string) (map[string]Session, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]Session{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read session registry: %w", err)
	}
	out := make(map[string]Session, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, e.Name())) //nolint:gosec // G304: dir is the registry; names come from ReadDir.
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", e.Name(), err)
		}
		var s Session
		if err := json.Unmarshal(raw, &s); err != nil {
			slog.Warn("skipping a session registry file that does not decode", "file", e.Name(), "err", err)
			continue
		}
		out[s.SessionID] = s
	}
	return out, nil
}

type sessionFile struct {
	modified time.Time
	size     int64
	session  Session
}

var sessionsKept struct {
	sync.Mutex
	span  time.Duration
	dir   string
	at    time.Time
	files map[string]sessionFile
	read  map[string]Session
}

// KeepSessions has RecentSessions reuse a registry read for span; zero makes it
// read the directory every time.
func KeepSessions(span time.Duration) {
	sessionsKept.Lock()
	defer sessionsKept.Unlock()
	sessionsKept.span = span
}

// RecentSessions is Sessions at most KeepSessions' span old, for a caller that
// asks often.
func RecentSessions(dir string) (map[string]Session, error) {
	sessionsKept.Lock()
	defer sessionsKept.Unlock()
	if sessionsKept.span != 0 && sessionsKept.dir == dir && time.Since(sessionsKept.at) < sessionsKept.span {
		return maps.Clone(sessionsKept.read), nil
	}
	return currentSessions(dir)
}

// CurrentSessions is Sessions now, though with KeepSessions on it decodes only
// the files whose size or time changed.
func CurrentSessions(dir string) (map[string]Session, error) {
	sessionsKept.Lock()
	defer sessionsKept.Unlock()
	return currentSessions(dir)
}

func currentSessions(dir string) (map[string]Session, error) {
	kept := &sessionsKept
	if kept.span == 0 {
		return Sessions(dir)
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]Session{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read session registry: %w", err)
	}
	files := make(map[string]sessionFile, len(entries))
	read := make(map[string]Session, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		info, err := e.Info()
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("stat %s: %w", e.Name(), err)
		}
		file, known := kept.files[e.Name()]
		if kept.dir != dir || !known || !file.modified.Equal(info.ModTime()) || file.size != info.Size() {
			raw, err := os.ReadFile(filepath.Join(dir, e.Name())) //nolint:gosec // G304: dir is the registry; names come from its listing.
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("read %s: %w", e.Name(), err)
			}
			file = sessionFile{modified: info.ModTime(), size: info.Size()}
			if err := json.Unmarshal(raw, &file.session); err != nil {
				slog.Warn("skipping a session registry file that does not decode", "file", e.Name(), "err", err)
				continue
			}
		}
		files[e.Name()] = file
		read[file.session.SessionID] = file.session
	}
	kept.dir, kept.at, kept.files, kept.read = dir, time.Now(), files, read
	return maps.Clone(read), nil
}

// Procs reads each process's create time once, however many registry rows
// and windows name it.
type Procs map[int]created

type created struct {
	at    int64
	ok    bool
	ticks string
}

// Alive reports whether pid exists and was created at the given millisecond
// timestamp, as a Window records it.
func (p Procs) Alive(pid int, started int64) bool {
	at, ok := p.createTime(pid)
	return ok && at == started
}

func (p Procs) createTime(pid int) (int64, bool) {
	c := p.read(pid)
	return c.at, c.ok
}

func (p Procs) startTicks(pid int) string {
	return p.read(pid).ticks
}

func (p Procs) read(pid int) created {
	c, read := p[pid]
	if !read {
		c.at, c.ok = createTime(pid)
		c.ticks = startTicks(pid)
		p[pid] = c
	}
	return c
}

func startTicks(pid int) string {
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid)) //nolint:gosec // G304: the path holds only a numeric pid.
	if err != nil {
		return ""
	}
	return strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:]))[19]
}

func createTime(pid int) (int64, bool) {
	if pid <= 0 {
		return 0, false
	}
	p, err := process.NewProcess(int32(pid)) //nolint:gosec // G115: OS pids fit in int32.
	if err != nil {
		return 0, false
	}
	created, err := p.CreateTime()
	if err != nil {
		return 0, false
	}
	return created, true
}
