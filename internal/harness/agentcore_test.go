package harness_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/process"
	"github.com/yasyf/cc-interact/delivery"

	"github.com/yasyf/cc-inbox/internal/harness"
)

func TestAgentCoreRegistryReadWriteRemove(t *testing.T) {
	dir := t.TempDir()
	ctx := harness.WithAgentCoreDir(context.Background(), dir)

	p, err := process.NewProcess(int32(os.Getpid()))
	if err != nil {
		t.Fatal(err)
	}
	created, err := p.CreateTime()
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	sf := "/tmp/session.jsonl"
	path, err := harness.WriteAgentCoreSession(ctx, harness.AgentCoreSession{
		V:             1,
		ID:            "cc-sess-1",
		Harness:       "claude-code",
		PID:           os.Getpid(),
		PIDStartedMs:  created,
		Cwd:           "/repo",
		SessionFile:   &sf,
		DeliverSocket: nil,
		StartedAt:     now,
		UpdatedAt:     now,
		Status:        "idle",
	})
	if err != nil {
		t.Fatalf("WriteAgentCoreSession: %v", err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("file mode = %o, want 0600", perm)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"deliver_socket":null`) {
		t.Fatalf("expected explicit null deliver_socket in %s", string(raw))
	}

	if err := os.WriteFile(filepath.Join(dir, ".tmp.json"), []byte(`{"v":1,"id":"ignored"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "bad.json"), []byte(`{"v":1`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "v2.json"), []byte(`{"v":2,"id":"future"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	all, err := harness.AgentCoreSessions(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 1 || all["cc-sess-1"].Harness != "claude-code" {
		t.Fatalf("AgentCoreSessions = %+v", all)
	}

	byID, ok, err := harness.AgentCoreSessionByID(ctx, "cc-sess-1")
	if err != nil || !ok || byID.ID != "cc-sess-1" {
		t.Fatalf("AgentCoreSessionByID = %+v, %v, %v", byID, ok, err)
	}

	byPID, ok, err := harness.AgentCoreSessionByPID(ctx, os.Getpid())
	if err != nil || !ok || byPID.ID != "cc-sess-1" {
		t.Fatalf("AgentCoreSessionByPID = %+v, %v, %v", byPID, ok, err)
	}

	gotTranscript, err := harness.Transcript(ctx, "cc-sess-1")
	if err != nil || gotTranscript != sf {
		t.Fatalf("Transcript = %q, %v; want %q", gotTranscript, err, sf)
	}

	running, ok, err := harness.Running(ctx, "cc-sess-1")
	if err != nil || !ok || running.SessionID != "cc-sess-1" {
		t.Fatalf("Running = %+v, %v, %v", running, ok, err)
	}

	tooLong := strings.Repeat("a", 104)
	if _, err := harness.WriteAgentCoreSession(ctx, harness.AgentCoreSession{
		V:             1,
		ID:            "too-long",
		Harness:       "pi",
		PID:           os.Getpid(),
		Cwd:           "/repo",
		DeliverSocket: &tooLong,
		StartedAt:     now,
	}); err == nil {
		t.Fatal("expected error for deliver_socket > 103 bytes")
	}

	if err := harness.RemoveAgentCoreSession(ctx, "cc-sess-1"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := harness.AgentCoreSessionByID(ctx, "cc-sess-1"); err != nil || ok {
		t.Fatalf("after remove: ok=%v err=%v", ok, err)
	}
}

func TestAgentCoreLivenessAndHealthPing(t *testing.T) {
	p, err := process.NewProcess(int32(os.Getpid()))
	if err != nil {
		t.Fatal(err)
	}
	created, err := p.CreateTime()
	if err != nil {
		t.Fatal(err)
	}
	createdTime := time.UnixMilli(created).UTC()

	cases := []struct {
		name string
		s    harness.AgentCoreSession
		want bool
	}{
		{
			"exact pid_started_ms",
			harness.AgentCoreSession{V: 1, ID: "s1", Harness: "pi", PID: os.Getpid(), PIDStartedMs: created, StartedAt: createdTime.Format(time.RFC3339Nano)},
			true,
		},
		{
			"within +2000ms tolerance",
			harness.AgentCoreSession{V: 1, ID: "s2", Harness: "pi", PID: os.Getpid(), PIDStartedMs: created + 1500, StartedAt: createdTime.Format(time.RFC3339Nano)},
			true,
		},
		{
			"within -2000ms tolerance",
			harness.AgentCoreSession{V: 1, ID: "s3", Harness: "pi", PID: os.Getpid(), PIDStartedMs: created - 1500, StartedAt: createdTime.Format(time.RFC3339Nano)},
			true,
		},
		{
			"outside +2000ms tolerance",
			harness.AgentCoreSession{V: 1, ID: "s4", Harness: "pi", PID: os.Getpid(), PIDStartedMs: created + 2500, StartedAt: createdTime.Format(time.RFC3339Nano)},
			false,
		},
		{
			"no pid_started_ms valid started_at",
			harness.AgentCoreSession{V: 1, ID: "s5", Harness: "pi", PID: os.Getpid(), StartedAt: createdTime.Add(time.Second).Format(time.RFC3339Nano)},
			true,
		},
		{
			"no pid_started_ms reused pid",
			harness.AgentCoreSession{V: 1, ID: "s6", Harness: "pi", PID: os.Getpid(), StartedAt: createdTime.Add(-time.Hour).Format(time.RFC3339Nano)},
			false,
		},
		{
			"dead pid",
			harness.AgentCoreSession{V: 1, ID: "s7", Harness: "pi", PID: 1 << 30, PIDStartedMs: created, StartedAt: createdTime.Format(time.RFC3339Nano)},
			false,
		},
	}
	procs := harness.Procs{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.s.Alive(procs); got != tc.want {
				t.Fatalf("Alive() = %v, want %v", got, tc.want)
			}
			if got := tc.s.Session().Alive(procs); got != tc.want {
				t.Fatalf("Session().Alive() = %v, want %v", got, tc.want)
			}
		})
	}

	sockDir, err := os.MkdirTemp("", "ac-ping-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "pi.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				line, err := bufio.NewReader(c).ReadBytes('\n')
				if err != nil {
					return
				}
				var req delivery.HealthPing
				if err := json.Unmarshal(bytes.TrimSpace(line), &req); err != nil {
					return
				}
				idle := true
				resp, _ := json.Marshal(delivery.HealthOK{
					V:         1,
					Type:      "health.ok",
					ID:        req.ID,
					OK:        true,
					PID:       os.Getpid(),
					SessionID: "pi-live-1",
					Harness:   "pi",
					Idle:      &idle,
				})
				_, _ = c.Write(append(resp, '\n'))
			}(conn)
		}
	}()

	live := harness.AgentCoreSession{
		V:             1,
		ID:            "pi-live-1",
		Harness:       "pi",
		PID:           os.Getpid(),
		PIDStartedMs:  created,
		Cwd:           "/repo",
		DeliverSocket: &sock,
		StartedAt:     createdTime.Format(time.RFC3339Nano),
	}
	if !live.Healthy(context.Background(), procs) {
		t.Fatal("Healthy() = false, want true")
	}

	mismatch := live
	mismatch.ID = "other-id"
	if mismatch.Healthy(context.Background(), procs) {
		t.Fatal("Healthy() with mismatched session_id = true, want false")
	}
}

func TestRunningFallsBackToNativeWhenV1EntryDead(t *testing.T) {
	deadCmd := exec.Command("true")
	if err := deadCmd.Run(); err != nil {
		t.Fatal(err)
	}
	deadPID := deadCmd.Process.Pid

	p, err := process.NewProcess(int32(os.Getpid()))
	if err != nil {
		t.Fatal(err)
	}
	created, err := p.CreateTime()
	if err != nil {
		t.Fatal(err)
	}

	configDir := t.TempDir()
	agentCoreDir := t.TempDir()
	ctx := harness.WithAgentCoreDir(harness.WithConfigDir(context.Background(), configDir), agentCoreDir)

	if err := os.MkdirAll(filepath.Join(configDir, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}
	nativeBody, err := json.Marshal(map[string]any{
		"pid":                 os.Getpid(),
		"sessionId":           "cc-live-native",
		"cwd":                 "/repo",
		"procStart":           time.UnixMilli(created).UTC().Format(time.ANSIC),
		"messagingSocketPath": "/tmp/native-cc.sock",
		"name":                "native-claude",
		"status":              "busy",
		"statusUpdatedAt":     time.Now().UnixMilli(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configDir, "sessions", "live.json"), nativeBody, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := harness.WriteAgentCoreSession(ctx, harness.AgentCoreSession{
		V:            1,
		ID:           "cc-live-native",
		Harness:      "claude-code",
		PID:          deadPID,
		PIDStartedMs: created,
		Cwd:          "/repo",
		StartedAt:    time.Now().UTC().Format(time.RFC3339Nano),
	}); err != nil {
		t.Fatal(err)
	}

	got, ok, err := harness.Running(ctx, "cc-live-native")
	if err != nil || !ok {
		t.Fatalf("Running() = %+v, %v, %v; want live native session", got, ok, err)
	}
	if got.PID != os.Getpid() || got.Socket != "/tmp/native-cc.sock" {
		t.Fatalf("Running() returned wrong session: %+v", got)
	}

	if _, err := harness.WriteAgentCoreSession(ctx, harness.AgentCoreSession{
		V:            1,
		ID:           "cc-dead-both",
		Harness:      "claude-code",
		PID:          deadPID,
		PIDStartedMs: created,
		Cwd:          "/repo",
		StartedAt:    time.Now().UTC().Format(time.RFC3339Nano),
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := harness.Running(ctx, "cc-dead-both"); err != nil || ok {
		t.Fatalf("Running(dead-both) = %v, %v; want false, nil", ok, err)
	}
}
