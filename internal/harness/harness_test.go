package harness_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/process"

	"github.com/yasyf/cc-inbox/internal/harness"
)

func TestSessionsReadsRegistry(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "14575.json", `{"pid":14575,"sessionId":"bf929897-c36e","cwd":"/w/a","procStart":"Wed Sep 30 17:36:07 2026","kind":"interactive","messagingSocketPath":"/tmp/cc-socks/14575.sock","name":"a-c6","status":"idle","statusUpdatedAt":1790830196802}`)
	write(t, dir, "14575.key", "not json")
	write(t, dir, "99.json", `{"pid":99,"sessionId":"other","name":"b-01"}`)
	got, err := harness.Sessions(dir)
	if err != nil {
		t.Fatal(err)
	}
	a := got["bf929897-c36e"]
	if len(got) != 2 || a.PID != 14575 || a.Name != "a-c6" || a.Cwd != "/w/a" || a.Status != "idle" || a.Address() != "uds:/tmp/cc-socks/14575.sock" || got["other"].Address() != "" {
		t.Fatalf("Sessions() = %+v", got)
	}
	if missing, err := harness.Sessions(filepath.Join(dir, "nope")); err != nil || len(missing) != 0 {
		t.Fatalf("Sessions(missing) = %v, %v", missing, err)
	}
	write(t, dir, "57786.json", `{"pid":57786,"sessionId":"half`)
	if got, err := harness.Sessions(dir); err != nil || len(got) != 2 {
		t.Fatalf("Sessions() with a half-written file = %v, %v; want the two whole files and no error", got, err)
	}
}

func TestAlive(t *testing.T) {
	p, err := process.NewProcess(int32(os.Getpid())) //nolint:gosec // G115: OS pids fit in int32.
	if err != nil {
		t.Fatal(err)
	}
	created, err := p.CreateTime()
	if err != nil {
		t.Fatal(err)
	}
	start := time.UnixMilli(created).UTC()
	tests := []struct {
		name string
		s    harness.Session
		want bool
	}{
		{"this process", harness.Session{PID: os.Getpid(), ProcStart: start.Format(time.ANSIC)}, true},
		{"a reused pid", harness.Session{PID: os.Getpid(), ProcStart: start.Add(-time.Hour).Format(time.ANSIC)}, false},
		{"local time instead of UTC", harness.Session{PID: os.Getpid(), ProcStart: start.In(time.FixedZone("PDT", -7*3600)).Format(time.ANSIC)}, false},
		{"unparseable start", harness.Session{PID: os.Getpid(), ProcStart: "yesterday"}, false},
		{"no process", harness.Session{PID: 1 << 30, ProcStart: start.Format(time.ANSIC)}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.s.Alive(harness.Procs{}); got != tt.want {
				t.Errorf("Alive() = %v, want %v", got, tt.want)
			}
		})
	}
	procs := harness.Procs{}
	if !procs.Alive(os.Getpid(), created) || procs.Alive(os.Getpid(), created+1) || procs.Alive(0, 0) {
		t.Fatal("Procs.Alive() does not match on the exact create time")
	}
}

func TestAliveReadsLinuxRegistryTicks(t *testing.T) {
	stat, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		t.Skip("no /proc on this platform")
	}
	text := string(stat)
	ticks := strings.Fields(text[strings.LastIndex(text, ")")+1:])[19]
	if !(harness.Session{PID: os.Getpid(), ProcStart: ticks}).Alive(harness.Procs{}) {
		t.Errorf("a live process with procStart %q reads as gone", ticks)
	}
	if (harness.Session{PID: os.Getpid(), ProcStart: ticks + "0"}).Alive(harness.Procs{}) {
		t.Error("a reused pid with other ticks reads as alive")
	}
	if (harness.Session{PID: 1 << 30, ProcStart: ticks}).Alive(harness.Procs{}) {
		t.Error("a gone process reads as alive")
	}
	if (harness.Session{PID: 1 << 30, ProcStart: ""}).Alive(harness.Procs{}) {
		t.Error("a gone process with no procStart reads as alive")
	}
}

func write(t *testing.T, dir, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestRecentSessionsKeepsAReadForItsSpan(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "one.json", `{"sessionId":"one"}`)
	harness.KeepSessions(time.Hour)
	t.Cleanup(func() { harness.KeepSessions(0) })
	first, err := harness.RecentSessions(dir)
	if err != nil || len(first) != 1 {
		t.Fatalf("first read = %v, %v", first, err)
	}
	write(t, dir, "two.json", `{"sessionId":"two"}`)
	if kept, err := harness.RecentSessions(dir); err != nil || len(kept) != 1 {
		t.Errorf("read inside the span = %v, %v; want the first read", kept, err)
	}
	harness.KeepSessions(0)
	if fresh, err := harness.RecentSessions(dir); err != nil || len(fresh) != 2 {
		t.Errorf("read with no span = %v, %v; want both files", fresh, err)
	}
}

func TestRecentSessionsGivesEachCallerItsOwnMap(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "one.json", `{"sessionId":"one"}`)
	harness.KeepSessions(time.Hour)
	t.Cleanup(func() { harness.KeepSessions(0) })
	first, err := harness.RecentSessions(dir)
	if err != nil {
		t.Fatal(err)
	}
	delete(first, "one")
	second, err := harness.RecentSessions(dir)
	if err != nil || len(second) != 1 {
		t.Errorf("after a caller deleted from its map = %v, %v; want the session", second, err)
	}
}

func TestJobFlagsReadsRespawnFlagsFromConfigDir(t *testing.T) {
	configDir := t.TempDir()
	sessionsDir := filepath.Join(configDir, "sessions")
	jobDir := filepath.Join(configDir, "jobs", "6932b560")
	for _, dir := range []string{sessionsDir, jobDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	write(t, sessionsDir, "7668.json", `{"pid":7668,"sessionId":"6932b560-6458-4c10-b901-52e6c3fc90f5","kind":"bg"}`)
	write(t, jobDir, "state.json", `{"respawnFlags":["--name","lane-1","--channels","plugin:cc-inbox@cc-inbox"]}`)
	ctx := harness.WithConfigDir(context.Background(), configDir)
	got, err := harness.JobFlags(ctx, 7668)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"--name", "lane-1", "--channels", "plugin:cc-inbox@cc-inbox"}
	if !slices.Equal(got, want) {
		t.Fatalf("JobFlags() = %q, want %q", got, want)
	}
	if _, err := harness.JobFlags(ctx, 9999); err == nil {
		t.Fatal("JobFlags() for a missing session succeeded")
	}
	write(t, sessionsDir, "7669.json", `{"pid":7669,"sessionId":"1cda365a-6557-423b-a3c5-c87646f48c70"}`)
	if _, err := harness.JobFlags(ctx, 7669); err == nil {
		t.Fatal("JobFlags() for a missing job state succeeded")
	}
}

func TestJobIdentifiesBackgroundJobs(t *testing.T) {
	configDir := t.TempDir()
	sessionsDir := filepath.Join(configDir, "sessions")
	for _, dir := range []string{
		sessionsDir,
		filepath.Join(configDir, "jobs", "372616f1"),
		filepath.Join(configDir, "jobs", "abcd1234"),
		filepath.Join(configDir, "jobs", "99998888"),
	} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	write(t, sessionsDir, "1001.json", `{"pid":1001,"sessionId":"deadbeef-0000-0000-0000-000000000000","jobId":"372616f1","kind":"bg"}`)
	write(t, filepath.Join(configDir, "jobs", "372616f1"), "state.json", `{"state":"done"}`)
	write(t, sessionsDir, "1002.json", `{"pid":1002,"sessionId":"abcd1234-5678-0000-0000-000000000000","kind":"bg"}`)
	write(t, filepath.Join(configDir, "jobs", "abcd1234"), "state.json", `{"state":"working"}`)
	write(t, sessionsDir, "1003.json", `{"pid":1003,"sessionId":"99998888-0000-0000-0000-000000000000","kind":"interactive"}`)
	write(t, filepath.Join(configDir, "jobs", "99998888"), "state.json", `{"state":"done"}`)
	write(t, sessionsDir, "1004.json", `{"pid":1004,"sessionId":"11112222-0000-0000-0000-000000000000","kind":"bg"}`)

	if dir, given := harness.ConfigDir(context.Background()); given || dir != "" {
		t.Fatalf("ConfigDir(empty) = %q, %v; want empty, false", dir, given)
	}
	ctx := harness.WithConfigDir(context.Background(), configDir)
	if dir, given := harness.ConfigDir(ctx); !given || dir != configDir {
		t.Fatalf("ConfigDir(set) = %q, %v; want %q, true", dir, given, configDir)
	}

	tests := []struct {
		name    string
		pid     int
		wantJob string
		wantOK  bool
	}{
		{"bg with explicit jobId", 1001, "372616f1", true},
		{"bg with sessionId prefix", 1002, "abcd1234", true},
		{"interactive session", 1003, "", false},
		{"bg without state file", 1004, "", false},
		{"missing session file", 9999, "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok, err := harness.Job(ctx, tt.pid)
			if err != nil {
				t.Fatalf("Job(%d) err = %v", tt.pid, err)
			}
			if ok != tt.wantOK || got != tt.wantJob {
				t.Fatalf("Job(%d) = %q, %v; want %q, %v", tt.pid, got, ok, tt.wantJob, tt.wantOK)
			}
		})
	}
}

func TestTranscriptAndRunningUseClaudeCodeFallbacks(t *testing.T) {
	configDir := t.TempDir()
	sessionsDir := filepath.Join(configDir, "sessions")
	projectDir := filepath.Join(configDir, "projects", "work")
	for _, dir := range []string{sessionsDir, projectDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	ctx := harness.WithConfigDir(t.Context(), configDir)
	if _, err := harness.Transcript(ctx, "missing"); !errors.Is(err, harness.ErrNoTranscript) {
		t.Fatalf("Transcript(missing) err = %v, want ErrNoTranscript", err)
	}
	wantTranscript := filepath.Join(projectDir, "s-live.jsonl")
	write(t, projectDir, "s-live.jsonl", "")
	gotTranscript, err := harness.Transcript(ctx, "s-live")
	if err != nil || gotTranscript != wantTranscript {
		t.Fatalf("Transcript(s-live) = %q, %v; want %q", gotTranscript, err, wantTranscript)
	}

	p, err := process.NewProcess(int32(os.Getpid()))
	if err != nil {
		t.Fatal(err)
	}
	created, err := p.CreateTime()
	if err != nil {
		t.Fatal(err)
	}
	start := time.UnixMilli(created).UTC().Format(time.ANSIC)
	deadPID := 1 << 30
	write(t, sessionsDir, fmt.Sprintf("%d.json", os.Getpid()), fmt.Sprintf(`{"pid":%d,"sessionId":"s-live","cwd":"/w/live","procStart":%q,"messagingSocketPath":"/tmp/live.sock","name":"live-cc","status":"idle"}`, os.Getpid(), start))
	write(t, sessionsDir, fmt.Sprintf("%d.json", deadPID), fmt.Sprintf(`{"pid":%d,"sessionId":"s-dead","cwd":"/w/dead","procStart":%q,"name":"dead-cc"}`, deadPID, start))

	got, ok, err := harness.Running(ctx, "s-live")
	if err != nil || !ok || got.PID != os.Getpid() || got.Name != "live-cc" || got.Address() != "uds:/tmp/live.sock" {
		t.Fatalf("Running(s-live) = %+v, %v, %v", got, ok, err)
	}
	if _, ok, err := harness.Running(ctx, "s-dead"); err != nil || ok {
		t.Fatalf("Running(s-dead) = %v, %v; want false, nil", ok, err)
	}
	if _, ok, err := harness.Running(ctx, "s-missing"); err != nil || ok {
		t.Fatalf("Running(s-missing) = %v, %v; want false, nil", ok, err)
	}
}
