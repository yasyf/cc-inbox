package supervisor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/harness"
)

func TestJobUpChecksStateAndClaudePath(t *testing.T) {
	configDir := t.TempDir()
	jobDir := filepath.Join(configDir, "jobs", "372616f1")
	if err := os.MkdirAll(jobDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(jobDir, "state.json"), []byte(`{"state":"done"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, "claude"), []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}

	ctx := WithPath(harness.WithConfigDir(context.Background(), configDir), binDir)
	if up, err := JobUp(ctx, "372616f1"); err != nil || !up {
		t.Fatalf("JobUp(existing) = %v, %v; want true, nil", up, err)
	}
	if up, err := JobUp(ctx, "missing0"); err != nil || up {
		t.Fatalf("JobUp(missing) = %v, %v; want false, nil", up, err)
	}
	noClaude := WithPath(harness.WithConfigDir(context.Background(), configDir), t.TempDir())
	if up, err := JobUp(noClaude, "372616f1"); up || !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("JobUp(no claude) = %v, %v; want false, ErrNotFound", up, err)
	}
}

func TestTypeJobWaitsForPromptUnderPTYAndDetaches(t *testing.T) {
	defer func(to, s, rm, ts, tm, es, em time.Duration) {
		attachTimeout, attachSettle, attachRenderMax = to, s, rm
		attachTypeSettle, attachTypeMax, attachEnterSettle, attachEnterMax = ts, tm, es, em
	}(attachTimeout, attachSettle, attachRenderMax, attachTypeSettle, attachTypeMax, attachEnterSettle, attachEnterMax)
	attachTimeout = 5 * time.Second
	attachSettle = 40 * time.Millisecond
	attachRenderMax = time.Second
	attachTypeSettle = 30 * time.Millisecond
	attachTypeMax = 500 * time.Millisecond
	attachEnterSettle = 40 * time.Millisecond
	attachEnterMax = 500 * time.Millisecond

	configDir := t.TempDir()
	binDir := t.TempDir()
	outFile := filepath.Join(t.TempDir(), "out")
	pidFile := filepath.Join(t.TempDir(), "pid")
	script := fmt.Sprintf(`#!/bin/sh
[ -t 0 ] && [ -t 1 ] || exit 2
sleep 0.08
printf 'frame 1\n'
sleep 0.02
printf 'prompt> \n'
IFS= read -r line
printf '%%s|%%s|%%s|%%s\n' "$*" "$line" "$TERM" "$CLAUDE_CONFIG_DIR" > %q
printf '%%s\n' "$$" > %q
printf 'reconnecting\n'
exec sleep 60
`, outFile, pidFile)
	if err := os.WriteFile(filepath.Join(binDir, "claude"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}

	ctx := WithPath(harness.WithConfigDir(context.Background(), configDir), binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	start := time.Now()
	if err := TypeJob(ctx, "372616f1", "/mcp reconnect plugin:cc-inbox:channel"); err != nil {
		t.Fatalf("TypeJob() err = %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < 80*time.Millisecond || elapsed >= 3*time.Second {
		t.Fatalf("TypeJob() took %v; want prompt wait then prompt detach", elapsed)
	}
	got, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatal(err)
	}
	want := "attach 372616f1|/mcp reconnect plugin:cc-inbox:channel|xterm-256color|" + configDir + "\n"
	if string(got) != want {
		t.Fatalf("attach saw %q, want %q", string(got), want)
	}
	rawPID, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(rawPID)))
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("attach pid %d alive check = %v; want ESRCH", pid, err)
	}
}

func TestTypeJobTimesOutOnHungAttach(t *testing.T) {
	defer func(to time.Duration) { attachTimeout = to }(attachTimeout)
	attachTimeout = 150 * time.Millisecond

	binDir := t.TempDir()
	pidFile := filepath.Join(t.TempDir(), "pid")
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$$\" > %q\nexec sleep 60\n", pidFile)
	if err := os.WriteFile(filepath.Join(binDir, "claude"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	ctx := WithPath(context.Background(), binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	start := time.Now()
	err := TypeJob(ctx, "372616f1", "/mcp reconnect plugin:cc-inbox:channel")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("TypeJob(hung) err = %v; want DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed >= 3*time.Second {
		t.Fatalf("TypeJob(hung) took %v; want bounded timeout", elapsed)
	}
	if rawPID, err := os.ReadFile(pidFile); err == nil {
		if pid, err := strconv.Atoi(strings.TrimSpace(string(rawPID))); err == nil {
			if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
				t.Fatalf("hung attach pid %d alive check = %v; want ESRCH", pid, err)
			}
		}
	}
}

func TestTypeJobErrorsWhenAttachExitsBeforePrompt(t *testing.T) {
	binDir := t.TempDir()
	script := "#!/bin/sh\nprintf 'No session matching deadbeef\\n' >&2\nexit 1\n"
	if err := os.WriteFile(filepath.Join(binDir, "claude"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	ctx := WithPath(context.Background(), binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	err := TypeJob(ctx, "deadbeef", "/mcp reconnect plugin:cc-inbox:channel")
	if err == nil || !strings.Contains(err.Error(), "No session matching deadbeef") {
		t.Fatalf("TypeJob(exit) err = %v; want output naming the failed attach", err)
	}
}
