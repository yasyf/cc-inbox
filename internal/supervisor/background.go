package supervisor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/creack/pty"
	"golang.org/x/sys/unix"

	"github.com/yasyf/cc-inbox/internal/harness"
)

type pathKey struct{}

var (
	attachTimeout     = 20 * time.Second
	attachSettle      = 500 * time.Millisecond
	attachRenderMax   = 4 * time.Second
	attachTypeSettle  = 300 * time.Millisecond
	attachTypeMax     = time.Second
	attachEnterSettle = 500 * time.Millisecond
	attachEnterMax    = 3 * time.Second
)

const ptyTailLimit = 64 * 1024

func WithPath(ctx context.Context, path string) context.Context {
	return context.WithValue(ctx, pathKey{}, path)
}

func JobUp(ctx context.Context, job string) (bool, error) {
	sessions, err := harness.Dir(ctx)
	if err != nil {
		return false, err
	}
	_, err = os.Stat(filepath.Join(filepath.Dir(sessions), "jobs", job, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("stat job %s: %w", job, err)
	}
	if _, err := findClaude(ctx); err != nil {
		return false, err
	}
	return true, nil
}

func TypeJob(ctx context.Context, job, line string) error {
	bin, err := findClaude(ctx)
	if err != nil {
		return err
	}
	attachCtx, cancel := context.WithTimeout(ctx, attachTimeout)
	defer cancel()

	cmd := exec.CommandContext(attachCtx, bin, "attach", job) //nolint:gosec // G204: bin is claude resolved from PATH and job is a background job id.
	cmd.Env = attachEnv(ctx)
	cmd.Cancel = func() error {
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	ptmx, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: 40, Cols: 120})
	if err != nil {
		return fmt.Errorf("start claude attach %s: %w", job, err)
	}
	reader := startPTYReader(ptmx)

	var done bool
	finish := func(kill bool) error {
		if done {
			return nil
		}
		done = true
		if kill {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		_ = ptmx.Close()
		waitErr := cmd.Wait()
		<-reader.done
		return waitErr
	}
	defer func() { _ = finish(true) }()

	closed, err := reader.waitSettled(attachCtx, true, attachSettle, attachRenderMax)
	if err != nil {
		return fmt.Errorf("wait for claude attach %s prompt: %w", job, err)
	}
	if closed {
		return attachExited(job, "before prompt", finish(false), reader.output())
	}

	if _, err := ptmx.Write([]byte(line)); err != nil {
		return fmt.Errorf("write to claude attach %s: %w", job, err)
	}
	closed, err = reader.waitSettled(attachCtx, false, attachTypeSettle, attachTypeMax)
	if err != nil {
		return fmt.Errorf("wait after typing into claude attach %s: %w", job, err)
	}
	if closed {
		return attachExited(job, "while typing", finish(false), reader.output())
	}

	if _, err := ptmx.Write([]byte("\r")); err != nil {
		return fmt.Errorf("submit to claude attach %s: %w", job, err)
	}
	closed, err = reader.waitSettled(attachCtx, false, attachEnterSettle, attachEnterMax)
	if err != nil {
		return fmt.Errorf("wait after submitting to claude attach %s: %w", job, err)
	}
	if closed {
		if waitErr := finish(false); waitErr != nil {
			return attachExited(job, "after submit", waitErr, reader.output())
		}
		return nil
	}
	_ = finish(true)
	return nil
}

func findClaude(ctx context.Context) (string, error) {
	pathEnv, hasPath := ctx.Value(pathKey{}).(string)
	if !hasPath || pathEnv == "" {
		return exec.LookPath("claude")
	}
	for _, dir := range filepath.SplitList(pathEnv) {
		if dir == "" || !filepath.IsAbs(dir) || slices.Contains(strings.Split(dir, string(filepath.Separator)), "..") {
			continue
		}
		candidate := filepath.Join(filepath.Clean(dir), "claude")
		var st unix.Stat_t
		if unix.Stat(candidate, &st) == nil && st.Mode&unix.S_IFMT == unix.S_IFREG && unix.Access(candidate, unix.X_OK) == nil {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("claude: %w", exec.ErrNotFound)
}

func attachEnv(ctx context.Context) []string {
	configDir, hasConfig := harness.ConfigDir(ctx)
	pathEnv, hasPath := ctx.Value(pathKey{}).(string)
	hasPath = hasPath && pathEnv != ""
	env := slices.DeleteFunc(os.Environ(), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		if name == "TERM" {
			return true
		}
		if hasConfig && name == "CLAUDE_CONFIG_DIR" {
			return true
		}
		if hasPath && name == "PATH" {
			return true
		}
		return false
	})
	env = append(env, "TERM=xterm-256color")
	if hasConfig && configDir != "" {
		env = append(env, "CLAUDE_CONFIG_DIR="+configDir)
	}
	if hasPath {
		env = append(env, "PATH="+pathEnv)
	}
	return env
}

func attachExited(job, when string, waitErr error, out string) error {
	if waitErr != nil && out != "" {
		return fmt.Errorf("claude attach %s exited %s: %w: %s", job, when, waitErr, out)
	}
	if waitErr != nil {
		return fmt.Errorf("claude attach %s exited %s: %w", job, when, waitErr)
	}
	if out != "" {
		return fmt.Errorf("claude attach %s exited %s: %s", job, when, out)
	}
	return fmt.Errorf("claude attach %s exited %s", job, when)
}

type ptyReader struct {
	mu     sync.Mutex
	total  int
	buf    []byte
	notify chan struct{}
	done   chan struct{}
}

func startPTYReader(ptmx *os.File) *ptyReader {
	r := &ptyReader{
		notify: make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
	go func() {
		defer close(r.done)
		buf := make([]byte, 4096)
		for {
			n, err := ptmx.Read(buf)
			if n > 0 {
				r.append(buf[:n])
			}
			if err != nil {
				return
			}
		}
	}()
	return r
}

func (r *ptyReader) append(p []byte) {
	r.mu.Lock()
	r.total += len(p)
	if len(p) >= ptyTailLimit {
		r.buf = append(r.buf[:0], p[len(p)-ptyTailLimit:]...)
	} else {
		if overflow := len(r.buf) + len(p) - ptyTailLimit; overflow > 0 {
			copy(r.buf, r.buf[overflow:])
			r.buf = r.buf[:len(r.buf)-overflow]
		}
		r.buf = append(r.buf, p...)
	}
	r.mu.Unlock()
	select {
	case r.notify <- struct{}{}:
	default:
	}
}

func (r *ptyReader) totalRead() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.total
}

func (r *ptyReader) output() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return string(bytes.TrimSpace(r.buf))
}

func (r *ptyReader) waitSettled(ctx context.Context, needOutput bool, settle, maxWait time.Duration) (bool, error) {
	for needOutput && r.totalRead() == 0 {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-r.done:
			return true, nil
		case <-r.notify:
		}
	}

	quiet := time.NewTimer(settle)
	defer quiet.Stop()
	limit := time.NewTimer(maxWait)
	defer limit.Stop()
	seen := r.totalRead()

	for {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-r.done:
			return true, nil
		case <-r.notify:
			if cur := r.totalRead(); cur > seen {
				seen = cur
				quiet.Reset(settle)
			}
		case <-quiet.C:
			return false, nil
		case <-limit.C:
			return false, nil
		}
	}
}
