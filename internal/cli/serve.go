package cli

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"github.com/yasyf/cc-interact/delivery"
	"github.com/yasyf/cc-interact/procs"
	"github.com/yasyf/daemonkit"

	"github.com/yasyf/cc-inbox/internal/daemon"
	"github.com/yasyf/cc-inbox/internal/harness"
	"github.com/yasyf/cc-inbox/internal/hook"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/version"
)

func newServeCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "serve",
		Short: "Start or reuse the cci daemon, which serves read-only JSON over HTTP from a hot store",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ensured, err := ensureDaemon(cmd.Context(), 60*time.Second)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "cci daemon pid %d serving http://%s/v1\n", ensured.After.PID, daemon.Addr)
			return err
		},
	}
}

func newSuperviseCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "supervise",
		Short: "Supervise the cci daemon in the foreground on a linux host with no launchd, as its container entrypoint or service-manager entry",
		Long: "Supervise runs the daemon's supervisor in the foreground and starts the daemon under it, which serves HTTP and keeps every joined relay mesh pushing and pulling, retrying failures with backoff. " +
			"Run it wherever the host starts long-lived processes; restarted after a reboot, it resumes the daemon. It runs on linux only.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runSupervisor(cmd.Context())
		},
	}
}

func newUpgradeCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "upgrade",
		Short: "Upgrade every cci install on this machine, then move the daemon onto the newest one",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			roots, err := version.DefaultRoots()
			if err != nil {
				return err
			}
			lines, err := roots.UpgradeCommands(os.Getenv("PATH"))
			if err != nil {
				return err
			}
			for _, line := range lines {
				if line == version.CaskUpgrade {
					if err := version.ProveRelease(cmd.Context(), releaseStartBound); err != nil {
						return err
					}
				}
				if err := runUpgradeStep(cmd, line); err != nil {
					return err
				}
			}
			newest, err := roots.Newest()
			if err != nil {
				return err
			}
			for _, path := range version.Standalone(os.Getenv("PATH")) {
				out, err := exec.CommandContext(cmd.Context(), path, "--version").Output() //nolint:gosec // G204: a standalone cci found on PATH.
				if err != nil {
					return fmt.Errorf("%s --version: %w", path, err)
				}
				if v := strings.TrimSpace(string(out)); version.Newer(v, newest.Version) {
					newest = version.Install{Path: path, Version: v}
				}
			}
			if newest.Path == "" {
				return errors.New("no cci install found to serve from")
			}
			return runShown(cmd, exec.Command(newest.Path, "serve")) //nolint:gosec // G204: an install path cci found.
		},
	}
}

const releaseStartBound = time.Minute

func runUpgradeStep(cmd *cobra.Command, line string) error {
	return runShown(cmd, exec.Command("/bin/sh", "-c", line)) //nolint:gosec // G204: an upgrade command cci composed.
}

func runShown(cmd *cobra.Command, c *exec.Cmd) error {
	line := strings.Join(c.Args, " ")
	if _, err := fmt.Fprintf(cmd.ErrOrStderr(), "$ %s\n", line); err != nil {
		return err
	}
	c.Stdout = cmd.OutOrStdout()
	c.Stderr = cmd.ErrOrStderr()
	c.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := c.Run(); err != nil {
		return fmt.Errorf("%s: %w", line, err)
	}
	return nil
}

func runDetached(ctx context.Context, c *exec.Cmd) error {
	c.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := c.Start(); err != nil {
		return err
	}
	exited := make(chan error, 1)
	go func() { exited <- c.Wait() }()
	select {
	case err := <-exited:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func ensureDaemon(ctx context.Context, timeout time.Duration) (daemonkit.Ensured, error) {
	d, err := daemon.Definition()
	if err != nil {
		return daemonkit.Ensured{}, err
	}
	client, err := daemonkit.Open(d)
	if err != nil {
		return daemonkit.Ensured{}, fmt.Errorf("open cci daemon: %w", err)
	}
	home, err := store.Home()
	if err != nil {
		return daemonkit.Ensured{}, err
	}
	held, err := daemon.Hold(home)
	if err != nil {
		return daemonkit.Ensured{}, fmt.Errorf("hold the cci daemon's listener: %w", err)
	}
	defer func() { _ = held.Close() }()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ensured, err := client.Ensure(ctx)
	if err != nil {
		return daemonkit.Ensured{}, fmt.Errorf("ensure cci daemon: %w", err)
	}
	return ensured, nil
}

func ensureNewestDaemon(ctx context.Context) error {
	roots, err := version.DefaultRoots()
	if err != nil {
		return err
	}
	newest, err := roots.Newest()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if version.IsRelease(version.String()) && version.Newer(newest.Version, version.String()) {
		return runDetached(ctx, exec.Command(newest.Path, "serve")) //nolint:gosec // G204: a cci install under the plugin cache or Caskroom.
	}
	_, err = ensureDaemon(ctx, 10*time.Second)
	return err
}

func newDaemonCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "daemon", Short: "The daemonkit-managed cci daemon", Hidden: true}
	var (
		addr        string
		toolsSocket string
	)
	run := &cobra.Command{
		Use:  "run",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			d, err := daemon.Definition()
			if err != nil {
				return err
			}
			home, err := store.Home()
			if err != nil {
				return err
			}
			ln, err := daemon.Listen(home, addr)
			if err != nil {
				return err
			}
			rt := daemon.New(home, ln, func(ctx context.Context, st *store.Store) (daemon.ReadAPI, error) {
				return NativeReadHandler(ctx, st, home)
			})
			rt.ServeCommands(ServeCommands)
			rt.ServeTools(ServeTools(toolsSocket))
			_, err = daemonkit.Serve(cmd.Context(), d, rt.Start)
			return cmp.Or(err, rt.Err())
		},
	}
	run.Flags().StringVar(&addr, "addr", daemon.Addr, "HTTP listener address")
	run.Flags().StringVar(&toolsSocket, "tools-socket", "", "Agent Core Protocol v1 tools UDS path")
	cmd.AddCommand(run)
	return cmd
}

func newHookCmd() *cobra.Command {
	cmd := &cobra.Command{Use: "hook", Short: "Claude Code hook entry points (read the hook payload on stdin)", Hidden: true}
	cmd.AddCommand(
		&cobra.Command{
			Use:  "type-reconnect <orca> <terminal>",
			Args: cobra.ExactArgs(2),
			RunE: func(cmd *cobra.Command, args []string) error {
				orca := func(ctx context.Context, argv ...string) (string, error) {
					out, err := exec.CommandContext(ctx, args[0], argv...).Output() //nolint:gosec // G204: the orca CLI the session announced.
					return string(out), err
				}
				return hook.TypeReconnect(cmd.Context(), orca, args[1], func() { time.Sleep(reconnectPause) })
			},
		},
		&cobra.Command{
			Use:  "session-start",
			Args: cobra.NoArgs,
			RunE: withHookStore(sessionStartBudget, func(cmd *cobra.Command, st *store.Store, _ []string) error {
				p, err := hook.Read(cmd.InOrStdin())
				if err != nil {
					return err
				}
				recordCursorLease(cmd.Context(), st, p)
				window, windowErr := thisWindow(cmd.Context())
				if windowErr == nil {
					writeSessionRegistryEntry(cmd.Context(), p, window)
				}
				if err := hook.SessionStart(cmd.Context(), st, p, window, windowErr == nil && channelsOn(cmd.Context(), window.PID), cmd.OutOrStdout()); err != nil {
					return err
				}
				if getenv(cmd.Context(), homeEnv) == "" {
					if err := errors.Join(windowErr, ensureNewestDaemon(cmd.Context())); err != nil {
						slog.Warn("cci session-start delivered its records but could not refresh the daemon", "err", err)
					}
				}
				return nil
			}),
		},
		&cobra.Command{
			Use:  "announce",
			Args: cobra.NoArgs,
			RunE: withHookStore(hookRunBudget, func(cmd *cobra.Command, st *store.Store, _ []string) error {
				p, err := hook.Read(cmd.InOrStdin())
				if err != nil {
					return err
				}
				recordCursorLease(cmd.Context(), st, p)
				window, err := thisWindow(cmd.Context())
				if err != nil && !p.IsCursor() {
					return err
				}
				if err == nil {
					writeSessionRegistryEntry(cmd.Context(), p, window)
				}
				_, err = peers.Announce(cmd.Context(), st, peers.Options{Session: p.SessionID, Window: window, Cwd: p.Cwd})
				return err
			}),
		},
		&cobra.Command{
			Use:  "cursor-lease",
			Args: cobra.NoArgs,
			RunE: withHookStore(hookRunBudget, func(cmd *cobra.Command, st *store.Store, _ []string) error {
				p, err := hook.Read(cmd.InOrStdin())
				if err != nil {
					return err
				}
				if p.SessionID == "" || p.Cwd == "" {
					return nil
				}
				recordCursorLease(cmd.Context(), st, p)
				if _, err := peers.Announce(cmd.Context(), st, peers.Options{Session: p.SessionID, Cwd: p.Cwd}); err != nil {
					slog.Debug("cci cursor-lease announce failed", "session", p.SessionID, "err", err)
				}
				if p.Event == "sessionStart" || p.Event == "SessionStart" {
					return json.NewEncoder(cmd.OutOrStdout()).Encode(map[string]any{
						"env": map[string]string{cciSessionEnv: p.SessionID},
					})
				}
				return nil
			}),
		},
		&cobra.Command{
			Use:  "post-tool-use",
			Args: cobra.NoArgs,
			RunE: withHookStore(hookRunBudget, func(cmd *cobra.Command, st *store.Store, _ []string) error {
				p, err := hook.Read(cmd.InOrStdin())
				if err != nil {
					return err
				}
				recordCursorLease(cmd.Context(), st, p)
				return hook.PostToolUse(cmd.Context(), st, p, func() (store.Window, error) { return thisWindow(cmd.Context()) }, cmd.OutOrStdout())
			}),
		},
		&cobra.Command{
			Use:  "stop",
			Args: cobra.NoArgs,
			RunE: withHookStore(hookRunBudget, func(cmd *cobra.Command, st *store.Store, _ []string) error {
				p, err := hook.Read(cmd.InOrStdin())
				if err != nil {
					return err
				}
				recordCursorLease(cmd.Context(), st, p)
				return hook.Stop(cmd.Context(), st, p, cmd.OutOrStdout())
			}),
		},
		&cobra.Command{
			Use:  "subagent-stop",
			Args: cobra.NoArgs,
			RunE: withHookStore(hookRunBudget, func(cmd *cobra.Command, st *store.Store, _ []string) error {
				p, err := hook.Read(cmd.InOrStdin())
				if err != nil {
					return err
				}
				return hook.SubagentStop(cmd.Context(), st, p, cmd.OutOrStdout())
			}),
		},
		&cobra.Command{
			Use:  "task-stop",
			Args: cobra.NoArgs,
			RunE: withHookStore(hookRunBudget, func(cmd *cobra.Command, st *store.Store, _ []string) error {
				p, err := hook.Read(cmd.InOrStdin())
				if err != nil {
					return err
				}
				return hook.TaskStop(cmd.Context(), st, p)
			}),
		},
		&cobra.Command{
			Use:  "stop-failure",
			Args: cobra.NoArgs,
			RunE: withHookStore(hookRunBudget, func(cmd *cobra.Command, st *store.Store, _ []string) error {
				p, err := hook.Read(cmd.InOrStdin())
				if err != nil {
					return err
				}
				return hook.StopFailure(cmd.Context(), st, p)
			}),
		},
		&cobra.Command{
			Use:  "session-end",
			Args: cobra.NoArgs,
			RunE: withHookStore(hookRunBudget, func(cmd *cobra.Command, st *store.Store, _ []string) error {
				p, err := hook.Read(cmd.InOrStdin())
				if err != nil {
					return err
				}
				removeSessionRegistryEntry(cmd.Context(), p)
				return hook.SessionEnd(cmd.Context(), st, p)
			}),
		},
		newPromptHookCmd(),
	)
	return cmd
}

func sameWindowProcess(existing harness.AgentCoreSession, window store.Window) bool {
	return existing.PID == window.PID && harness.PIDStartMatches(existing.PIDStartedMs, window.Started)
}

func sessionHarness(w procs.Window, p hook.Payload, existing harness.AgentCoreSession, hasExisting bool, window store.Window) string {
	if w.Harness != procs.HarnessNone {
		return string(w.Harness)
	}
	if p.Harness != "" {
		return p.Harness
	}
	if hasExisting && sameWindowProcess(existing, window) {
		return existing.Harness
	}
	return ""
}

func claudeNativeName(ctx context.Context, sessionID string) string {
	claudeDir, err := harness.Dir(ctx)
	if err != nil {
		return ""
	}
	native, err := harness.Sessions(claudeDir)
	if err != nil {
		return ""
	}
	return native[sessionID].Name
}

func writeSessionRegistryEntry(ctx context.Context, p hook.Payload, window store.Window) {
	if p.SessionID == "" || p.AgentID != "" || p.IsCursor() || window.PID <= 0 {
		return
	}
	w := callerWindow(ctx)
	if w.PID > 0 && w.PID != window.PID {
		return
	}
	existing, hasExisting, err := harness.AgentCoreSessionByID(ctx, p.SessionID)
	if err != nil {
		hasExisting = false
	}
	h := sessionHarness(w, p, existing, hasExisting, window)
	if h == "" {
		return
	}
	dir := p.Cwd
	if dir == "" {
		dir, _ = getwd(ctx)
	}
	if dir == "" {
		return
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	sameLive := hasExisting && existing.Harness == h && sameWindowProcess(existing, window)
	var entry harness.AgentCoreSession
	if sameLive {
		entry = existing
	}
	entry.V = delivery.ProtocolVersion
	entry.ID = p.SessionID
	entry.Harness = h
	entry.PID = window.PID
	entry.PIDStartedMs = window.Started
	entry.Cwd = dir
	if entry.StartedAt == "" {
		entry.StartedAt = now
	}
	entry.UpdatedAt = now
	if p.TranscriptPath != "" {
		sf := p.TranscriptPath
		entry.SessionFile = &sf
	}
	if entry.Name == "" && h == string(procs.HarnessClaude) {
		entry.Name = claudeNativeName(ctx, p.SessionID)
	}
	if _, err := harness.WriteAgentCoreSession(ctx, entry); err != nil {
		slog.Warn("cci: write agent-core session registry", "session", p.SessionID, "err", err)
	}
}

func removeSessionRegistryEntry(ctx context.Context, p hook.Payload) {
	if p.SessionID == "" || p.AgentID != "" || p.IsCursor() {
		return
	}
	window, err := thisWindow(ctx)
	if err != nil || window.PID <= 0 {
		return
	}
	w := callerWindow(ctx)
	if w.PID > 0 && w.PID != window.PID {
		return
	}
	existing, ok, err := harness.AgentCoreSessionByID(ctx, p.SessionID)
	if err != nil || !ok {
		return
	}
	h := sessionHarness(w, p, existing, true, window)
	if h == "" || existing.Harness != h {
		return
	}
	if !sameWindowProcess(existing, window) {
		return
	}
	if err := harness.RemoveAgentCoreSession(ctx, p.SessionID); err != nil {
		slog.Warn("cci: remove agent-core session registry", "session", p.SessionID, "err", err)
	}
}

const (
	hookBudget         = 2 * time.Second
	hookRunBudget      = 6 * time.Second
	sessionStartBudget = 11 * time.Second
)

func withHookStore(budget time.Duration, fn func(cmd *cobra.Command, st *store.Store, args []string) error) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, args []string) error {
		err := runHook(cmd, args, budget, fn)
		if errors.Is(err, store.ErrNeedsInit) || store.Busy(err) || errors.Is(err, store.ErrUnconfirmed) {
			slog.Debug("cci hook skipped a store it could not reach in time", "hook", cmd.Name(), "err", err)
			return nil
		}
		return err
	}
}

func runHook(cmd *cobra.Command, args []string, budget time.Duration, fn func(cmd *cobra.Command, st *store.Store, args []string) error) error {
	ctx, cancel := context.WithTimeout(cmd.Context(), budget)
	defer cancel()
	connectCtx, cancelConnect := context.WithTimeout(ctx, hookBudget)
	st, release, err := hookStore(connectCtx)
	cancelConnect()
	if err != nil {
		return err
	}
	defer release()
	cmd.SetContext(ctx)
	if err := fn(cmd, st, args); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("%w: %w", store.ErrBusy, err)
		}
		return err
	}
	return nil
}

func hookStore(ctx context.Context) (*store.Store, func(), error) {
	if inv := invoked(ctx); inv != nil {
		return inv.st, func() {}, nil
	}
	st, err := connectStore(ctx)
	if err != nil {
		return nil, nil, err
	}
	return st, func() { _ = st.Close() }, nil
}

func newPromptHookCmd() *cobra.Command {
	return &cobra.Command{
		Use:  "prompt",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			payload, err := io.ReadAll(cmd.InOrStdin())
			if err != nil {
				return fmt.Errorf("read hook payload: %w", err)
			}
			p, err := hook.Read(bytes.NewReader(payload))
			if err != nil {
				return err
			}
			at := time.Now()
			done := make(chan error, 1)
			go func() { done <- prompt(cmd.Context(), p, at) }()
			select {
			case err := <-done:
				if !errors.Is(err, store.ErrNeedsInit) && !store.Busy(err) && !errors.Is(err, store.ErrUnconfirmed) {
					return err
				}
			case <-time.After(hookBudget):
				// The abandoned prompt dies with this process: SQLite rolls back its
				// open write, and an owner record the daemon committed first dedups
				// against the kept prompt's.
			}
			home, err := store.Home()
			if err != nil {
				return err
			}
			return hook.KeepPrompt(home, payload, at)
		},
	}
}

func prompt(ctx context.Context, p hook.Payload, at time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, hookBudget)
	defer cancel()
	st, release, err := hookStore(ctx)
	if err != nil {
		return err
	}
	defer release()
	if err := hook.Prompt(ctx, st, p, at); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("%w: %w", store.ErrBusy, err)
		}
		return err
	}
	recordCursorLease(ctx, st, p)
	if err := hook.DrainPrompts(ctx, st); err != nil {
		slog.Debug("cci prompt hook left kept prompts for the daemon", "err", err)
	}
	return nil
}

func recordCursorLease(ctx context.Context, st *store.Store, p hook.Payload) {
	if !p.IsCursor() || p.SessionID == "" || p.Cwd == "" {
		return
	}
	home := st.HomeDir()
	if home == "" {
		return
	}
	lease := hook.Lease{
		SessionID: p.SessionID,
		Workspace: p.Cwd,
		UpdatedAt: st.Now(),
	}
	if b, ok, err := st.Binding(ctx, p.Key()); err == nil && ok {
		lease.Drive = b.Drive
		lease.Lane = b.Lane
	}
	if err := hook.WriteLease(home, lease); err != nil {
		slog.Debug("cci could not write cursor hook lease", "session", p.SessionID, "err", err)
	}
}
