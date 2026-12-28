package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/shirou/gopsutil/v4/process"
	"github.com/spf13/cobra"
	mcp "github.com/yasyf/cc-interact/channel"
	"github.com/yasyf/cc-interact/delivery"
	"github.com/yasyf/cc-interact/procs"

	"github.com/yasyf/cc-inbox/internal/channel"
	"github.com/yasyf/cc-inbox/internal/harness"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/version"
)

type subscriptionFlags struct {
	drive  string
	reader string
	cursor string
	kinds  []string
	mute   []string
	batch  []string
	topic  []string
	follow []string
}

func (f *subscriptionFlags) bind(cmd *cobra.Command, cursorHelp string) {
	cmd.Flags().StringVar(&f.drive, "drive", "", "drive to deliver (default: resolved from this session or reader)")
	cmd.Flags().StringVar(&f.reader, "reader", "", "deliver every record addressed to this lane, as cci tail --reader does (default: this thread's lane or root)")
	cmd.Flags().StringSliceVar(&f.kinds, "kind", nil, "also deliver other lanes' broadcasts of these kinds (repeatable)")
	cmd.Flags().StringSliceVar(&f.mute, "mute-kinds", nil, "never deliver records of these kinds that are not addressed to --reader, those to all included; cci tail still reads them (repeatable)")
	cmd.Flags().StringSliceVar(&f.batch, "batch-kinds", nil, "deliver records addressed to --reader of these kinds together, one tag at most every five minutes, never on arrival (repeatable; default for root: "+kindList(store.DefaultBatch("root"))+", otherwise none)")
	cmd.Flags().StringSliceVar(&f.topic, "topic-kinds", nil, "also deliver records of these kinds, whoever they are addressed to, on any topic a record addressed to --reader has carried (repeatable)")
	cmd.Flags().StringArrayVar(&f.follow, "follow", nil, "also deliver another drive's broadcasts of these kinds, as <drive>=<kind>[,<kind>...], e.g. oncall=incident (repeatable)")
	cmd.Flags().StringVar(&f.cursor, "cursor", "", cursorHelp)
}

func (f *subscriptionFlags) hasScope() bool {
	return f.drive != "" || f.reader != "" || len(f.kinds) > 0 || len(f.mute) > 0 || len(f.batch) > 0 || len(f.topic) > 0 || len(f.follow) > 0
}

func (f *subscriptionFlags) subscription(ctx context.Context, st *store.Store, session string, window store.Window, channeled bool, cursor string) (store.Subscription, error) {
	reader := f.reader
	if reader == "" {
		var err error
		if reader, err = threadLane(ctx, st); err != nil {
			return store.Subscription{}, err
		}
	}
	d, _, err := resolveDriveHints(ctx, st, f.drive, driveHints{targets: []string{reader}})
	if err != nil {
		return store.Subscription{}, err
	}
	sub := store.Subscription{Session: session, Window: window, Drive: d, Reader: reader, Cursor: cmp.Or(f.cursor, cursor)}
	if sub.Kinds, err = kinds.ParseAll(f.kinds); err != nil {
		return store.Subscription{}, err
	}
	if sub.Mute, err = kinds.ParseAll(f.mute); err != nil {
		return store.Subscription{}, err
	}
	if sub.Batch, err = kinds.ParseAll(f.batch); err != nil {
		return store.Subscription{}, err
	}
	if sub.TopicKinds, err = kinds.ParseAll(f.topic); err != nil {
		return store.Subscription{}, err
	}
	if len(sub.Batch) > 0 && !channeled {
		return store.Subscription{}, errors.New("--batch-kinds needs this window launched with --channels plugin:cc-inbox@cc-inbox: only the channel delivers those kinds")
	}
	if len(sub.Batch) == 0 && channeled {
		sub.Batch = store.DefaultBatch(reader)
	}
	for _, spec := range f.follow {
		other, list, ok := strings.Cut(spec, "=")
		if !ok || other == "" || list == "" {
			return store.Subscription{}, fmt.Errorf("--follow %q is not <drive>=<kind>[,<kind>...], e.g. oncall=incident", spec)
		}
		ks, err := kinds.ParseAll(strings.Split(list, ","))
		if err != nil {
			return store.Subscription{}, err
		}
		sub.Follow = append(sub.Follow, store.Follow{Drive: other, Kinds: ks})
	}
	return sub, nil
}

func holdLane(ctx context.Context, st *store.Store, sub store.Subscription, save func() error) error {
	self := store.PeerKey{Session: sub.Session}
	moves, err := st.MovesLane(ctx, sub)
	if err != nil {
		return err
	}
	if moves {
		if err := refuseHeldLane(ctx, st, self, sub.Window, sub.Drive, sub.Reader, st.Now()); err != nil {
			return err
		}
	}
	if err := save(); err != nil || !moves {
		return err
	}
	return st.ClaimLane(ctx, self, sub.Drive, sub.Reader, time.UnixMilli(sub.Window.Started))
}

func refuseRegistered(ctx context.Context, st *store.Store, session string) error {
	r, ok, err := st.SessionRegistration(ctx, session)
	if err != nil || !ok {
		return err
	}
	return fmt.Errorf("session %s is registered as %s, which owns its channel subscription: change it with cci session register %s and every flag it should keep, or end it with cci session rm %s", session, r.Alias, r.Alias, r.Alias)
}

func newSubscribeCmd() *cobra.Command {
	var flags subscriptionFlags
	cmd := &cobra.Command{
		Use:   "subscribe",
		Short: "Deliver this session's records over the cci channel: every record addressed to --reader, plus broadcasts of each --kind",
		Long: `Deliver this session's records over the cci channel.

Every record addressed to --reader arrives, whatever its kind; other lanes'
broadcasts arrive when their kind is a --kind. --mute-kinds holds back only
records not addressed to --reader, so no kind list keeps a lane from a record
sent to it. Records the channel holds back still show in cci tail, cci digest
and the stop hook's overdue-ask nudge.

A record addressed to --reader of a --batch-kinds kind wakes nobody on arrival:
the channel carries those together in one tag, at most every five minutes and
at once ahead of any other record, and the PostToolUse hook leaves them to it.
A tag keeps the newest record per lane and topic, and per pull request for
head, within about 3 KB, and counts the rest in a last line naming the cci tail
that reads them. For reader root (or main) in a window launched with channels,
--batch-kinds defaults to done.

A record of a --topic-kinds kind arrives whoever it is addressed to when its
topic is one a record addressed to --reader has carried: being addressed on a
topic is how a reader comes to follow its results. It only widens what
arrives; it claims, holds and reassigns nothing.

A session cci session register keeps refuses this: its alias owns the
subscription.`,
		Args: cobra.NoArgs,
		RunE: withStore(func(cmd *cobra.Command, st *store.Store, _ []string) error {
			ctx := cmd.Context()
			window, session, err := thisSession(ctx)
			if err != nil {
				return err
			}
			if err := refuseRegistered(ctx, st, session); err != nil {
				return err
			}
			if !channelsOn(ctx, window.PID) {
				return fmt.Errorf("window %d was not launched with --channels plugin:cc-inbox@cc-inbox, so no record will ever wake this session; start Claude Code with --channels plugin:cc-inbox@cc-inbox to subscribe, or wait with a Monitor over `cci watch`", window.PID)
			}
			sub, err := flags.subscription(ctx, st, session, window, true, "channel-"+session)
			if err != nil {
				return err
			}
			if err := holdLane(ctx, st, sub, func() error {
				_, err := st.Subscribe(ctx, sub)
				return err
			}); err != nil {
				return err
			}
			from, _, err := st.Cursor(ctx, sub.Cursor, sub.Drive)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "window %d (session %s) subscribed: %s, cursor %s at #%d; records arrive as <channel source=%q> tags\n",
				window.PID, session, describe(sub), sub.Cursor, from, channel.Source)
			return err
		}),
	}
	flags.bind(cmd, "resume from and advance this cursor, used by no other reader (default: channel-<session>, starting at the current head)")
	return cmd
}

func newUnsubscribeCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "unsubscribe",
		Short: "Stop delivering records over this session's cci channel",
		Args:  cobra.NoArgs,
		RunE: withStore(func(cmd *cobra.Command, st *store.Store, _ []string) error {
			window, session, err := thisSession(cmd.Context())
			if err != nil {
				return err
			}
			if err := refuseRegistered(cmd.Context(), st, session); err != nil {
				return err
			}
			removed, err := st.Unsubscribe(cmd.Context(), window)
			if err != nil {
				return err
			}
			if !removed {
				_, err = fmt.Fprintf(cmd.OutOrStdout(), "window %d has no subscription\n", window.PID)
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "window %d unsubscribed\n", window.PID)
			return err
		}),
	}
}

func newChannelCmd() *cobra.Command {
	var resumed, noTools bool
	cmd := &cobra.Command{
		Use:    "channel",
		Short:  "Run the cci channel MCP server (stdio) for this Claude Code window",
		Hidden: true,
		Args:   cobra.NoArgs,
		RunE: withStore(func(cmd *cobra.Command, st *store.Store, _ []string) error {
			window, err := thisWindow(cmd.Context())
			if err != nil {
				return err
			}
			proc, err := windowOf(callerPID(cmd.Context()))
			if err != nil {
				return err
			}
			if target, ok, err := v1DeliveryTarget(cmd.Context(), window.PID); err != nil {
				return err
			} else if ok {
				sink, err := delivery.NewAgentCoreSink(delivery.AgentCoreConfig{
					Source:     channel.Source,
					SessionID:  target.ID,
					SocketPath: target.DeliverSocketPath(),
				})
				if err != nil {
					return err
				}
				return channel.ServeV1(cmd.Context(), st, window, proc, resumed, sink, cmd.InOrStdin())
			}
			tools := channelTools()
			if noTools {
				tools = nil
			}
			return channel.Serve(cmd.Context(), st, window, proc, channelsOn(cmd.Context(), window.PID), resumed, cmd.InOrStdin(), cmd.OutOrStdout(), tools...)
		}),
	}
	cmd.Flags().BoolVar(&resumed, channel.Resumed, false, "stream at once: the cci this replaced already finished the MCP handshake")
	cmd.Flags().BoolVar(&noTools, channel.NoTools, false, "serve no tools, so no tool call ever starts this server; cci mcp serves them")
	return cmd
}

func newMCPCmd() *cobra.Command {
	var resumed bool
	cmd := &cobra.Command{
		Use:    "mcp",
		Short:  "Run the cci tools MCP server (stdio), which never delivers records: cci channel --no-tools does",
		Hidden: true,
		Args:   cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			srv := mcp.NewServer(mcp.ServerInfo{Name: "cci", Version: version.String(), Instructions: toolsInstructions, Resumed: resumed}, channelTools())
			return channel.ServeTools(cmd.Context(), srv, cmd.InOrStdin(), cmd.OutOrStdout())
		},
	}
	cmd.Flags().BoolVar(&resumed, channel.Resumed, false, "skip the handshake: the cci this replaced already finished it")
	return cmd
}

const toolsInstructions = "This MCP server holds cci's tools: post, read, inbox, find, close, who and digest write and read the drive's records, as cci in Bash does. Records for this session arrive from the separate cc-inbox channel server as <channel source=\"" + channel.Source + "\"> tags for peer mail, claims, and any lane cci subscribe adds. Load the `using-cci` skill for kinds, addressing, and defaults."

var (
	errNoSession    = errors.New("run this from a Claude Code session: no claude ancestor process or " + sessionEnv)
	errAgentChannel = errors.New("a subagent or teammate cannot subscribe or unsubscribe (" + agentEnv + " is set): the channel belongs to the Claude Code window and delivers only to its main thread, so this would replace the root's subscription; the PostToolUse hook already delivers records addressed to your lane, and cci tail --reader <lane> reads them")
)

func thisSession(ctx context.Context) (store.Window, string, error) {
	if getenv(ctx, agentEnv) != "" {
		return store.Window{}, "", errAgentChannel
	}
	window, err := thisWindow(ctx)
	if err != nil {
		return store.Window{}, "", errors.Join(errNoSession, err)
	}
	var session string
	if w := callerWindow(ctx); w.Harness == procs.HarnessClaude {
		session = cmp.Or(getenv(ctx, sessionEnv), getenv(ctx, cciSessionEnv))
	} else {
		session = cmp.Or(getenv(ctx, piSessionEnv), getenv(ctx, sessionEnv), getenv(ctx, cciSessionEnv))
	}
	if session == "" {
		if s, ok, serr := harness.AgentCoreSessionByPID(ctx, window.PID); serr == nil && ok {
			session = s.ID
		}
	}
	if session == "" {
		return store.Window{}, "", errNoSession
	}
	return window, session, nil
}

func thisWindow(ctx context.Context) (store.Window, error) {
	if w := callerWindow(ctx); w.PID != 0 {
		return windowOf(w.PID)
	}
	if sid := cmp.Or(getenv(ctx, piSessionEnv), getenv(ctx, cciSessionEnv)); sid != "" {
		if s, ok, err := harness.AgentCoreSessionByID(ctx, sid); err == nil && ok && s.PID > 0 && s.Alive(harness.Procs{}) {
			return windowOf(s.PID)
		}
	}
	return store.Window{}, errNoSession
}

func v1DeliveryTarget(ctx context.Context, windowPID int) (harness.AgentCoreSession, bool, error) {
	ps := harness.Procs{}
	w := callerWindow(ctx)
	candidates := []string{getenv(ctx, piSessionEnv), getenv(ctx, cciSessionEnv), getenv(ctx, sessionEnv)}
	if w.Harness == procs.HarnessClaude && (windowPID <= 0 || w.PID == windowPID) {
		candidates = []string{getenv(ctx, sessionEnv), getenv(ctx, cciSessionEnv)}
	}
	for _, sid := range candidates {
		if sid == "" {
			continue
		}
		s, ok, err := harness.AgentCoreSessionByID(ctx, sid)
		if err != nil {
			return harness.AgentCoreSession{}, false, err
		}
		if ok && s.DeliverSocketPath() != "" && s.Alive(ps) && (windowPID <= 0 || s.PID == windowPID) {
			return s, true, nil
		}
	}
	if windowPID > 0 {
		s, ok, err := harness.AgentCoreSessionByPID(ctx, windowPID)
		if err != nil {
			return harness.AgentCoreSession{}, false, err
		}
		if ok && s.DeliverSocketPath() != "" {
			return s, true, nil
		}
	}
	return harness.AgentCoreSession{}, false, nil
}

func windowOf(pid int) (store.Window, error) {
	p, err := process.NewProcess(int32(pid)) //nolint:gosec // G115: OS pids fit in int32.
	if err != nil {
		return store.Window{}, fmt.Errorf("open pid %d: %w", pid, err)
	}
	started, err := p.CreateTime()
	if err != nil {
		return store.Window{}, fmt.Errorf("start time of pid %d: %w", pid, err)
	}
	return store.Window{PID: pid, Started: started}, nil
}

func channelsOn(ctx context.Context, pid int) bool {
	if _, ok, err := v1DeliveryTarget(ctx, pid); err == nil && ok {
		return true
	}
	p, err := process.NewProcess(int32(pid)) //nolint:gosec // G115: OS pids fit in int32.
	if err != nil {
		slog.Warn("cci channel: read claude's arguments", "pid", pid, "err", err)
		return false
	}
	args, err := p.CmdlineSlice()
	if err != nil {
		slog.Warn("cci channel: read claude's arguments", "pid", pid, "err", err)
		return false
	}
	return hasChannel(ctx, pid, args)
}

func hasChannel(ctx context.Context, pid int, args []string) bool {
	if slices.Contains(channelArgs(args), "plugin:cc-inbox@") {
		return true
	}
	if !isBgSpare(args) {
		return false
	}
	flags, err := harness.JobFlags(ctx, pid)
	if err != nil {
		slog.Warn("cci channel: read background job flags", "pid", pid, "err", err)
		return false
	}
	return slices.Contains(channelArgs(flags), "plugin:cc-inbox@")
}

func isBgSpare(args []string) bool {
	return slices.ContainsFunc(args, func(a string) bool {
		return a == "--bg-spare" || strings.HasPrefix(a, "--bg-spare=")
	})
}

func channelArgs(args []string) []string {
	var out []string
	listing := false
	for _, a := range args {
		flag, value, inline := strings.Cut(a, "=")
		switch {
		case flag == "--channels" || flag == "--dangerously-load-development-channels":
			listing = !inline
			if inline {
				out = append(out, strings.Split(value, ",")...)
			}
		case strings.HasPrefix(a, "-"):
			listing = false
		case listing:
			out = append(out, a)
		}
	}
	for i, c := range out {
		if name, _, ok := strings.Cut(c, "@"); ok {
			out[i] = name + "@"
		}
	}
	return out
}

func describe(sub store.Subscription) string {
	if sub.PeerOnly() {
		addrs := append([]string{store.PeerAddress(sub.Session)}, sub.Peers...)
		return "the records addressed to " + strings.Join(addrs, ", ") + " and its claims from every drive"
	}
	followed := make([]string, len(sub.Follow))
	for i, f := range sub.Follow {
		followed[i] = f.Drive + "=" + kindList(f.Kinds)
	}
	return fmt.Sprintf("drive %s as %s, kinds %s, muted %s, batched %s, topic kinds %s, followed %s, urgent repeats held %s", sub.Drive, sub.Reader, kindList(sub.Kinds), kindList(sub.Mute), kindList(sub.Batch), kindList(sub.TopicKinds), cmp.Or(strings.Join(followed, " "), "none"), store.UrgentRepeat)
}

func kindList(ks []kinds.Kind) string {
	if len(ks) == 0 {
		return "none"
	}
	out := make([]string, len(ks))
	for i, k := range ks {
		out[i] = string(k)
	}
	return strings.Join(out, ",")
}
