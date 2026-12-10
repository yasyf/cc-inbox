package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	"github.com/yasyf/cc-inbox/cursorcloud"
	"github.com/yasyf/cc-inbox/internal/daemon"
	"github.com/yasyf/cc-inbox/internal/importer"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/node"
	"github.com/yasyf/cc-inbox/internal/pacific"
	"github.com/yasyf/cc-inbox/internal/relay"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/version"
)

const (
	cciSessionEnv         = "CCI_SESSION_ID"
	grokSessionEnv        = "GROK_SESSION_ID"
	sessionEnv            = "CLAUDE_CODE_SESSION_ID"
	codexSessionEnv       = "CODEX_THREAD_ID"
	cursorConversationEnv = "CURSOR_CONVERSATION_ID"
	cursorAgentSocketEnv  = "CURSOR_AGENT_SOCKET"
	cursorProjectDirEnv   = "CURSOR_PROJECT_DIR"
	sessionLeaseEnv       = "CCI_SESSION_LEASE"
	agentEnv              = "CCI_AGENT_ID"
	parentSessionEnv      = "CCI_PARENT_SESSION"
	driveEnv              = "CLAUDE_LONG_RUNNING_DRIVE"
	homeEnv               = "CCI_HOME"
)

var errNoPeerSession = errors.New("run this from a Claude Code, Codex, or Cursor session: neither " + sessionEnv + " nor " + codexSessionEnv + " is set (nor " + cciSessionEnv + ")")

func NewRootCmd() *cobra.Command {
	root := rootCommand()
	root.AddCommand(
		newPostCmd(),
		newTailCmd(),
		newWatchCmd(),
		newDigestCmd(),
		newGrepCmd(),
		newShowCmd(),
		newFindCmd(),
		newStateCmd(),
		newImportCmd(),
		newCompactCmd(),
		newMaintainIndexesCmd(),
		newDriveCmd(),
		newAnnounceCmd(),
		newMeCmd(),
		newWhoCmd(),
		newClaimCmd(),
		newUnclaimCmd(),
		newServeCmd(),
		newSuperviseCmd(),
		newUpgradeCmd(),
		newDaemonCmd(),
		newHookCmd(),
		newWindowCmd(),
		newEmbedCmd(),
		newSubscribeCmd(),
		newUnsubscribeCmd(),
		newSessionCmd(),
		newChannelCmd(),
		newMCPCmd(),
		newMCPStdioCmd(),
		newNodeCmd(),
		newCursorCmd(),
		newRelayCmd(),
		newPairCmd(),
		newUnpairCmd(),
		newPeersCmd(),
	)
	return root
}

func rootCommand() *cobra.Command {
	root := &cobra.Command{
		Use:           "cci",
		Short:         "Typed, bounded coordination records for long-running agent drives",
		Version:       version.String(),
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.SetVersionTemplate("{{.Version}}\n")
	return root
}

var number = regexp.MustCompile(`^#?[0-9]+(@[0-9a-f]+)?$`)

var daysBack = regexp.MustCompile(`^([0-9]+)([dw])$`)

// OpenStore opens the store CCI_HOME names the way every cci command does.
func OpenStore(ctx context.Context) (*store.Store, error) {
	return openStore(ctx)
}

func openStore(ctx context.Context) (*store.Store, error) {
	st, err := connectStore(ctx)
	if !errors.Is(err, store.ErrNeedsInit) {
		return st, err
	}
	home, err := store.Home()
	if err != nil {
		return nil, err
	}
	st, err = initializeStore(ctx, home)
	if err != nil {
		return nil, err
	}
	return ownStore(st, home)
}

func connectStore(ctx context.Context) (*store.Store, error) {
	home, err := store.Home()
	if err != nil {
		return nil, err
	}
	st, err := store.Connect(ctx, home)
	if err != nil {
		return nil, err
	}
	return ownStore(st, home)
}

func ownStore(st *store.Store, home string) (*store.Store, error) {
	if err := configureStoreOwner(st, home); err != nil {
		_ = st.Close()
		return nil, err
	}
	if os.Getenv(homeEnv) == "" {
		d, err := daemon.Definition()
		if err != nil {
			_ = st.Close()
			return nil, err
		}
		st.WriteThrough(daemon.Writes(d, home, st.Self()))
		st.FollowThrough(daemon.Follows(home, daemon.Addr))
	}
	return st, nil
}

func initializeStore(ctx context.Context, home string) (*store.Store, error) {
	if os.Getenv(homeEnv) == "" {
		err := ensureNewestDaemon(ctx)
		if err == nil {
			var st *store.Store
			st, err = store.Connect(ctx, home)
			if !errors.Is(err, store.ErrNeedsInit) {
				return st, err
			}
		}
		slog.Debug("cci initializes the store itself: the daemon did not", "err", err)
	}
	return store.Open(ctx, home)
}

func configureStoreOwner(st *store.Store, home string) error {
	configs, err := relay.Configs(home)
	if err != nil {
		return err
	}
	st.SetOwner(!slices.ContainsFunc(configs, func(c relay.Config) bool { return c.Tier != string(node.TierOwner) }))
	return nil
}

func resolveDrive(ctx context.Context, st *store.Store, drive string) (string, error) {
	if drive != "" {
		return drive, nil
	}
	bound, ok, err := sessionDrive(ctx, st)
	if err != nil || ok {
		return bound, err
	}
	if d := getenv(ctx, driveEnv); d != "" {
		return d, nil
	}
	return "", store.ErrNoDrive
}

func sessionDrive(ctx context.Context, st *store.Store) (string, bool, error) {
	self := SelfPeer(ctx)
	if self.Session == "" {
		return "", false, nil
	}
	b, ok, err := st.Binding(ctx, self)
	if err == nil && !ok {
		_, b, ok, err = st.Owner(ctx, self)
	}
	return b.Drive, ok, err
}

type readFlags struct {
	drive        string
	origin       string
	kinds        []string
	mute         []string
	toKinds      []string
	lanes        []string
	to           string
	reader       string
	topics       []string
	stack        string
	target       string
	pr           store.PR
	since        string
	sinceSeq     int64
	sinceSeqFlag *pflag.Flag
	limit        int
	budget       int
	width        int
	json         bool
	claimed      bool
}

func (f *readFlags) register(cmd *cobra.Command, since string, filters bool, budget int) {
	cmd.Flags().StringVar(&f.drive, "drive", "", "drive to read (default: the drive bound to this session)")
	if filters {
		cmd.Flags().StringSliceVar(&f.kinds, "kind", nil, "only these kinds (repeatable)")
		cmd.Flags().StringSliceVar(&f.mute, "mute-kinds", nil, "never these kinds, even addressed to --reader (repeatable)")
		cmd.Flags().StringSliceVar(&f.toKinds, "to-kind", nil, "only these kinds among records addressed to --reader or --to; broadcasts still follow --kind (repeatable)")
		cmd.Flags().StringSliceVar(&f.lanes, "lane", nil, "only records these lanes wrote (repeatable), never those addressed to them, which --to reads; a name with no number reads every lane that has held it, a numbered name that lane alone")
		cmd.Flags().StringVar(&f.to, "to", "", "only records addressed to this lane")
		cmd.Flags().StringVar(&f.reader, "reader", "", "deliver to this lane: records addressed to it, plus other lanes' broadcasts that match --kind, --lane and --topic")
		cmd.Flags().StringSliceVar(&f.topics, "topic", nil, "only these topics (repeatable)")
		cmd.Flags().StringVar(&f.stack, "stack", "", "only records about this <project>/<env> stack")
		cmd.Flags().StringVar(&f.target, "target", "", "only records about this release target")
		cmd.Flags().Var((*prFlag)(&f.pr), "pr", "only records about this pull request: a number, owner/repo#N, or URL")
		cmd.Flags().StringVar(&f.origin, "origin", "", "only records written on this node (cci node prints its id)")
		cmd.Flags().BoolVar(&f.claimed, "claimed", false, "also read what this session's claims route to it: ejections, merges, github and release records of the pull requests, builds and stacks it claims")
	}
	cmd.Flags().StringVar(&f.since, "since", since, "a seq (#123 or 123), a duration (2h, 5d, 1w), a Pacific clock time (9:00 AM, 21:30, 12:0x), a date (2026-10-26), or an RFC3339 time")
	cmd.Flags().Int64Var(&f.sinceSeq, "since-seq", 0, "read after this internal store sequence")
	f.sinceSeqFlag = cmd.Flags().Lookup("since-seq")
	_ = cmd.Flags().MarkHidden("since-seq")
	cmd.MarkFlagsMutuallyExclusive("since", "since-seq")
	cmd.Flags().IntVar(&f.budget, "budget", budget, "output budget in bytes")
	cmd.Flags().BoolVar(&f.json, "json", false, "one JSON record per line")
}

func (f *readFlags) registerWidth(cmd *cobra.Command) {
	cmd.Flags().IntVar(&f.width, "width", 0, "clip each text record line to this many characters (default: whole records)")
}

func (f *readFlags) registerLimit(cmd *cobra.Command, usage string) {
	cmd.Flags().IntVarP(&f.limit, "limit", "n", 0, usage)
}

func (f *readFlags) filter(ctx context.Context, st *store.Store) (store.Filter, error) {
	out, err := f.filterPeer(ctx, st, SelfPeer(ctx))
	if !errors.Is(err, store.ErrNoNumber) {
		return out, err
	}
	_, row, err := findOnHub(ctx, st, f.drive, f.since, err)
	if err != nil {
		return store.Filter{}, err
	}
	rest := *f
	rest.since = ""
	out, err = rest.filterPeer(ctx, st, SelfPeer(ctx))
	out.Since = row.At
	return out, err
}

func (f *readFlags) filterPeer(ctx context.Context, st *store.Store, peer store.PeerKey) (store.Filter, error) {
	drive, err := resolveDrive(ctx, st, f.drive)
	if err != nil {
		return store.Filter{}, err
	}
	out := store.Filter{Drive: drive, Origin: f.origin, Lanes: f.lanes, LaneAliases: true, To: f.to, For: f.reader, Topics: f.topics, Stack: f.stack, Target: f.target, PR: f.pr}
	if f.to == "" {
		out.Peer = peer.String()
	}
	if f.claimed {
		if peer.Session == "" {
			return store.Filter{}, errors.New("--claimed reads a session's claims, and no session runs this command")
		}
		out.ClaimedBy = peer.Session
	}
	if out.Kinds, err = kinds.ParseAll(f.kinds); err != nil {
		return store.Filter{}, err
	}
	if out.Mute, err = kinds.ParseAll(f.mute); err != nil {
		return store.Filter{}, err
	}
	if out.ToKinds, err = kinds.ParseAll(f.toKinds); err != nil {
		return store.Filter{}, err
	}
	if f.sinceSeqFlag.Changed {
		if f.sinceSeq < 0 {
			return store.Filter{}, errors.New("--since-seq must be nonnegative")
		}
		out.After = f.sinceSeq
	} else {
		if out.After, out.Since, err = parseSince(ctx, st, f.since); err != nil {
			return store.Filter{}, err
		}
	}
	return out, nil
}

func parseSince(ctx context.Context, st *store.Store, s string) (int64, time.Time, error) {
	if s == "" {
		return 0, time.Time{}, nil
	}
	now := st.Now()
	if number.MatchString(s) {
		seq, err := st.Resolve(ctx, s)
		return seq, time.Time{}, err
	}
	if m := daysBack.FindStringSubmatch(s); m != nil {
		n, err := strconv.Atoi(m[1])
		if err != nil {
			return 0, time.Time{}, fmt.Errorf("--since %q: %w", s, err)
		}
		if m[2] == "w" {
			n *= 7
		}
		return 0, now.AddDate(0, 0, -n), nil
	}
	if d, err := time.ParseDuration(s); err == nil {
		return 0, now.Add(-d), nil
	}
	if c := importer.ParseClock(s); c != nil {
		return 0, c.Latest(now), nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return 0, t, nil
	}
	if t, err := time.ParseInLocation(time.DateOnly, s, pacific.Zone); err == nil {
		return 0, t, nil
	}
	return 0, time.Time{}, fmt.Errorf("--since %q is not a seq, a duration (90m, 2h, 5d, 1w), a clock time (9:00 AM, 21:30), a date (2026-10-26), or an RFC3339 time", s)
}

// SelfPeer is the peer address of the Claude Code, Codex, or Cursor session
// running this process.
func SelfPeer(ctx context.Context) store.PeerKey {
	session := resolveEnvSession(ctx)
	if session == "" {
		return store.PeerKey{}
	}
	return store.PeerKey{Session: session, Agent: getenv(ctx, agentEnv)}
}

func resolveEnvSession(ctx context.Context) string {
	if s := cmp.Or(
		getenv(ctx, cciSessionEnv),
		getenv(ctx, grokSessionEnv),
		getenv(ctx, sessionEnv),
		getenv(ctx, codexSessionEnv),
		getenv(ctx, cursorConversationEnv),
	); s != "" {
		return s
	}
	if sock := getenv(ctx, cursorAgentSocketEnv); sock != "" {
		return cursorAgentID(ctx, sock)
	}
	return ""
}

const cursorSocketTimeout = 500 * time.Millisecond

func cursorAgentID(ctx context.Context, sock string) string {
	queryCtx, cancel := context.WithTimeout(ctx, cursorSocketTimeout)
	defer cancel()
	id, err := cursorcloud.AgentID(queryCtx, sock)
	if err != nil {
		slog.Debug("cci could not query CURSOR_AGENT_SOCKET", "socket", sock, "err", err)
		return ""
	}
	return id
}

func withStore(fn func(cmd *cobra.Command, st *store.Store, args []string) error) func(*cobra.Command, []string) error {
	return func(cmd *cobra.Command, args []string) error {
		if inv := invoked(cmd.Context()); inv != nil {
			return fn(cmd, inv.st, args)
		}
		st, err := openStore(cmd.Context())
		if err != nil {
			return err
		}
		defer func() { _ = st.Close() }()
		return fn(cmd, st, args)
	}
}
