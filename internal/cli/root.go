package cli

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/yasyf/cc-interact/procs"

	"github.com/yasyf/cc-inbox/cursorcloud"
	"github.com/yasyf/cc-inbox/internal/daemon"
	"github.com/yasyf/cc-inbox/internal/importer"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/node"
	"github.com/yasyf/cc-inbox/internal/pacific"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/relay"
	"github.com/yasyf/cc-inbox/internal/steer"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/version"
)

const (
	cciSessionEnv         = "CCI_SESSION_ID"
	piSessionEnv          = "PI_SESSION_ID"
	piProjectDirEnv       = "PI_PROJECT_DIR"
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
	d, err := daemon.Definition()
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	absHome, err := filepath.Abs(home)
	if err == nil {
		absHome, err = filepath.EvalSymlinks(absHome)
	}
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	st.WriteThrough(daemon.Writes(d, absHome, st.Self()))
	if os.Getenv(homeEnv) == "" {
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
	st.SetOwner(len(configs) == 0 || slices.ContainsFunc(configs, func(c relay.Config) bool { return c.Tier == string(node.TierOwner) }))
	return nil
}

const defaultDrive = "default"

type driveHints struct {
	refs    []string
	seqs    []int64
	targets []string
}

func knownDrive(ctx context.Context, st *store.Store, drive string) (string, bool, error) {
	if drive != "" {
		return drive, true, nil
	}
	bound, ok, err := sessionDrive(ctx, st)
	if err != nil || ok {
		return bound, ok, err
	}
	if self := SelfPeer(ctx); self.Session != "" && self.Agent == "" {
		sub, ok, err := st.SessionSubscription(ctx, self.Session)
		if err != nil {
			return "", false, err
		}
		if ok && sub.Drive != "" {
			return sub.Drive, true, nil
		}
	}
	if d := getenv(ctx, driveEnv); d != "" {
		return d, true, nil
	}
	return "", false, nil
}

func resolveDrive(ctx context.Context, st *store.Store, drive string) (string, error) {
	d, _, err := resolveDriveHints(ctx, st, drive, driveHints{})
	return d, err
}

func resolveDriveHints(ctx context.Context, st *store.Store, drive string, hints driveHints) (string, bool, error) {
	if d, ok, err := knownDrive(ctx, st, drive); err != nil || ok {
		return d, false, err
	}
	if d, err := driveFromRecords(ctx, st, hints.refs, hints.seqs); err != nil || d != "" {
		return d, true, err
	}
	targets := make([]string, 0, len(hints.targets)+len(hints.refs))
	targets = append(targets, hints.targets...)
	for _, ref := range hints.refs {
		if !store.IsNamedRef(ref) {
			continue
		}
		if n, err := store.ParseNamedRef(ref); err == nil && n.Lane() != "" {
			targets = append(targets, n.Lane())
		}
	}
	if d, err := driveFromTargets(ctx, st, targets); err != nil || d != "" {
		return d, true, err
	}
	if d, err := driveFromPeerMail(ctx, st); err != nil || d != "" {
		return d, true, err
	}
	drives, err := st.Drives(ctx)
	if err != nil {
		return "", false, err
	}
	if len(drives) == 1 {
		return drives[0].Drive, true, nil
	}
	return defaultDrive, true, nil
}

func driveFromRecords(ctx context.Context, st *store.Store, refs []string, seqs []int64) (string, error) {
	all := make([]int64, 0, len(seqs)+len(refs))
	all = append(all, seqs...)
	for _, ref := range refs {
		if ref == "" || store.IsNamedRef(ref) {
			continue
		}
		seq, err := st.Resolve(ctx, ref)
		if err != nil {
			continue
		}
		all = append(all, seq)
	}
	for _, seq := range all {
		if seq <= 0 {
			continue
		}
		r, err := st.Get(ctx, seq)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return "", err
		}
		if r.Drive != "" {
			return r.Drive, nil
		}
	}
	return "", nil
}

func driveFromTargets(ctx context.Context, st *store.Store, targets []string) (string, error) {
	lanes := make([]string, 0, len(targets))
	for _, t := range targets {
		if t == "" {
			continue
		}
		if target, ok := strings.CutPrefix(t, "peer:"); ok {
			d, err := peerDrive(ctx, st, target)
			if err != nil || d != "" {
				return d, err
			}
			continue
		}
		if lane, d, ok := strings.Cut(t, "@"); ok {
			if lane != "" && d != "" && !strings.Contains(d, "@") {
				return d, nil
			}
			continue
		}
		if store.RootName(t) || t == "owner" || t == "all" || steer.IsFullCloudAgentID(t) {
			continue
		}
		if !slices.Contains(lanes, t) {
			lanes = append(lanes, t)
		}
	}
	if len(lanes) == 0 {
		return "", nil
	}
	reading, err := laneDrives(ctx, st, lanes)
	if err != nil {
		return "", err
	}
	for _, lane := range lanes {
		if ds := reading[lane]; len(ds) == 1 {
			return ds[0], nil
		}
	}
	for _, lane := range lanes {
		if len(reading[lane]) > 1 {
			continue
		}
		rows, err := st.LanePeers(ctx, []string{lane})
		if err != nil {
			return "", err
		}
		if d := uniquePeerDrive(rows); d != "" {
			return d, nil
		}
		if d, err := st.LaneDrive(ctx, lane); err != nil || d != "" {
			return d, err
		}
	}
	return "", nil
}

func uniquePeerDrive(rows []store.Peer) string {
	var drive string
	for _, p := range rows {
		if p.Drive == "" {
			continue
		}
		if drive != "" && drive != p.Drive {
			return ""
		}
		drive = p.Drive
	}
	return drive
}

func peerDrive(ctx context.Context, st *store.Store, target string) (string, error) {
	origin, rest := store.SplitPeer(target)
	if origin != "" && rest == store.UserRouterTarget {
		return "", nil
	}
	if origin == "" {
		if x, y, ok := strings.Cut(rest, "/"); ok && x != "" && y != "" {
			nodes, err := st.MemberNodesByName(ctx, x)
			if err != nil {
				return "", err
			}
			if len(nodes) > 0 {
				_, v, err := lookupUserPeer(ctx, st, "peer:"+target, x, y, nodes)
				if err != nil {
					return "", nil
				}
				return v.Drive, nil
			}
		} else if !strings.Contains(rest, "/") && rest != "" {
			nodes, err := st.MemberNodesByName(ctx, rest)
			if err != nil {
				return "", err
			}
			if len(nodes) > 0 {
				return "", nil
			}
		}
	}
	if origin == "" || origin == st.Self() {
		origin = peers.LocalOrigin
	}
	session, agent, _ := strings.Cut(rest, "/")
	find := func(f peers.Filter) ([]peers.View, error) {
		views, err := peers.Resolve(ctx, st, f)
		if err != nil || len(views) > 0 {
			return views, err
		}
		f.All = true
		return peers.Resolve(ctx, st, f)
	}
	views, err := find(peers.Filter{Origin: origin, Session: session, Agent: agent, Root: agent == ""})
	if err != nil {
		return "", err
	}
	if len(views) == 0 && origin == peers.LocalOrigin && agent == "" && steer.IsFullCloudAgentID(session) {
		if views, err = find(peers.Filter{Session: session, Root: true}); err != nil {
			return "", err
		}
	}
	if len(views) == 0 {
		if views, err = find(peers.Filter{Origin: origin, Name: session, Root: true}); err != nil {
			return "", err
		}
		if len(views) == 1 && agent != "" {
			if views, err = find(peers.Filter{Origin: origin, Session: views[0].Session, Agent: agent}); err != nil {
				return "", err
			}
		}
	}
	if self := SelfPeer(ctx); len(views) == 0 && origin == peers.LocalOrigin && self.Session != "" {
		if views, err = find(peers.Filter{Origin: origin, Session: self.Session, Agent: rest}); err != nil {
			return "", err
		}
	}
	if len(views) == 1 {
		return views[0].Drive, nil
	}
	return "", nil
}

func driveFromPeerMail(ctx context.Context, st *store.Store) (string, error) {
	self := SelfPeer(ctx)
	if self.Session == "" {
		return "", nil
	}
	recs, err := st.Query(ctx, store.Filter{
		Peer:           self.String(),
		Descending:     true,
		Limit:          1,
		IncludeExpired: true,
	})
	if err != nil || len(recs) == 0 {
		return "", err
	}
	return recs[0].Drive, nil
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
	targets := make([]string, 0, len(f.lanes)+2)
	targets = append(targets, f.lanes...)
	if f.to != "" {
		targets = append(targets, f.to)
	}
	if f.reader != "" {
		targets = append(targets, f.reader)
	}
	drive, _, err := resolveDriveHints(ctx, st, f.drive, driveHints{targets: targets})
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
	var s string
	if callerWindow(ctx).Harness == procs.HarnessClaude {
		s = cmp.Or(
			getenv(ctx, cciSessionEnv),
			getenv(ctx, sessionEnv),
			getenv(ctx, grokSessionEnv),
			getenv(ctx, codexSessionEnv),
			getenv(ctx, cursorConversationEnv),
		)
	} else {
		s = cmp.Or(
			getenv(ctx, cciSessionEnv),
			getenv(ctx, piSessionEnv),
			getenv(ctx, grokSessionEnv),
			getenv(ctx, sessionEnv),
			getenv(ctx, codexSessionEnv),
			getenv(ctx, cursorConversationEnv),
		)
	}
	if s != "" {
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
