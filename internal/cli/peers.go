package cli

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"github.com/yasyf/cc-interact/procs"

	"github.com/yasyf/cc-inbox/internal/harness"
	"github.com/yasyf/cc-inbox/internal/hook"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/render"
	"github.com/yasyf/cc-inbox/internal/steer"
	"github.com/yasyf/cc-inbox/internal/store"
)

func newAnnounceCmd() *cobra.Command {
	var (
		role, description, lane, drive string
		tags                           []string
		pid                            int
	)
	cmd := &cobra.Command{
		Use:   "announce",
		Short: "Register this session in the machine-wide peer registry so other sessions can find it with cci who",
		Args:  cobra.NoArgs,
		RunE: withStore(func(cmd *cobra.Command, st *store.Store, _ []string) error {
			var (
				self   store.PeerKey
				window store.Window
				err    error
			)
			if cmd.Flags().Changed("pid") {
				if pid <= 0 {
					return fmt.Errorf("--pid %d: pid must be positive", pid)
				}
				self = SelfPeer(cmd.Context())
				if self.Session == "" {
					return errNoPeerSession
				}
				window, err = windowOf(pid)
				if err != nil {
					return fmt.Errorf("--pid: %w", err)
				}
			} else {
				self, window, err = peerIdentity(cmd.Context())
				if err != nil {
					return err
				}
			}
			cwd, err := getwd(cmd.Context())
			if err != nil {
				return fmt.Errorf("resolve cwd: %w", err)
			}
			if lane != "" {
				if err := claimLane(cmd.Context(), st, self, window, drive, lane); err != nil {
					return err
				}
			}
			if _, err := peers.Announce(cmd.Context(), st, peers.Options{Env: callerIdentity(cmd.Context()), Session: self.Session, Agent: self.Agent, Window: window, Cwd: cwd, Role: role, Description: description, Tags: tags, Speak: true}); err != nil {
				return err
			}
			return printPeer(cmd, st, self)
		}),
	}
	cmd.Flags().StringVar(&lane, "lane", "", "bind this thread to this lane, over any lane its posts or its drive binding gave it, so its hooks deliver and block for this lane alone")
	cmd.Flags().StringVar(&drive, "drive", "", "drive --lane binds on (default: resolved from this session or --lane)")
	cmd.Flags().StringVar(&role, "role", "", "root, lane, desk, watcher, codex, daemon or session (default: inferred from the drive binding)")
	cmd.Flags().StringVar(&description, "desc", "", "what this session is doing, in one line")
	cmd.Flags().StringSliceVar(&tags, "tag", nil, "free-form tags other sessions can select on (repeatable; replaces previous tags, pass --tag= to clear; a daemon declares lanes it reads with reads:<lane>@<drive>)")
	cmd.Flags().IntVar(&pid, "pid", 0, "process id whose lifetime governs this peer's liveness, instead of the announcing session's window")
	return cmd
}

func newMeCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "me",
		Short: "Print this session's registry line, the one to paste into a handoff, and its channel subscription",
		Args:  cobra.NoArgs,
		RunE: withStore(func(cmd *cobra.Command, st *store.Store, _ []string) error {
			self, window, err := peerIdentity(cmd.Context())
			if err != nil {
				return err
			}
			if err := announceThisAgent(cmd.Context(), st, self, window); err != nil {
				return err
			}
			if err := bindNamedLane(cmd.Context(), st, self, window); err != nil {
				return err
			}
			if _, err := st.Peer(cmd.Context(), self); errors.Is(err, sql.ErrNoRows) {
				if err := announceSelf(cmd.Context(), st); err != nil {
					return err
				}
			} else if err != nil {
				return err
			}
			if err := printPeer(cmd, st, self); err != nil {
				return err
			}
			sub, ok, err := st.SessionSubscription(cmd.Context(), self.Session)
			if err != nil || !ok {
				return err
			}
			owner := ""
			if sub.Alias != "" {
				owner = ", owned by alias " + sub.Alias
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "channel subscription of window %d%s: %s\n", sub.Window.PID, owner, describe(sub))
			return err
		}),
	}
}

func callerIdentity(ctx context.Context) map[string]string {
	env := map[string]string{}
	for _, name := range peers.IdentityEnv {
		if value := getenv(ctx, name); value != "" {
			env[name] = value
		}
	}
	return env
}

func announceThisAgent(ctx context.Context, st *store.Store, self store.PeerKey, window store.Window) error {
	if self.Agent == "" || window.PID == 0 {
		return nil
	}
	sessions, err := harness.Dir(ctx)
	if err != nil {
		return err
	}
	transcripts, err := filepath.Glob(filepath.Join(filepath.Dir(sessions), "projects", "*", self.Session+".jsonl"))
	if err != nil || len(transcripts) == 0 {
		return err
	}
	cwd, err := getwd(ctx)
	if err != nil {
		return fmt.Errorf("resolve cwd: %w", err)
	}
	p := hook.Payload{SessionID: self.Session, AgentID: self.Agent, TranscriptPath: transcripts[0], Cwd: cwd}
	return hook.AnnounceAgent(ctx, st, p, func() (store.Window, error) { return window, nil })
}

func bindNamedLane(ctx context.Context, st *store.Store, self store.PeerKey, window store.Window) error {
	lane, err := namedLane(ctx, st, self)
	if err != nil || lane == "" {
		return err
	}
	drive, ok, err := knownDrive(ctx, st, "")
	if err != nil || !ok {
		return err
	}
	return st.BindLane(ctx, self, drive, lane, time.UnixMilli(window.Started))
}

func claimLane(ctx context.Context, st *store.Store, self store.PeerKey, window store.Window, drive, lane string) error {
	drive, _, err := resolveDriveHints(ctx, st, drive, driveHints{targets: []string{lane}})
	if err != nil {
		return err
	}
	if err := refuseHeldLane(ctx, st, self, window, drive, lane, st.Now()); err != nil {
		return err
	}
	return st.ClaimLane(ctx, self, drive, lane, time.UnixMilli(window.Started))
}

func printPeer(cmd *cobra.Command, st *store.Store, self store.PeerKey) error {
	v, err := peers.One(cmd.Context(), st, peers.KeyFilter(self))
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(cmd.OutOrStdout(), v.Line(st.Now()))
	return err
}

func newWhoCmd() *cobra.Command {
	var (
		f                            peers.Filter
		pr                           store.PR
		build, ref, successor, since string
		fields                       []string
		asJSON                       bool
	)
	cmd := &cobra.Command{
		Use:   "who",
		Short: "List live peer sessions on this machine and replicated nodes with the address that reaches each; every flag narrows",
		Args:  cobra.NoArgs,
		RunE: withStore(func(cmd *cobra.Command, st *store.Store, _ []string) error {
			refs, err := refArgs(pr, build, ref)
			if err != nil {
				return err
			}
			if len(refs) > 1 {
				return errors.New("pass one of --pr, --build or --ref")
			}
			if successor != "" {
				return printSuccessor(cmd, st, f.Drive, successor, asJSON)
			}
			if len(refs) == 1 {
				f.Kind, f.Key = refs[0].Kind, refs[0].Key
			}
			if since != "" {
				seq, at, err := parseSince(cmd.Context(), st, since)
				if err != nil {
					return err
				}
				if seq != 0 || at.IsZero() {
					return fmt.Errorf("--since %q: name a duration (24h, 5d), a clock time, a date or an RFC3339 time, since sessions have no seq", since)
				}
				f.All, f.Since = true, at
			}
			if unknown := slices.DeleteFunc(slices.Clone(fields), func(k string) bool { return slices.Contains(viewKeys, k) }); len(unknown) > 0 {
				return fmt.Errorf("--fields: no peer key %s; the keys are %s", strings.Join(unknown, ", "), strings.Join(viewKeys, ","))
			}
			views, err := peers.Resolve(cmd.Context(), st, f)
			if err != nil {
				return err
			}
			if err := markStoodDown(cmd.Context(), st, views); err != nil {
				return err
			}
			if asJSON {
				return writePeersJSON(cmd.OutOrStdout(), views, fields)
			}
			spawns, err := unboundSpawns(cmd.Context(), st, f)
			if err != nil {
				return err
			}
			for _, sp := range spawns {
				task := ""
				if sp.Task != "" {
					task = " task=" + sp.Task
				}
				if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s spawned drive=%s lane=%s by #%d %s brief=%s model=%s%s, not bound yet\n", sp.Lane, sp.Drive, sp.Lane, sp.Seq, render.Stamp(sp.At, st.Now()), sp.Brief, sp.Model, task); err != nil {
					return err
				}
			}
			if len(views) == 0 && len(spawns) == 0 {
				_, err := fmt.Fprintln(cmd.OutOrStdout(), "no matching peers; cci who --all includes sessions that have ended")
				return err
			}
			unnarrowed := f == peers.Filter{Drive: f.Drive}
			var agents, idle, daemons int
			for _, v := range views {
				switch {
				case unnarrowed && v.Role == peers.RoleDaemon:
					daemons++
					continue
				case unnarrowed && v.Lane == "" && (v.Role == peers.RoleAgent || v.Role == peers.RoleWorkflow):
					agents++
					continue
				case unnarrowed && st.Now().Sub(v.LastSeen()) > time.Hour:
					idle++
					continue
				}
				if _, err := fmt.Fprintln(cmd.OutOrStdout(), v.Line(st.Now())); err != nil {
					return err
				}
				for _, line := range v.ClaimLines(st.Now()) {
					if _, err := fmt.Fprintln(cmd.OutOrStdout(), line); err != nil {
						return err
					}
				}
			}
			if agents+idle+daemons == 0 {
				return nil
			}
			if daemons > 0 {
				_, err = fmt.Fprintf(cmd.OutOrStdout(), "+%d more: %d subagents or workflow agents holding no lane, %d idle over an hour, %d daemons; --role agent, --role workflow, --role daemon or --all lists them\n", agents+idle+daemons, agents, idle, daemons)
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "+%d more: %d subagents or workflow agents holding no lane, %d idle over an hour; --role agent, --role workflow or --all lists them\n", agents+idle, agents, idle)
			return err
		}),
	}
	fl := cmd.Flags()
	fl.StringVar(&f.Session, "session", "", "session id or its prefix")
	fl.StringVar(&f.Agent, "agent", "", "the subagent or teammate with this agent id or name")
	fl.StringVar(&f.Origin, "origin", "", "sessions on this node, by id or prefix; - for this machine's own")
	fl.StringVar(&f.Name, "name", "", "the harness name, as ListAgents prints it")
	fl.StringVar(&f.Role, "role", "", "root, lane, desk, watcher, codex, daemon, agent, workflow or session; workflow lists Workflow tool agents by label")
	fl.StringVar(&f.Drive, "drive", "", "sessions bound to this drive")
	fl.StringVar(&f.Alias, "lane", "", "sessions bound as this lane, or under this alias")
	fl.StringVar(&f.Tag, "tag", "", "sessions announced with this tag")
	fl.StringVar(&f.Repo, "repo", "", "sessions in this repository, by owner/name or git common dir")
	fl.StringVar(&f.Worktree, "worktree", "", "sessions whose worktree or cwd is this path")
	fl.StringVar(&f.Branch, "branch", "", "sessions on this branch")
	fl.StringVarP(&f.Query, "query", "q", "", "substring of the name, description, tags, branch, lane, drive or cwd")
	fl.Var((*prFlag)(&pr), "pr", "sessions with a claim on this pull request, explicit or derived from their records: a number, owner/repo#N, or URL")
	fl.StringVar(&build, "build", "", "sessions with a claim on this build id or URL")
	fl.StringVar(&ref, "ref", "", "sessions with a claim on this <kind>:<key>, e.g. branch:yasyf/eng-1062 or thread:C0822AHFY3G/1759")
	fl.StringVar(&f.Rel, "rel", "", "only claims with this relation, e.g. opened, watches, started")
	fl.BoolVar(&f.All, "all", false, "include sessions whose process has ended")
	fl.StringVar(&since, "since", "", "include sessions whose process has ended that were last seen since this time: a duration back (24h, 5d), a Pacific clock time (9:00 AM), a date (2026-10-26) or an RFC3339 time")
	fl.StringSliceVar(&fields, "fields", nil, "with --json, only these keys of each peer, e.g. lane,live,seen_at; env prints only when named")
	fl.StringVar(&successor, "successor-of", "", "print the lane that now stands in for this lane on --drive (default: this session's drive), following every stand-down that named a successor, or nothing when it never stood down with one; with --json, one object naming the drive, the lane, whether it stood down, its successor and the chain")
	fl.BoolVar(&asJSON, "json", false, "one JSON object per peer")
	return cmd
}

// unboundSpawns lists the lanes spawn records started on the filter's drive
// that no thread has bound yet, in the last hour or, with --all, ever, or with
// --since since then, when the filter narrows by nothing but drive, lane and
// the lane role.
func unboundSpawns(ctx context.Context, st *store.Store, f peers.Filter) ([]store.Spawn, error) {
	if f.Session != "" || f.Agent != "" || f.Origin != "" || f.Name != "" || f.Role != "" && f.Role != peers.RoleLane || f.Tag != "" || f.Repo != "" || f.Worktree != "" || f.Branch != "" || f.Query != "" || f.Root || f.Kind != "" || f.Key != "" || f.Rel != "" {
		return nil, nil
	}
	drive, ok, err := knownDrive(ctx, st, f.Drive)
	if err != nil || !ok {
		return nil, nil
	}
	since := st.Now().Add(-time.Hour)
	if f.All {
		since = f.Since
	}
	spawns, err := st.UnboundSpawns(ctx, drive, since)
	return slices.DeleteFunc(spawns, func(sp store.Spawn) bool { return f.Alias != "" && !store.AnswersTo(sp.Lane, f.Alias) }), err
}

var viewKeys = jsonKeys(reflect.TypeFor[peers.View]())

func jsonKeys(t reflect.Type) []string {
	var keys []string
	for i := range t.NumField() {
		field := t.Field(i)
		if field.Anonymous {
			keys = append(keys, jsonKeys(field.Type)...)
			continue
		}
		if name, _, _ := strings.Cut(field.Tag.Get("json"), ","); name != "" && name != "-" {
			keys = append(keys, name)
		}
	}
	return keys
}

func writePeersJSON(w io.Writer, views []peers.View, fields []string) error {
	enc := json.NewEncoder(w)
	for _, v := range views {
		if !slices.Contains(fields, "env") {
			v.Env = nil
		}
		if len(fields) == 0 {
			if err := enc.Encode(v); err != nil {
				return err
			}
			continue
		}
		raw, err := json.Marshal(v)
		if err != nil {
			return err
		}
		var all map[string]json.RawMessage
		if err := json.Unmarshal(raw, &all); err != nil {
			return err
		}
		picked := make(map[string]json.RawMessage, len(fields))
		for _, k := range fields {
			if value, ok := all[k]; ok {
				picked[k] = value
			}
		}
		if err := enc.Encode(picked); err != nil {
			return err
		}
	}
	return nil
}

func markStoodDown(ctx context.Context, st *store.Store, views []peers.View) error {
	drives := map[string]store.StandDowns{}
	for i, v := range views {
		if v.Lane == "" || v.Drive == "" {
			continue
		}
		downs, ok := drives[v.Drive]
		if !ok {
			var err error
			if downs, err = st.StandDowns(ctx, v.Drive); err != nil {
				return err
			}
			drives[v.Drive] = downs
		}
		if down := downs[v.Lane]; down.Seq != 0 {
			views[i].StoodDown = !v.LastSeen().After(down.At)
		}
		if chain := downs.Chain(v.Lane); len(chain) > 0 {
			views[i].Successor = chain[len(chain)-1]
		}
	}
	return nil
}

func printSuccessor(cmd *cobra.Command, st *store.Store, drive, lane string, asJSON bool) error {
	drive, _, err := resolveDriveHints(cmd.Context(), st, drive, driveHints{targets: []string{lane}})
	if err != nil {
		return err
	}
	chain, standDown, err := st.Successors(cmd.Context(), drive, lane)
	if err != nil {
		return err
	}
	successor := ""
	if len(chain) > 0 {
		successor = chain[len(chain)-1]
	}
	if asJSON {
		if chain == nil {
			chain = []string{}
		}
		return json.NewEncoder(cmd.OutOrStdout()).Encode(struct {
			Drive     string   `json:"drive"`
			Lane      string   `json:"lane"`
			StoodDown bool     `json:"stood_down"`
			Record    int64    `json:"record,omitempty"`
			Successor string   `json:"successor"`
			Chain     []string `json:"chain"`
		}{drive, lane, standDown != 0, standDown, successor, chain})
	}
	if successor == "" {
		return nil
	}
	_, err = fmt.Fprintln(cmd.OutOrStdout(), successor)
	return err
}

func announceSelf(ctx context.Context, st *store.Store) error {
	self, window, err := peerIdentity(ctx)
	if err != nil {
		return err
	}
	cwd, err := getwd(ctx)
	if err != nil {
		return fmt.Errorf("resolve cwd: %w", err)
	}
	_, err = peers.Announce(ctx, st, peers.Options{Env: callerIdentity(ctx), Session: self.Session, Agent: self.Agent, Window: window, Cwd: cwd})
	return err
}

func peerIdentity(ctx context.Context) (store.PeerKey, store.Window, error) {
	self := SelfPeer(ctx)
	if self.Session == "" {
		return store.PeerKey{}, store.Window{}, errNoPeerSession
	}
	window, err := thisWindow(ctx)
	if !errors.Is(err, errNoSession) {
		return self, window, err
	}
	if pid := procs.FindAncestor(callerPID(ctx), isCodex); pid != 0 {
		window, err = windowOf(pid)
		return self, window, err
	}
	return self, store.Window{}, nil
}

func isCodex(argv []string) bool {
	for _, a := range argv {
		if filepath.Base(a) == "codex" {
			return true
		}
	}
	return false
}

const relOwns = "owns"

type claimFlags struct {
	forLane   string
	rel       string
	prs       []store.PR
	builds    []string
	branches  []string
	worktrees []string
	issues    []string
	threads   []string
	stacks    []string
	targets   []string
	systems   []string
	refs      []string
	wake      bool
}

func (c *claimFlags) register(cmd *cobra.Command) {
	fl := cmd.Flags()
	fl.StringVar(&c.forLane, "for", "", "the lane whose claims these are, as <lane> or <lane>@<drive>, instead of this session's: the one live local session bound as that lane, else the one live teammate named that lane with no lane yet, which it binds, else the newest ended session bound as that lane, such as a codex lane's")
	fl.StringVar(&c.rel, "rel", relOwns, "the relation: owns, opened, watches, reviews, started, holds, posted, or any verb")
	fl.Var(&prsFlag{prs: &c.prs}, "pr", "pull requests as numbers, owner/repo#N, or URLs (repeatable)")
	fl.StringSliceVar(&c.builds, "build", nil, "build ids or URLs (repeatable)")
	fl.StringSliceVar(&c.branches, "branch", nil, "branch names (repeatable)")
	fl.StringSliceVar(&c.worktrees, "worktree", nil, "worktree paths (repeatable)")
	fl.StringSliceVar(&c.issues, "issue", nil, "issue keys such as ENG-1062 (repeatable)")
	fl.StringSliceVar(&c.threads, "thread", nil, "Slack threads as <channel>/<ts> (repeatable)")
	fl.StringSliceVar(&c.stacks, "stack", nil, "deploy stacks as <project>/<env> (repeatable)")
	fl.StringSliceVar(&c.targets, "target", nil, "release targets (repeatable)")
	fl.StringSliceVar(&c.systems, "subsystem", nil, "subsystems such as sandsql (repeatable)")
	fl.StringSliceVar(&c.refs, "ref", nil, "any other <kind>:<key> (repeatable)")
	fl.BoolVar(&c.wake, "wake", false, "exit non-zero when no cci channel can wake the claiming session on its claims; creates a peer-mail channel subscription when the window has --channels plugin:cc-inbox@cc-inbox and none yet; the claims stay")
}

func (c *claimFlags) holder(ctx context.Context, st *store.Store) (store.PeerKey, error) {
	if c.forLane == "" {
		self, _, err := peerIdentity(ctx)
		return self, err
	}
	lane, drive, hasAt := strings.Cut(c.forLane, "@")
	if lane == "" || hasAt && drive == "" {
		return store.PeerKey{}, fmt.Errorf("--for %s: name the lane as <lane>@<drive>", c.forLane)
	}
	if drive == "" {
		return c.holderWithoutDrive(ctx, st, lane)
	}
	views, err := peers.Resolve(ctx, st, peers.Filter{Origin: peers.LocalOrigin, Drive: drive, Lane: lane})
	if err != nil {
		return store.PeerKey{}, err
	}
	if len(views) == 0 {
		named, err := peers.Resolve(ctx, st, peers.Filter{Origin: peers.LocalOrigin, Agent: lane})
		if err != nil {
			return store.PeerKey{}, err
		}
		var unbound []peers.View
		for _, v := range named {
			if v.Root || v.Lane != "" || v.Drive != "" && v.Drive != drive {
				continue
			}
			_, b, owned, err := st.Owner(ctx, v.Key())
			if err != nil {
				return store.PeerKey{}, err
			}
			if !owned || b.Drive == drive {
				unbound = append(unbound, v)
			}
		}
		if len(unbound) == 1 {
			return unbound[0].Key(), st.BindLane(ctx, unbound[0].Key(), drive, lane, unbound[0].AnnouncedAt)
		}
	}
	if len(views) == 0 {
		ended, err := peers.Resolve(ctx, st, peers.Filter{Origin: peers.LocalOrigin, Drive: drive, Lane: lane, All: true})
		if err != nil {
			return store.PeerKey{}, err
		}
		if len(ended) > 0 {
			return slices.MaxFunc(ended, func(a, b peers.View) int { return a.AnnouncedAt.Compare(b.AnnouncedAt) }).Key(), nil
		}
	}
	switch len(views) {
	case 1:
		return views[0].Key(), nil
	case 0:
		return store.PeerKey{}, fmt.Errorf("--for %s: no session on this machine was ever bound as lane %s in drive %s, and no one live teammate is named %s with no lane yet", c.forLane, lane, drive, lane)
	}
	keys := make([]string, len(views))
	for i, v := range views {
		keys[i] = v.Key().String()
	}
	return store.PeerKey{}, fmt.Errorf("--for %s: %d live sessions are bound as that lane (%s); claim from the lane's own session", c.forLane, len(views), strings.Join(keys, ", "))
}

func (c *claimFlags) holderWithoutDrive(ctx context.Context, st *store.Store, lane string) (store.PeerKey, error) {
	drive, err := callerDrive(ctx, st)
	if err != nil {
		return store.PeerKey{}, err
	}
	views, err := peers.Resolve(ctx, st, peers.Filter{Origin: peers.LocalOrigin, Lane: lane})
	if err != nil {
		return store.PeerKey{}, err
	}
	views, drives := narrowByDrive(views, drive)
	if len(drives) > 1 {
		return store.PeerKey{}, fmt.Errorf("--for %s: live sessions are bound as %s in drives %s; name the lane as <lane>@<drive>", c.forLane, lane, strings.Join(drives, ", "))
	}
	if len(views) == 1 {
		return views[0].Key(), nil
	}
	if len(views) > 1 {
		keys := make([]string, len(views))
		for i, v := range views {
			keys[i] = v.Key().String()
		}
		return store.PeerKey{}, fmt.Errorf("--for %s: %d live sessions are bound as that lane (%s); claim from the lane's own session", c.forLane, len(views), strings.Join(keys, ", "))
	}
	named, err := peers.Resolve(ctx, st, peers.Filter{Origin: peers.LocalOrigin, Agent: lane})
	if err != nil {
		return store.PeerKey{}, err
	}
	type candidate struct {
		view       peers.View
		ownerDrive string
	}
	var unbound []candidate
	for _, v := range named {
		if v.Root || v.Lane != "" {
			continue
		}
		_, b, owned, err := st.Owner(ctx, v.Key())
		if err != nil {
			return store.PeerKey{}, err
		}
		ownerDrive := ""
		if owned {
			ownerDrive = b.Drive
		}
		unbound = append(unbound, candidate{view: v, ownerDrive: ownerDrive})
	}
	if len(unbound) > 1 && drive != "" {
		var inDrive []candidate
		for _, u := range unbound {
			if (u.view.Drive == "" || u.view.Drive == drive) && (u.ownerDrive == "" || u.ownerDrive == drive) {
				inDrive = append(inDrive, u)
			}
		}
		if len(inDrive) > 0 {
			unbound = inDrive
		}
	}
	if len(unbound) == 1 {
		targetDrive := cmp.Or(unbound[0].view.Drive, unbound[0].ownerDrive, drive)
		if targetDrive != "" {
			return unbound[0].view.Key(), st.BindLane(ctx, unbound[0].view.Key(), targetDrive, lane, unbound[0].view.AnnouncedAt)
		}
		return unbound[0].view.Key(), nil
	}
	ended, err := peers.Resolve(ctx, st, peers.Filter{Origin: peers.LocalOrigin, Lane: lane, All: true})
	if err != nil {
		return store.PeerKey{}, err
	}
	if len(ended) > 0 {
		ended, drives := narrowByDrive(ended, drive)
		if len(drives) > 1 {
			return store.PeerKey{}, fmt.Errorf("--for %s: sessions are bound as %s in drives %s; name the lane as <lane>@<drive>", c.forLane, lane, strings.Join(drives, ", "))
		}
		return slices.MaxFunc(ended, func(a, b peers.View) int { return a.AnnouncedAt.Compare(b.AnnouncedAt) }).Key(), nil
	}
	return store.PeerKey{}, fmt.Errorf("--for %s: no session on this machine was ever bound as lane %s, and no one live teammate is named %s with no lane yet", c.forLane, lane, lane)
}

func narrowByDrive(views []peers.View, drive string) ([]peers.View, []string) {
	drives := distinctDrives(views)
	if len(drives) <= 1 || drive == "" {
		return views, drives
	}
	if inDrive := filterDriveViews(views, drive); len(inDrive) > 0 {
		return inDrive, distinctDrives(inDrive)
	}
	return views, drives
}

func callerDrive(ctx context.Context, st *store.Store) (string, error) {
	if self := SelfPeer(ctx); self.Session != "" {
		_, b, ok, err := st.Owner(ctx, self)
		if err != nil {
			return "", err
		}
		if ok && b.Drive != "" {
			return b.Drive, nil
		}
		sub, ok, err := st.SessionSubscription(ctx, self.Session)
		if err != nil {
			return "", err
		}
		if ok && sub.Drive != "" {
			return sub.Drive, nil
		}
	}
	return getenv(ctx, driveEnv), nil
}

func distinctDrives(views []peers.View) []string {
	var drives []string
	for _, v := range views {
		if v.Drive != "" && !slices.Contains(drives, v.Drive) {
			drives = append(drives, v.Drive)
		}
	}
	slices.Sort(drives)
	return drives
}

func filterDriveViews(views []peers.View, drive string) []peers.View {
	var out []peers.View
	for _, v := range views {
		if v.Drive == drive {
			out = append(out, v)
		}
	}
	return out
}

func (c *claimFlags) claims(self store.PeerKey) ([]store.Claim, error) {
	var out []store.Claim
	add := func(kind string, keys []string) {
		for _, key := range keys {
			out = append(out, store.Claim{Session: self.Session, Agent: self.Agent, Rel: c.rel, Kind: kind, Key: key})
		}
	}
	prs := make([]string, len(c.prs))
	for i, pr := range c.prs {
		prs[i] = pr.String()
	}
	add("pr", prs)
	add("build", c.builds)
	add("branch", c.branches)
	for _, wt := range c.worktrees {
		abs, err := filepath.Abs(wt)
		if err != nil {
			return nil, fmt.Errorf("--worktree %s: %w", wt, err)
		}
		add("worktree", []string{abs})
	}
	add("issue", c.issues)
	add("thread", c.threads)
	add("stack", c.stacks)
	add("target", c.targets)
	add("subsystem", c.systems)
	for _, ref := range c.refs {
		kind, key, err := store.ParseRef(ref)
		if err != nil {
			return nil, err
		}
		add(kind, []string{key})
	}
	if len(out) == 0 {
		return nil, errors.New("name at least one artifact: --pr, --build, --branch, --worktree, --issue, --thread, --stack, --target, --subsystem or --ref")
	}
	return out, nil
}

func refArgs(pr store.PR, build, ref string) ([]store.Claim, error) {
	var out []store.Claim
	if pr.Number != 0 {
		out = append(out, store.Claim{Kind: "pr", Key: pr.String()})
	}
	if build != "" {
		out = append(out, store.Claim{Kind: "build", Key: build})
	}
	if ref != "" {
		kind, key, err := store.ParseRef(ref)
		if err != nil {
			return nil, err
		}
		out = append(out, store.Claim{Kind: kind, Key: key})
	}
	return out, nil
}

func newClaimCmd() *cobra.Command {
	var cf claimFlags
	cmd := &cobra.Command{
		Use:   "claim",
		Short: "Tie this session, or with --for another lane's, to artifacts, so cci who --pr, --build or --ref finds it",
		Args:  cobra.NoArgs,
		RunE: withStore(func(cmd *cobra.Command, st *store.Store, _ []string) error {
			holder, err := cf.holder(cmd.Context(), st)
			if err != nil {
				return err
			}
			claims, err := cf.claims(holder)
			if err != nil {
				return err
			}
			if _, err := st.Peer(cmd.Context(), holder); errors.Is(err, sql.ErrNoRows) {
				if err := announceSelf(cmd.Context(), st); err != nil {
					return err
				}
			} else if err != nil {
				return err
			}
			for _, c := range claims {
				got, err := st.Claim(cmd.Context(), c)
				if err != nil {
					return err
				}
				if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s %s\n", got.Rel, got.Ref()); err != nil {
					return err
				}
			}
			switch {
			case cf.rel == string(kinds.Opened):
				err = postOpened(cmd.Context(), st, holder, cf.prs)
			case cf.rel == relOwns && cf.forLane != "":
				err = postAssigned(cmd.Context(), st, holder, cf.prs)
			}
			if err != nil || !cf.wake {
				return err
			}
			return ensureWakeSubscription(cmd.Context(), st, holder, cf.forLane)
		}),
	}
	cf.register(cmd)
	return cmd
}

func ensureWakeSubscription(ctx context.Context, st *store.Store, holder store.PeerKey, forLane string) error {
	sub, subscribed, err := st.SessionSubscription(ctx, holder.Session)
	if err != nil {
		return err
	}
	if subscribed {
		if (harness.Procs{}).Alive(sub.Window.PID, sub.Window.Started) && !channelsOn(ctx, sub.Window.PID) {
			return fmt.Errorf("session %s has no working channel subscription: window %d was not launched with --channels plugin:cc-inbox@cc-inbox, so no record will ever wake it; start Claude Code with --channels plugin:cc-inbox@cc-inbox, or wait with a Monitor over `cci watch`", holder.Session, sub.Window.PID)
		}
		if !sub.PeerOnly() || forLane != "" {
			return nil
		}
		window, werr := thisWindow(ctx)
		if werr != nil || window == sub.Window {
			return nil
		}
		if !channelsOn(ctx, window.PID) {
			return fmt.Errorf("session %s has no channel subscription: window %d was not launched with --channels plugin:cc-inbox@cc-inbox, so no record will ever wake it; start Claude Code with --channels plugin:cc-inbox@cc-inbox, or wait with a Monitor over `cci watch`", holder.Session, window.PID)
		}
		_, err = st.Subscribe(ctx, store.PeerMail(holder.Session, window))
		return err
	}
	var window store.Window
	if forLane == "" {
		if w, werr := thisWindow(ctx); werr == nil {
			window = w
		}
	} else if p, perr := st.Peer(ctx, holder); perr == nil && (harness.Procs{}).Alive(p.PID, p.PIDStarted) {
		window = store.Window{PID: p.PID, Started: p.PIDStarted}
	}
	if window.PID != 0 {
		if !channelsOn(ctx, window.PID) {
			return fmt.Errorf("session %s has no channel subscription: window %d was not launched with --channels plugin:cc-inbox@cc-inbox, so no record will ever wake it; start Claude Code with --channels plugin:cc-inbox@cc-inbox, or wait with a Monitor over `cci watch`", holder.Session, window.PID)
		}
		_, err = st.Subscribe(ctx, store.PeerMail(holder.Session, window))
		return err
	}
	return fmt.Errorf("session %s has no channel subscription, so these claims wake nothing: start Claude Code with --channels plugin:cc-inbox@cc-inbox, or wait with a Monitor over `cci watch`", holder.Session)
}

func postOpened(ctx context.Context, st *store.Store, holder store.PeerKey, prs []store.PR) error {
	drive, lane, ok, err := ownerLane(ctx, st, holder)
	if err != nil || !ok {
		return err
	}
	for _, pr := range prs {
		r := store.Record{ID: "opened:" + pr.String(), Drive: drive, Lane: lane, Kind: kinds.Opened, Text: "opened #" + pr.String(), Source: "claim", Refs: store.Refs{PRs: []store.PR{pr}}}
		if _, _, err := st.Post(ctx, r, 0); err != nil {
			return err
		}
	}
	return nil
}

func postAssigned(ctx context.Context, st *store.Store, holder store.PeerKey, prs []store.PR) error {
	drive, lane, ok, err := ownerLane(ctx, st, holder)
	if err != nil || !ok || len(prs) == 0 {
		return err
	}
	names := make([]string, len(prs))
	for i, pr := range prs {
		names[i] = "#" + pr.String()
	}
	_, _, err = st.Post(ctx, store.Record{Drive: drive, Lane: lane, Kind: kinds.Claim, Text: store.Clip("claim: " + lane + " owns " + strings.Join(names, " ")), Source: "claim", Refs: store.Refs{PRs: prs}}, 0)
	return err
}

func ownerLane(ctx context.Context, st *store.Store, k store.PeerKey) (drive, lane string, ok bool, err error) {
	_, b, ok, err := st.Owner(ctx, k)
	return b.Drive, cmp.Or(b.Lane, "root"), ok, err
}

func newUnclaimCmd() *cobra.Command {
	var cf claimFlags
	cmd := &cobra.Command{
		Use:   "unclaim",
		Short: "Drop this session's, or with --for another lane's, explicit claims on artifacts; derived ones stay with their records",
		Args:  cobra.NoArgs,
		RunE: withStore(func(cmd *cobra.Command, st *store.Store, _ []string) error {
			holder, err := cf.holder(cmd.Context(), st)
			if err != nil {
				return err
			}
			claims, err := cf.claims(holder)
			if err != nil {
				return err
			}
			for _, c := range claims {
				removed, err := st.Unclaim(cmd.Context(), c)
				if err != nil {
					return err
				}
				state := "removed"
				if !removed {
					state = "no such claim"
				}
				if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s %s %s\n", c.Rel, c.Ref(), state); err != nil {
					return err
				}
			}
			return nil
		}),
	}
	cf.register(cmd)
	return cmd
}

func resolveRecipients(ctx context.Context, st *store.Store, drive string, to []string, kind kinds.Kind, force bool, notices io.Writer) ([]string, error) {
	out := make([]string, len(to))
	var reading map[string][]string
	for i, t := range to {
		var err error
		switch target, ok := strings.CutPrefix(t, "peer:"); {
		case ok:
			out[i], err = resolvePeer(ctx, st, t, target)
		case strings.Contains(t, "@") || store.RootName(t) || t == "owner" || t == "all" || steer.IsFullCloudAgentID(t):
			out[i] = t
		default:
			if reading == nil {
				var lanes []string
				for _, candidate := range to {
					if strings.HasPrefix(candidate, "peer:") || strings.Contains(candidate, "@") || store.RootName(candidate) || candidate == "owner" || candidate == "all" || steer.IsFullCloudAgentID(candidate) {
						continue
					}
					lanes = append(lanes, candidate)
				}
				reading, err = laneDrives(ctx, st, lanes)
			}
			var reach store.Reach
			registry := true
			if err == nil {
				if reach, err = st.Reach(ctx, drive, t); errors.Is(err, store.ErrNoLaneRegistry) {
					registry, err = false, nil
				}
			}
			if err == nil && registry && kind != kinds.StandDown {
				err = refuseRetired(ctx, st, drive, t, reach)
			}
			if err == nil && !force && len(reading[t]) == 0 && (!registry || !reach.Started && (t != reach.Stem || len(reach.Holders) == 0)) {
				err = mistypedLane(ctx, st, drive, t)
			}
			if err == nil {
				readers := reading[t]
				if registry && reach.Lane != "" {
					readers = []string{drive}
				}
				out[i], err = routeLane(t, drive, readers, notices)
			}
			if err == nil && registry && out[i] == t && kind != kinds.StandDown && (st.OwnerNode() || reach.Lane != "") {
				tagged := false
				if !reach.Started {
					tagged, err = tagReads(ctx, st, drive, t)
				}
				if err == nil && !tagged {
					err = noticeReach(notices, t, reach)
				}
			}
		}
		if err != nil {
			return nil, err
		}
	}
	if err := noticeUnread(ctx, st, drive, out, kind, notices); err != nil {
		return nil, err
	}
	return out, nil
}

func resolvePeer(ctx context.Context, st *store.Store, t, target string) (string, error) {
	addr, _, err := lookupPeer(ctx, st, t, target)
	return addr, err
}

func lookupPeer(ctx context.Context, st *store.Store, t, target string) (string, peers.View, error) {
	origin, rest := store.SplitPeer(target)
	if origin != "" && rest == store.UserRouterTarget {
		return store.UserAddressOn(origin), peers.View{}, nil
	}
	if origin == "" {
		if x, y, ok := strings.Cut(rest, "/"); ok && x != "" && y != "" {
			nodes, err := st.MemberNodesByName(ctx, x)
			if err != nil {
				return "", peers.View{}, fmt.Errorf("--to %s: %w", t, err)
			}
			if len(nodes) > 0 {
				return lookupUserPeer(ctx, st, t, x, y, nodes)
			}
		} else if !strings.Contains(rest, "/") && rest != "" {
			nodes, err := st.MemberNodesByName(ctx, rest)
			if err != nil {
				return "", peers.View{}, fmt.Errorf("--to %s: %w", t, err)
			}
			if len(nodes) > 0 {
				chosen, err := pickUserNode(ctx, st, nodes)
				if err != nil {
					return "", peers.View{}, fmt.Errorf("--to %s: %w", t, err)
				}
				return store.UserAddressOn(chosen), peers.View{}, nil
			}
		}
	}
	if origin == "" || origin == st.Self() {
		origin = peers.LocalOrigin
	}
	session, agent, _ := strings.Cut(rest, "/")
	if origin != peers.LocalOrigin && agent == "" && (isFullUUID(session) || steer.IsFullCloudAgentID(session)) {
		return store.PeerAddressOn(origin, session), peers.View{}, nil
	}
	v, err := onePeer(ctx, st, peers.Filter{Origin: origin, Session: session, Agent: agent, Root: agent == ""})
	if errors.Is(err, sql.ErrNoRows) && origin == peers.LocalOrigin && agent == "" && steer.IsFullCloudAgentID(session) {
		v, err = onePeer(ctx, st, peers.Filter{Session: session, Root: true})
		if errors.Is(err, sql.ErrNoRows) {
			return store.PeerAddress(session), peers.View{}, nil
		}
	}
	if errors.Is(err, sql.ErrNoRows) {
		v, err = onePeer(ctx, st, peers.Filter{Origin: origin, Name: session, Root: true})
		if err == nil && agent != "" {
			v, err = onePeer(ctx, st, peers.Filter{Origin: origin, Session: v.Session, Agent: agent})
		}
	}
	if self := SelfPeer(ctx); errors.Is(err, sql.ErrNoRows) && origin == peers.LocalOrigin && self.Session != "" {
		v, err = onePeer(ctx, st, peers.Filter{Origin: origin, Session: self.Session, Agent: rest})
	}
	if errors.Is(err, sql.ErrNoRows) {
		return "", peers.View{}, fmt.Errorf("--to %s: no session has that id prefix or name, no agent of it that id or name, and no agent of this session that id or name; cci who --all lists them", t)
	}
	if err != nil {
		return "", peers.View{}, fmt.Errorf("--to %s: %w", t, err)
	}
	if v.Origin != "" {
		return store.PeerAddressOn(v.Origin, v.Key().String()), v, nil
	}
	return store.PeerAddress(v.Key().String()), v, nil
}

func pickUserNode(ctx context.Context, st *store.Store, nodes []string) (string, error) {
	if len(nodes) == 1 {
		return nodes[0], nil
	}
	best := nodes[0]
	var bestAt time.Time
	hasLive := false
	for _, n := range nodes {
		views, err := peers.Resolve(ctx, st, peers.Filter{Origin: n})
		if err != nil {
			return "", err
		}
		if len(views) == 0 {
			continue
		}
		at := views[0].LastSeen()
		if !hasLive || at.After(bestAt) {
			best, bestAt, hasLive = n, at, true
		}
	}
	return best, nil
}

func lookupUserPeer(ctx context.Context, st *store.Store, t, user, target string, nodes []string) (string, peers.View, error) {
	session, agent, hasAgent := strings.Cut(target, "/")
	find := func(all bool) ([]peers.View, error) {
		var matches []peers.View
		seen := map[string]bool{}
		for _, n := range nodes {
			roots, err := peers.Resolve(ctx, st, peers.Filter{Origin: n, Root: true, All: all})
			if err != nil {
				return nil, err
			}
			for _, r := range roots {
				if !strings.HasPrefix(r.Session, session) && r.Name != session {
					continue
				}
				if !hasAgent {
					key := r.Origin + "/" + r.Key().String()
					if !seen[key] {
						seen[key] = true
						matches = append(matches, r)
					}
					continue
				}
				agents, err := peers.Resolve(ctx, st, peers.Filter{Origin: n, Session: r.Session, Agent: agent, All: all})
				if err != nil {
					return nil, err
				}
				for _, a := range agents {
					key := a.Origin + "/" + a.Key().String()
					if !seen[key] {
						seen[key] = true
						matches = append(matches, a)
					}
				}
			}
		}
		return matches, nil
	}
	matches, err := find(false)
	if err != nil {
		return "", peers.View{}, fmt.Errorf("--to %s: %w", t, err)
	}
	if len(matches) == 0 {
		matches, err = find(true)
		if err != nil {
			return "", peers.View{}, fmt.Errorf("--to %s: %w", t, err)
		}
	}
	switch len(matches) {
	case 1:
		v := matches[0]
		return store.PeerAddressOn(v.Origin, v.Key().String()), v, nil
	case 0:
		return "", peers.View{}, fmt.Errorf("--to %s: user %s has no session matching %q; cci who --all lists them", t, user, target)
	default:
		candidates := make([]string, len(matches))
		for i, v := range matches {
			label := fmt.Sprintf("peer:%s/%s", user, v.Thread())
			if v.Name != "" {
				label += fmt.Sprintf(" (%s)", v.Name)
			}
			label += fmt.Sprintf(" [%s]", store.PeerAddressOn(v.Origin, v.Key().String()))
			candidates[i] = label
		}
		return "", peers.View{}, fmt.Errorf("--to %s: %q matches %d sessions of %s: %s", t, target, len(matches), user, strings.Join(candidates, ", "))
	}
}

func isFullUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id.String() == s
}

// onePeer resolves f among live peers first, so a workflow label reused by a
// finished run still names the running agent, then among ended ones.
func onePeer(ctx context.Context, st *store.Store, f peers.Filter) (peers.View, error) {
	v, err := peers.One(ctx, st, f)
	if !errors.Is(err, sql.ErrNoRows) {
		return v, err
	}
	f.All = true
	return peers.One(ctx, st, f)
}

func laneDrives(ctx context.Context, st *store.Store, lanes []string) (map[string][]string, error) {
	views, err := peers.ResolveLanes(ctx, st, lanes)
	if err != nil {
		return nil, err
	}
	out := map[string][]string{}
	for _, v := range views {
		if v.Lane != "" && v.Drive != "" && !slices.Contains(out[v.Lane], v.Drive) {
			out[v.Lane] = append(out[v.Lane], v.Drive)
		}
	}
	return out, nil
}

func routeLane(lane, drive string, reading []string, notices io.Writer) (string, error) {
	switch {
	case len(reading) == 0 || slices.Contains(reading, drive):
		return lane, nil
	case len(reading) > 1:
		slices.Sort(reading)
		return "", fmt.Errorf("--to %s: no live %s reads drive %s, and the live ones read %s; address one as %s@<drive>", lane, lane, drive, strings.Join(reading, ", "), lane)
	}
	addr := lane + "@" + reading[0]
	_, err := fmt.Fprintf(notices, "cci: --to %s: %s reads drive %s, not %s; addressed %s\n", lane, lane, reading[0], drive, addr)
	return addr, err
}

// RetiredLane refuses a post addressed to a lane that stood down, so no order
// waits in a mailbox nobody reads.
type RetiredLane struct{ line, to, down, heir string }

func (e *RetiredLane) Error() string { return e.line }

func refuseRetired(ctx context.Context, st *store.Store, drive, to string, reach store.Reach) error {
	if reach.Lane != "" && (!reach.Down || to == reach.Stem) {
		return nil
	}
	lane, seq, err := st.LastDown(ctx, drive, to)
	if err != nil || seq == 0 {
		return err
	}
	down, err := st.Get(ctx, seq)
	if err != nil {
		return err
	}
	heir, advice := "root", "root"
	if reach.Lane != "" {
		heir, advice = reach.Lane, "its successor "+reach.Lane+", or to root"
	}
	at := fmt.Sprintf("%s stood down at %s (#%d)", lane, render.Stamp(down.At, st.Now()), seq)
	return &RetiredLane{line: fmt.Sprintf("REFUSED: --to %s: %s; post to %s", to, at, advice), to: to, down: at, heir: heir}
}

func tagReads(ctx context.Context, st *store.Store, drive, lane string) (bool, error) {
	views, err := peers.Resolve(ctx, st, peers.Filter{Tag: "reads:" + lane + "@" + drive})
	return len(views) > 0, err
}

func noticeReach(w io.Writer, to string, r store.Reach) error {
	var line string
	switch {
	case to == r.Stem && len(r.Holders) > 1 && (!r.Started || !r.Down):
		readers := []string{r.Holders[0]}
		if r.Started && to != r.Holders[0] {
			readers = []string{to, r.Holders[0]}
		}
		line = fmt.Sprintf("%s run under %s at once; this reaches %s", strings.Join(r.Holders, ", "), r.Stem, strings.Join(readers, " and "))
	case r.Started && !r.Down:
	case r.Down:
		line = fmt.Sprintf("%s stood down, so this reaches %s", to, r.Lane)
	case to == r.Stem && len(r.Holders) == 0:
		line = fmt.Sprintf("no lane holds %s; the first lane to register as %s or %s-<n> reads this", to, to, to)
	case to != r.Stem && len(r.Holders) > 0:
		line = fmt.Sprintf("no lane has registered as %s; %s holds %s, which --to %s reaches, and %s reads this once it registers", to, r.Holders[0], r.Stem, r.Stem, to)
	case to != r.Stem:
		line = fmt.Sprintf("no lane has registered as %s or holds %s; %s reads this once it registers", to, r.Stem, to)
	}
	if line == "" {
		return nil
	}
	_, err := fmt.Fprintf(w, "cci: --to %s: %s\n", to, line)
	return err
}

const (
	unreadNoticePrefix = "cci: --to "
	unreadNoticeMarker = ": no live session reads "
	unreadNoticeTail   = "; the record is stored and waits until one subscribes"
)

type unreadTarget struct {
	to    string
	lane  string
	drive string
}

func noticeUnread(ctx context.Context, st *store.Store, drive string, to []string, kind kinds.Kind, notices io.Writer) error {
	if kind == kinds.StandDown || !st.OwnerNode() {
		return nil
	}
	targets := make([]unreadTarget, 0, len(to))
	seen := make(map[[2]string]bool, len(to))
	for _, t := range to {
		if strings.HasPrefix(t, "peer:") {
			continue
		}
		lane, targetDrive, cross := strings.Cut(t, "@")
		if cross && (lane == "" || targetDrive == "" || strings.Contains(targetDrive, "@")) {
			continue
		}
		if !cross {
			targetDrive = drive
		}
		if store.RootName(lane) || lane == "owner" || lane == "all" || steer.IsFullCloudAgentID(lane) {
			continue
		}
		key := [2]string{targetDrive, lane}
		if seen[key] {
			continue
		}
		seen[key] = true
		targets = append(targets, unreadTarget{to: t, lane: lane, drive: targetDrive})
	}
	if len(targets) == 0 {
		return nil
	}
	views, err := peers.Resolve(ctx, st, peers.Filter{All: true})
	if err != nil {
		return err
	}
	readers := peers.NewReaders(st, views)
	now := st.Now()
	for _, target := range targets {
		read, last, err := readers.Read(ctx, target.drive, target.lane)
		if err != nil {
			return err
		}
		if read {
			continue
		}
		when := "never seen"
		if !last.IsZero() {
			when = "last seen " + render.Stamp(last, now)
		}
		if _, err := fmt.Fprintf(notices, "%s%s%s%s on drive %s, %s%s\n", unreadNoticePrefix, target.to, unreadNoticeMarker, target.lane, target.drive, when, unreadNoticeTail); err != nil {
			return err
		}
	}
	return nil
}

func mistypedLane(ctx context.Context, st *store.Store, drive, lane string) error {
	ok, err := st.Registered(ctx, drive, lane)
	if err != nil || ok {
		return err
	}
	reading, err := laneDrives(ctx, st, nil)
	if err != nil {
		return err
	}
	near := slices.DeleteFunc(slices.Collect(maps.Keys(reading)), func(live string) bool {
		return !mistyped(lane, live) || store.Stem(live) == lane && slices.Contains(reading[live], drive)
	})
	if len(near) == 0 {
		return nil
	}
	if ok, err := st.NamedSuccessor(ctx, drive, lane); err != nil || ok {
		return err
	}
	slices.Sort(near)
	nearest := slices.MinFunc(near, func(a, b string) int {
		return cmp.Compare(distance(lane, a), distance(lane, b))
	})
	return fmt.Errorf("--to %s: no lane on drive %s has registered as %s, which looks like a slip for the live lane %s; --force addresses %s as typed", lane, drive, lane, nearest, lane)
}

var (
	digits     = regexp.MustCompile(`\d+`)
	generation = regexp.MustCompile(`^(.*)-(\d+)$`)
)

func mistyped(lane, live string) bool {
	if digits.ReplaceAllString(lane, "#") == digits.ReplaceAllString(live, "#") {
		family, n, ok := numbered(lane)
		liveFamily, liveN, liveOK := numbered(live)
		return ok && liveOK && family == liveFamily && n < liveN
	}
	return distance(lane, live) <= min(2, len(lane)/4)
}

func numbered(lane string) (string, int, bool) {
	m := generation.FindStringSubmatch(lane)
	if m == nil {
		return "", 0, false
	}
	n, err := strconv.Atoi(m[2])
	return m[1], n, err == nil
}

func distance(a, b string) int {
	prev := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := range len(a) {
		cur := make([]int, len(b)+1)
		cur[0] = i + 1
		for j := range len(b) {
			cost := 1
			if a[i] == b[j] {
				cost = 0
			}
			cur[j+1] = min(prev[j+1]+1, cur[j]+1, prev[j]+cost)
		}
		prev = cur
	}
	return prev[len(b)]
}
