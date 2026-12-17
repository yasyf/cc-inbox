// Package peers is the session registry seen from one session: announcing
// this one, and resolving the others to something a message can reach.
package peers

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/yasyf/cc-inbox/internal/gitinfo"
	"github.com/yasyf/cc-inbox/internal/harness"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/node"
	"github.com/yasyf/cc-inbox/internal/relay"
	"github.com/yasyf/cc-inbox/internal/render"
	"github.com/yasyf/cc-inbox/internal/store"
)

// StaleAfter is how long a peer with no process to check stays live after its last hook call.
const StaleAfter = 15 * time.Minute

// OrcaBinDirEnv names the directory holding the orca CLI in a session Orca launched.
const OrcaBinDirEnv = "ORCA_CLI_BIN_DIR"

// IdentityEnv names the environment variables an announce copies into the peer's env.
var IdentityEnv = []string{"ORCA_TERMINAL_HANDLE", OrcaBinDirEnv, "ORCA_LAUNCH_RUN", "CLAUDE_LONG_RUNNING_DRIVE", "CODEX_THREAD_ID", "PI_SESSION_ID"}

const (
	RoleRoot     = "root"
	RoleLane     = "lane"
	RoleAgent    = "agent"
	RoleWorkflow = "workflow"
	RoleDaemon   = "daemon"
	RoleSession  = "session"
)

// Options describes the announcing session thread: the root thread when
// Agent is empty, else the subagent or teammate the harness calls Agent. An
// empty Role is inferred from its drive binding; Cwd is where git is read.
type Options struct {
	Env         map[string]string
	Session     string
	Agent       string
	AgentName   string
	Window      store.Window
	Cwd         string
	Role        string
	Description string
	Tags        []string
	Speak       bool
	Spawned     time.Time
}

// Announce records the session in the registry and returns its row. With
// Speak, a session bound to a drive also broadcasts a peer record there, so
// a root subscribed with --kind peer hears it join.
func Announce(ctx context.Context, st *store.Store, o Options) (store.Peer, error) {
	p, err := announce(ctx, st, o)
	if err != nil {
		return p, err
	}
	if err := relay.PublishPresence(ctx, st); err != nil {
		return store.Peer{}, err
	}
	if !o.Speak || p.Drive == "" {
		return p, nil
	}
	v, err := One(ctx, st, KeyFilter(p.Key()))
	if err != nil {
		return store.Peer{}, err
	}
	_, _, err = st.Post(ctx, store.Record{Drive: p.Drive, Lane: RegistryLane, Kind: kinds.Peer, Text: store.Clip(v.Line(st.Now())), Source: "post"}, 0)
	return p, err
}

// RegistryLane writes the peer broadcasts, so a root's own announce still
// reaches its reader, which drops its own lane's broadcasts.
const RegistryLane = "registry"

func announce(ctx context.Context, st *store.Store, o Options) (store.Peer, error) {
	cwd, err := filepath.EvalSymlinks(o.Cwd)
	if err != nil {
		return store.Peer{}, fmt.Errorf("resolve cwd: %w", err)
	}
	info, err := gitinfo.Read(cwd)
	if err != nil {
		return store.Peer{}, err
	}
	role := o.Role
	if role == "" {
		role, err = inferRole(ctx, st, store.PeerKey{Session: o.Session, Agent: o.Agent})
		if err != nil {
			return store.Peer{}, err
		}
	}
	env := o.Env
	if env == nil {
		env = map[string]string{}
		for _, name := range IdentityEnv {
			if v := os.Getenv(name); v != "" {
				env[name] = v
			}
		}
	}
	agentName := o.AgentName
	if o.Agent == "" && agentName == "" {
		if dir, err := harness.Dir(ctx); err == nil {
			if windows, err := harness.CurrentSessions(dir); err == nil {
				if w, ok := windows[o.Session]; ok && w.Name != "" {
					agentName = w.Name
				}
			}
		}
	}
	return st.Announce(ctx, store.Peer{
		Session:     o.Session,
		Agent:       o.Agent,
		AgentName:   agentName,
		Role:        role,
		Description: o.Description,
		Tags:        o.Tags,
		Cwd:         info.Cwd,
		Repo:        info.Repo,
		Worktree:    info.Worktree,
		Branch:      info.Branch,
		Remote:      info.Remote,
		PID:         o.Window.PID,
		PIDStarted:  o.Window.Started,
		Env:         env,
		AnnouncedAt: o.Spawned,
	})
}

func inferRole(ctx context.Context, st *store.Store, k store.PeerKey) (string, error) {
	existing, err := st.Peer(ctx, k)
	if err == nil && existing.Role != "" {
		return "", nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	b, ok, err := st.Binding(ctx, k)
	switch {
	case err != nil:
		return "", err
	case ok && b.Root:
		return RoleRoot, nil
	case ok && b.Lane != "":
		return RoleLane, nil
	case k.Agent != "":
		return RoleAgent, nil
	}
	return RoleSession, nil
}

// View is a peer joined with its harness window, if the harness knows one,
// and with the claims a ref selector matched.
type View struct {
	store.Peer
	User      string        `json:"user,omitempty"`
	Name      string        `json:"name,omitempty"`
	Address   string        `json:"address,omitempty"`
	Status    string        `json:"status,omitempty"`
	StatusAt  time.Time     `json:"status_at,omitzero"`
	Live      bool          `json:"live"`
	Claims    []store.Claim `json:"claims,omitempty"`
	StoodDown bool          `json:"stood_down,omitempty"`
	Successor string        `json:"successor,omitempty"`
}

// Filter selects peers. Every set field must match; Session and Origin match
// a prefix, Origin "-" matches this node's own sessions, and Agent matches an
// agent id or name. Root keeps only root threads. Kind, Key and Rel select by
// claim, and a matched peer carries the claims that selected it; a claim made
// by a subagent of a lane selects the lane's thread. With All, Since leaves
// out the ended peers last seen before it. Viewer is the tier of whoever reads
// the result: a paired viewer sees no process, environment or filesystem detail.
type Filter struct {
	Session  string
	Agent    string
	Root     bool
	Origin   string
	Name     string
	Role     string
	Drive    string
	Lane     string
	Alias    string
	Tag      string
	Repo     string
	Worktree string
	Branch   string
	Query    string
	Kind     string
	Key      string
	Rel      string
	All      bool
	Since    time.Time
	Viewer   node.Tier
}

// KeyFilter selects exactly the thread k names, live or not.
func KeyFilter(k store.PeerKey) Filter {
	return Filter{Session: k.Session, Agent: k.Agent, Root: k.Agent == "", All: true}
}

// LocalOrigin is the Filter.Origin that selects this node's own sessions.
const LocalOrigin = "-"

func (f Filter) byClaim() bool {
	return f.Kind != "" || f.Key != "" || f.Rel != ""
}

// Resolve joins the registry with the harness windows and applies f. Without
// All, only live peers are returned.
func Resolve(ctx context.Context, st *store.Store, f Filter) ([]View, error) {
	return resolve(ctx, st, f, nil)
}

// ResolveLanes joins local threads bound to lanes with their harness windows.
func ResolveLanes(ctx context.Context, st *store.Store, lanes []string) ([]View, error) {
	return resolve(ctx, st, Filter{Origin: LocalOrigin}, lanes)
}

func resolve(ctx context.Context, st *store.Store, f Filter, lanes []string) ([]View, error) {
	if f.Origin == st.Self() {
		f.Origin = LocalOrigin
	}
	var rows []store.Peer
	var err error
	if lanes == nil {
		rows, err = st.Peers(ctx, store.PeerQuery{Session: f.Session, Agent: f.Agent, Root: f.Root, Local: f.Origin == LocalOrigin, Drive: f.Drive, Lane: f.Lane, Role: f.Role, All: f.All, Since: f.Since})
	} else {
		rows, err = st.LanePeers(ctx, lanes)
	}
	if err != nil {
		return nil, err
	}
	var claimed map[store.PeerKey][]store.Claim
	if f.byClaim() {
		claims, err := st.Claims(ctx, store.ClaimFilter{Rel: f.Rel, Kind: f.Kind, Key: f.Key})
		if err != nil {
			return nil, err
		}
		claimed = make(map[store.PeerKey][]store.Claim, len(claims))
		holders := map[store.PeerKey]store.PeerKey{}
		for _, c := range claims {
			holder, ok := holders[c.Peer()]
			if !ok {
				if holder, err = laneHolder(ctx, st, c.Peer()); err != nil {
					return nil, err
				}
				holders[c.Peer()] = holder
			}
			claimed[holder] = append(claimed[holder], c)
		}
	}
	dir, err := harness.Dir(ctx)
	if err != nil {
		return nil, err
	}
	readSessions := harness.CurrentSessions
	if lanes != nil {
		readSessions = harness.RecentSessions
	}
	windows, err := readSessions(dir)
	if err != nil {
		return nil, err
	}
	v1Dir, err := harness.AgentCoreDir(ctx)
	if err != nil {
		return nil, err
	}
	v1Windows, err := harness.AgentCoreSessions(v1Dir)
	if err != nil {
		return nil, err
	}
	procs := harness.Procs{}
	for id, ac := range v1Windows {
		s := ac.Session()
		if prev, ok := windows[id]; ok {
			if !s.Alive(procs) && prev.Alive(procs) {
				continue
			}
			if s.Alive(procs) && !prev.Alive(procs) {
				windows[id] = s
				continue
			}
			s.Socket = cmp.Or(s.Socket, prev.Socket)
			if !s.HasV1Name {
				s.Name = cmp.Or(prev.Name, s.Harness)
			}
			s.Status, s.StatusUpdatedAt = mergeStatus(s, prev)
		}
		windows[id] = s
	}
	now := st.Now()
	capacity := len(rows)
	if lanes == nil {
		capacity += len(windows)
	}
	names, err := st.MemberNames(ctx)
	if err != nil {
		return nil, err
	}
	views := make([]View, 0, capacity)
	for _, p := range rows {
		v := View{Peer: p, Live: live(p, now, procs), Claims: claimed[p.Key()]}
		if p.Origin != "" {
			v.Address = store.PeerAddressOn(p.Origin, p.Key().String())
			v.User = names[p.Origin]
		}
		if p.Agent != "" || p.Origin != "" {
			v.Name = p.AgentName
			views = append(views, v)
			continue
		}
		v.Name = p.AgentName
		if w, ok := windows[p.Session]; ok {
			v.Name, v.Address, v.Status, v.Live = w.Name, w.Address(), w.Status, w.Alive(procs) && !p.Superseded
			v.StatusAt = time.UnixMilli(w.StatusUpdatedAt).UTC()
			if v.Cwd == "" {
				v.Cwd = w.Cwd
			}
			delete(windows, p.Session)
		}
		views = append(views, v)
	}
	if lanes == nil {
		registered, err := st.RegisteredRoots(ctx, slices.Collect(maps.Keys(windows)))
		if err != nil {
			return nil, err
		}
		for _, w := range windows {
			if registered[w.SessionID] {
				continue
			}
			views = append(views, View{
				Peer:     store.Peer{Session: w.SessionID, Role: RoleSession, Cwd: w.Cwd, PID: w.PID, SeenAt: time.UnixMilli(w.StatusUpdatedAt).UTC()},
				Name:     w.Name,
				Address:  w.Address(),
				Status:   w.Status,
				StatusAt: time.UnixMilli(w.StatusUpdatedAt).UTC(),
				Live:     w.Alive(procs),
				Claims:   claimed[store.PeerKey{Session: w.SessionID}],
			})
		}
	}
	views = slices.DeleteFunc(views, func(v View) bool { return !f.matches(v) })
	if f.Viewer == node.TierPaired {
		for i := range views {
			views[i].Peer = views[i].Redacted()
		}
	}
	slices.SortFunc(views, func(a, b View) int {
		if a.Live != b.Live {
			if a.Live {
				return -1
			}
			return 1
		}
		return strings.Compare(b.LastSeen().Format(time.RFC3339Nano), a.LastSeen().Format(time.RFC3339Nano))
	})
	return views, nil
}

func laneHolder(ctx context.Context, st *store.Store, k store.PeerKey) (store.PeerKey, error) {
	owner, b, _, err := st.Owner(ctx, k)
	if err != nil || b.Lane == "" {
		return k, err
	}
	return owner, nil
}

func live(p store.Peer, now time.Time, procs harness.Procs) bool {
	switch {
	case p.Superseded:
		return false
	case p.Origin != "":
		return true
	case p.PID != 0:
		return procs.Alive(p.PID, p.PIDStarted)
	}
	return now.Sub(p.SeenAt) < StaleAfter
}

func (f Filter) matches(v View) bool {
	if !f.All && !v.Live || !v.Live && v.SeenAt.Before(f.Since) || f.byClaim() && len(v.Claims) == 0 {
		return false
	}
	worktree := f.Worktree
	if worktree != "" {
		worktree, _ = filepath.Abs(worktree)
		if real, err := filepath.EvalSymlinks(worktree); err == nil {
			worktree = real
		}
	}
	q := strings.ToLower(f.Query)
	return (f.Session == "" || strings.HasPrefix(v.Session, f.Session)) &&
		(f.Agent == "" || v.Agent != "" && (v.Agent == f.Agent || v.AgentName == f.Agent)) &&
		(!f.Root || v.Agent == "") &&
		(f.Origin == "" || f.Origin == LocalOrigin && v.Origin == "" || f.Origin != LocalOrigin && v.Origin != "" && strings.HasPrefix(v.Origin, f.Origin)) &&
		(f.Name == "" || v.Name == f.Name) &&
		(f.Role == "" || v.Role == f.Role) &&
		(f.Drive == "" || v.Drive == f.Drive) &&
		(f.Lane == "" || v.Lane == f.Lane) &&
		(f.Alias == "" || store.AnswersTo(v.Lane, f.Alias)) &&
		(f.Tag == "" || slices.Contains(v.Tags, f.Tag)) &&
		(f.Repo == "" || v.Repo == f.Repo || v.Remote == f.Repo) &&
		(worktree == "" || v.Worktree == worktree || v.Cwd == worktree) &&
		(f.Branch == "" || v.Branch == f.Branch) &&
		(q == "" || strings.Contains(strings.ToLower(strings.Join(append([]string{v.Name, v.User, v.Description, v.Branch, v.Lane, v.Drive, v.Cwd}, v.Tags...), " ")), q))
}

// LastSeen is the newer of the peer's last sighting and its last status.
func (v View) LastSeen() time.Time {
	if v.StatusAt.After(v.SeenAt) {
		return v.StatusAt
	}
	return v.SeenAt
}

// Line renders one peer for a terminal or a handoff note. Its trailing
// address is the string SendMessage accepts.
func (v View) Line(now time.Time) string {
	var b strings.Builder
	name := v.Name
	if name == "" {
		name = "-"
	}
	fmt.Fprintf(&b, "%s %s", name, v.Role)
	if v.User != "" {
		fmt.Fprintf(&b, " user=%s", v.User)
	}
	if v.Drive != "" {
		fmt.Fprintf(&b, " drive=%s", v.Drive)
	}
	if v.Lane != "" {
		fmt.Fprintf(&b, " lane=%s", v.Lane)
	}
	if v.StoodDown {
		b.WriteString(" stood-down")
	}
	if v.Successor != "" {
		fmt.Fprintf(&b, " successor=%s", v.Successor)
	}
	if v.Branch != "" {
		fmt.Fprintf(&b, " branch=%s", v.Branch)
	}
	switch {
	case v.Worktree != "":
		fmt.Fprintf(&b, " wt=%s", v.Worktree)
	case v.Cwd != "":
		fmt.Fprintf(&b, " cwd=%s", v.Cwd)
	}
	switch {
	case !v.Live && v.LastSeen().IsZero():
		b.WriteString(" gone, never seen")
	case !v.Live:
		fmt.Fprintf(&b, " gone, last seen %s", render.Stamp(v.LastSeen(), now))
	case v.Status != "":
		fmt.Fprintf(&b, " %s %s", v.Status, age(now.Sub(v.LastSeen())))
	default:
		fmt.Fprintf(&b, " seen %s", age(now.Sub(v.LastSeen())))
	}
	if v.Description != "" {
		fmt.Fprintf(&b, " %q", v.Description)
	}
	for _, t := range v.Tags {
		fmt.Fprintf(&b, " #%s", t)
	}
	if v.User != "" {
		fmt.Fprintf(&b, " session=%s/%s", v.User, v.Thread())
	} else {
		fmt.Fprintf(&b, " session=%s", v.Thread())
	}
	if v.Address != "" {
		fmt.Fprintf(&b, " -> %s", v.Address)
	}
	return b.String()
}

// ClaimLines renders the claims that selected the peer, one per line, indented under Line.
func (v View) ClaimLines(now time.Time) []string {
	out := make([]string, len(v.Claims))
	for i, c := range v.Claims {
		out[i] = fmt.Sprintf("  %s %s %s", c.Rel, c.Ref(), render.Stamp(c.At, now))
		if c.Source != "claim" {
			out[i] += " (" + c.Source + ")"
		}
	}
	return out
}

// Thread cites the peer as cci post --to peer: accepts it: the short session,
// then the agent's name or id for a subagent or teammate.
func (v View) Thread() string {
	switch {
	case v.Agent != "" && v.AgentName != "":
		return Short(v.Session) + "/" + v.AgentName
	case v.Agent != "":
		return Short(v.Session) + "/" + v.Agent
	}
	return Short(v.Session)
}

// Short is the eight-character prefix agents cite a session by.
func Short(session string) string {
	if len(session) > 8 {
		return session[:8]
	}
	return session
}

func age(d time.Duration) string {
	switch {
	case d < time.Minute:
		return "now"
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	return fmt.Sprintf("%dd", int(d.Hours()/24))
}

// One resolves exactly one peer for f, or an error naming the candidates.
func One(ctx context.Context, st *store.Store, f Filter) (View, error) {
	views, err := Resolve(ctx, st, f)
	if err != nil {
		return View{}, err
	}
	switch len(views) {
	case 0:
		return View{}, sql.ErrNoRows
	case 1:
		return views[0], nil
	}
	names := make([]string, len(views))
	for i, v := range views {
		names[i] = Short(v.Session) + " " + v.Name
		if v.Agent != "" {
			names[i] = v.Thread()
		}
	}
	return View{}, errors.New("ambiguous: " + strings.Join(names, ", "))
}

func mergeStatus(v1, native harness.Session) (string, int64) {
	switch {
	case v1.Status == "" && native.Status == "":
		return "", max(v1.StatusUpdatedAt, native.StatusUpdatedAt)
	case v1.Status == "":
		return native.Status, native.StatusUpdatedAt
	case native.Status == "":
		return v1.Status, v1.StatusUpdatedAt
	case native.StatusUpdatedAt > v1.StatusUpdatedAt:
		return native.Status, native.StatusUpdatedAt
	default:
		return v1.Status, v1.StatusUpdatedAt
	}
}
