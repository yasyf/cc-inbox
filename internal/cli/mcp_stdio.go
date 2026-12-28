package cli

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
	mcp "github.com/yasyf/cc-interact/channel"

	"github.com/yasyf/cc-inbox/internal/channel"
	"github.com/yasyf/cc-inbox/internal/hook"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/version"
)

const stdioToolsInstructions = "This MCP server exposes cci's tools (post, read, inbox, find, close, who, digest) over stdio for Cursor and other stdio MCP hosts. " +
	"Unlike Claude Code, Cursor has no channel push server: read unread records with inbox/read or through Cursor hooks. " +
	"Inside Cursor Cloud Agents, prefer cursor-subscriptions for GitHub PR/CI events and SendToAgent/ListTrackedTasks for Cursor Project coordination. " +
	"Load the `using-cci` skill (`reference/cursor.md`) for full usage."

type mcpStdioOptions struct {
	Workspace string
	Session   string
	Drive     string
	Lane      string
	LeaseFile string
	Resumed   bool
}

func (o mcpStdioOptions) reexecArgs() []string {
	args := []string{"mcp-stdio"}
	if o.Workspace != "" {
		args = append(args, "--workspace", o.Workspace)
	}
	if o.Session != "" {
		args = append(args, "--session", o.Session)
	}
	if o.Drive != "" {
		args = append(args, "--drive", o.Drive)
	}
	if o.Lane != "" {
		args = append(args, "--lane", o.Lane)
	}
	if o.LeaseFile != "" {
		args = append(args, "--lease-file", o.LeaseFile)
	}
	return args
}

func newMCPStdioCmd() *cobra.Command {
	var opts mcpStdioOptions
	cmd := &cobra.Command{
		Use:   "mcp-stdio",
		Short: "Run the cci tools MCP server over stdio (for Cursor and other stdio MCP hosts)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			var (
				baseInv invocation
				cleanup func()
			)
			if inv := invoked(ctx); inv != nil {
				baseInv = *inv
			} else {
				st, err := openStore(ctx)
				if err != nil {
					return err
				}
				cleanup = func() { _ = st.Close() }
				cwd, err := os.Getwd()
				if err != nil {
					cleanup()
					return err
				}
				baseInv = invocation{
					env: requestEnv(os.Environ()),
					cwd: cwd,
					pid: os.Getpid(),
					st:  st,
				}
			}
			if cleanup != nil {
				defer cleanup()
			}
			srv := mcp.NewServer(mcp.ServerInfo{
				Name:         "cci",
				Version:      version.String(),
				Instructions: stdioToolsInstructions,
				Resumed:      opts.Resumed,
			}, stdioTools(opts, baseInv))
			return channel.ServeToolsCommand(ctx, srv, cmd.InOrStdin(), cmd.OutOrStdout(), opts.reexecArgs())
		},
	}
	cmd.Flags().StringVar(&opts.Workspace, "workspace", "", "workspace directory for hook lease and workspace-scoped binding resolution")
	cmd.Flags().StringVar(&opts.Session, "session", "", "explicit session id override")
	cmd.Flags().StringVar(&opts.Drive, "drive", "", "default drive when unbound")
	cmd.Flags().StringVar(&opts.Lane, "lane", "", "default lane when tool arguments omit lane")
	cmd.Flags().StringVar(&opts.LeaseFile, "lease-file", "", "path to a Cursor hook session lease file")
	cmd.Flags().BoolVar(&opts.Resumed, channel.Resumed, false, "skip the handshake: the cci this replaced already finished it")
	_ = cmd.Flags().MarkHidden(channel.Resumed)
	return cmd
}

func stdioTools(opts mcpStdioOptions, base invocation) []mcp.Tool {
	tools := channelTools()
	for i := range tools {
		orig := tools[i].Handler
		name := tools[i].Name
		tools[i].Handler = func(ctx context.Context, raw json.RawMessage, notify func(string)) (string, bool) {
			callCtx, args := prepareStdioCall(ctx, opts, base, name, raw)
			return orig(callCtx, args, notify)
		}
	}
	return tools
}

func prepareStdioCall(ctx context.Context, opts mcpStdioOptions, base invocation, toolName string, raw json.RawMessage) (context.Context, json.RawMessage) {
	env := maps.Clone(base.env)
	if env == nil {
		env = map[string]string{}
	}
	workspace := resolveStdioWorkspace(opts.Workspace, env, base.cwd)
	callInv := base
	callInv.env = env
	callInv.cwd = workspace

	baseCtx := context.WithValue(ctx, invocationKey{}, &callInv)
	resolved := resolveStdioBinding(baseCtx, base.st, opts, env, workspace)
	if resolved.SessionID != "" {
		env[cciSessionEnv] = resolved.SessionID
	}
	if drive := cmp.Or(opts.Drive, resolved.Drive); drive != "" && env[driveEnv] == "" {
		env[driveEnv] = drive
	}
	if lane := cmp.Or(opts.Lane, resolved.Lane); lane != "" {
		raw = defaultToolLane(toolName, raw, lane)
	}
	return context.WithValue(ctx, invocationKey{}, &callInv), raw
}

func resolveStdioWorkspace(flagWorkspace string, env map[string]string, baseCwd string) string {
	ws := cmp.Or(strings.TrimSpace(flagWorkspace), strings.TrimSpace(env[piProjectDirEnv]), strings.TrimSpace(env[cursorProjectDirEnv]), baseCwd)
	if ws != "" && !filepath.IsAbs(ws) && baseCwd != "" {
		ws = filepath.Join(baseCwd, ws)
	}
	return ws
}

type stdioBinding struct {
	SessionID string
	Drive     string
	Lane      string
}

func resolveStdioBinding(ctx context.Context, st *store.Store, opts mcpStdioOptions, env map[string]string, workspace string) stdioBinding {
	if s := strings.TrimSpace(opts.Session); s != "" {
		return stdioBinding{SessionID: s}
	}
	if s := resolveEnvSession(ctx); s != "" {
		return stdioBinding{SessionID: s}
	}
	now := st.Now()
	if leasePath := cmp.Or(strings.TrimSpace(opts.LeaseFile), strings.TrimSpace(env[sessionLeaseEnv])); leasePath != "" {
		if lease, ok, err := hook.ReadLeaseFile(leasePath, now); err == nil && ok {
			return stdioBinding{SessionID: lease.SessionID, Drive: lease.Drive, Lane: lease.Lane}
		}
	}
	if home := st.HomeDir(); home != "" && workspace != "" {
		if lease, ok, err := hook.ReadLease(home, workspace, now); err == nil && ok {
			return stdioBinding{SessionID: lease.SessionID, Drive: lease.Drive, Lane: lease.Lane}
		}
	}
	if workspace != "" {
		if b, ok := workspacePeerBinding(ctx, st, workspace); ok {
			return b
		}
	}
	return stdioBinding{}
}

func workspacePeerBinding(ctx context.Context, st *store.Store, workspace string) (stdioBinding, bool) {
	canonWS := hook.CanonicalWorkspace(workspace)
	if canonWS == "" {
		return stdioBinding{}, false
	}
	rows, err := st.Peers(ctx, store.PeerQuery{Local: true, Root: true})
	if err != nil || len(rows) == 0 {
		return stdioBinding{}, false
	}
	var (
		exactUnbound   *store.Peer
		subtreeBound   *store.Peer
		subtreeUnbound *store.Peer
	)
	for i := range rows {
		p := &rows[i]
		if p.Session == "" || p.Superseded || p.Role == peers.RoleDaemon {
			continue
		}
		wt := hook.CanonicalWorkspace(p.Worktree)
		cwd := hook.CanonicalWorkspace(p.Cwd)
		bound := p.Drive != "" || p.Lane != ""
		if wt == canonWS || cwd == canonWS {
			if bound {
				return stdioBinding{SessionID: p.Session}, true
			}
			if exactUnbound == nil {
				exactUnbound = p
			}
			continue
		}
		if wt != "" && strings.HasPrefix(canonWS, wt+string(filepath.Separator)) {
			if bound && subtreeBound == nil {
				subtreeBound = p
			} else if !bound && subtreeUnbound == nil {
				subtreeUnbound = p
			}
		}
	}
	for _, candidate := range []*store.Peer{exactUnbound, subtreeBound, subtreeUnbound} {
		if candidate != nil {
			return stdioBinding{SessionID: candidate.Session}, true
		}
	}
	return stdioBinding{}, false
}

func defaultToolLane(toolName string, raw json.RawMessage, lane string) json.RawMessage {
	switch toolName {
	case "post", "close", "inbox":
	default:
		return raw
	}
	var obj map[string]json.RawMessage
	if len(raw) == 0 {
		obj = map[string]json.RawMessage{}
	} else if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return raw
	}
	if existing, ok := obj["lane"]; ok && strings.TrimSpace(word(existing)) != "" {
		return raw
	}
	encoded, err := json.Marshal(lane)
	if err != nil {
		return raw
	}
	obj["lane"] = encoded
	out, err := json.Marshal(obj)
	if err != nil {
		return raw
	}
	return out
}
