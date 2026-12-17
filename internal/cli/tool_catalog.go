package cli

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"strings"

	mcp "github.com/yasyf/cc-interact/channel"

	"github.com/yasyf/cc-inbox/internal/channel"
	"github.com/yasyf/cc-inbox/internal/daemon"
	"github.com/yasyf/cc-inbox/internal/harness"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/supervisor"
	"github.com/yasyf/cc-inbox/internal/toolserver"
	"github.com/yasyf/cc-inbox/internal/version"
)

const toolDaemonDescription = "Typed cross-session coordination inbox (post, read, inbox, find, close, who, digest)."

var sessionEnvKeys = []string{
	cciSessionEnv,
	piSessionEnv,
	grokSessionEnv,
	sessionEnv,
	codexSessionEnv,
	cursorConversationEnv,
	cursorAgentSocketEnv,
}

type toolCatalogEntry struct {
	tool          mcp.Tool
	readOnly      bool
	destructive   bool
	idempotent    bool
	openWorld     bool
	executionMode string
}

func sharedToolCatalog() []toolCatalogEntry {
	return []toolCatalogEntry{
		{tool: postTool(), readOnly: false, destructive: false, idempotent: false, openWorld: false, executionMode: "sequential"},
		{tool: readTool(), readOnly: true, destructive: false, idempotent: true, openWorld: false, executionMode: "parallel"},
		{tool: inboxTool(), readOnly: false, destructive: false, idempotent: false, openWorld: false, executionMode: "sequential"},
		{tool: findTool(), readOnly: true, destructive: false, idempotent: true, openWorld: false, executionMode: "parallel"},
		{tool: closeTool(), readOnly: false, destructive: false, idempotent: false, openWorld: false, executionMode: "sequential"},
		{tool: whoTool(), readOnly: true, destructive: false, idempotent: true, openWorld: false, executionMode: "parallel"},
		{tool: digestTool(), readOnly: true, destructive: false, idempotent: true, openWorld: false, executionMode: "parallel"},
	}
}

type ToolCatalog struct {
	daemonCtx context.Context
	st        *store.Store
	home      string
	entries   []toolCatalogEntry
	byName    map[string]toolCatalogEntry
}

func NewToolCatalog(daemonCtx context.Context, st *store.Store, home string) *ToolCatalog {
	entries := sharedToolCatalog()
	byName := make(map[string]toolCatalogEntry, len(entries))
	for _, entry := range entries {
		byName[entry.tool.Name] = entry
	}
	return &ToolCatalog{
		daemonCtx: daemonCtx,
		st:        st,
		home:      home,
		entries:   entries,
		byName:    byName,
	}
}

func (c *ToolCatalog) Namespace() toolserver.ToolNamespace {
	return toolserver.ToolNamespace{
		Name:         "cci",
		Aliases:      []string{"cc-inbox"},
		Description:  toolDaemonDescription,
		Instructions: toolsInstructions,
	}
}

func (c *ToolCatalog) Descriptors() []toolserver.ToolDescriptor {
	out := make([]toolserver.ToolDescriptor, len(c.entries))
	for i, e := range c.entries {
		readOnly := e.readOnly
		destructive := e.destructive
		idempotent := e.idempotent
		openWorld := e.openWorld
		out[i] = toolserver.ToolDescriptor{
			Name:        e.tool.Name,
			Description: e.tool.Description,
			InputSchema: e.tool.InputSchema,
			Annotations: &toolserver.ToolAnnotations{
				ReadOnly:    &readOnly,
				Destructive: &destructive,
				Idempotent:  &idempotent,
				OpenWorld:   &openWorld,
			},
			Exposure:      "deferred",
			ExecutionMode: e.executionMode,
		}
	}
	return out
}

func (c *ToolCatalog) HasTool(name string) bool {
	_, ok := c.byName[name]
	return ok
}

func (c *ToolCatalog) Call(ctx context.Context, name string, args json.RawMessage, callCtx toolserver.ToolCallContext, progress func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
	entry, ok := c.byName[name]
	if !ok {
		return toolserver.CallOutcome{
			IsError: true,
			Content: []toolserver.ContentBlock{{Type: "text", Text: "unknown tool: " + name}},
			Error:   &toolserver.ToolError{Code: "not_found", Message: "unknown tool: " + name},
		}
	}

	env := make(map[string]string, len(callCtx.Env)+2)
	maps.Copy(env, callCtx.Env)
	for _, key := range sessionEnvKeys {
		delete(env, key)
	}
	env[cciSessionEnv] = callCtx.SessionID
	switch callCtx.Harness {
	case "pi":
		env[piSessionEnv] = callCtx.SessionID
	case "claude-code":
		env[sessionEnv] = callCtx.SessionID
	case "codex":
		env[codexSessionEnv] = callCtx.SessionID
	case "cursor-ide", "cursor-cloud", "cursor-cli":
		env[cursorConversationEnv] = callCtx.SessionID
	}

	runCtx := ctx
	if v, ok := env["CLAUDE_CONFIG_DIR"]; ok {
		resolved := resolveFromCWD(callCtx.CWD, v)
		env["CLAUDE_CONFIG_DIR"] = resolved
		runCtx = harness.WithConfigDir(runCtx, resolved)
	}
	if v, ok := env[harness.AgentCoreSessionsDirEnv]; ok {
		resolved := resolveFromCWD(callCtx.CWD, v)
		env[harness.AgentCoreSessionsDirEnv] = resolved
		runCtx = harness.WithAgentCoreDir(runCtx, resolved)
	}
	if v := env["PATH"]; v != "" {
		runCtx = supervisor.WithPath(runCtx, v)
	}

	var (
		callSt  *store.Store
		hosted  bool
		cleanup func()
	)
	daemonHome := filepath.Clean(c.home)
	if abs, err := filepath.Abs(daemonHome); err == nil {
		daemonHome = abs
	}
	overrideHome := resolveFromCWD(callCtx.CWD, env[homeEnv])
	if overrideHome != "" {
		targetHome := filepath.Clean(overrideHome)
		if abs, err := filepath.Abs(targetHome); err == nil {
			targetHome = abs
		}
		env[homeEnv] = targetHome
		if targetHome != daemonHome {
			st, err := store.Open(runCtx, targetHome)
			if err != nil {
				return toolserver.CallOutcome{
					IsError: true,
					Content: []toolserver.ContentBlock{{Type: "text", Text: err.Error()}},
					Error:   &toolserver.ToolError{Code: "tool_error", Message: err.Error()},
				}
			}
			cleanup = func() { _ = st.Close() }
			if err := configureStoreOwner(st, targetHome); err != nil {
				cleanup()
				return toolserver.CallOutcome{
					IsError: true,
					Content: []toolserver.ContentBlock{{Type: "text", Text: err.Error()}},
					Error:   &toolserver.ToolError{Code: "tool_error", Message: err.Error()},
				}
			}
			callSt = st
		}
	}
	if callSt == nil {
		view := *c.st
		if err := configureStoreOwner(&view, c.home); err != nil {
			return toolserver.CallOutcome{
				IsError: true,
				Content: []toolserver.ContentBlock{{Type: "text", Text: err.Error()}},
				Error:   &toolserver.ToolError{Code: "tool_error", Message: err.Error()},
			}
		}
		callSt = &view
		hosted = true
	}
	if cleanup != nil {
		defer cleanup()
	}

	pid := 0
	if callCtx.ClientPID != nil {
		pid = *callCtx.ClientPID
	}
	inv := &invocation{
		env: env,
		cwd: callCtx.CWD,
		pid: pid,
		st:  callSt,
	}
	runCtx = context.WithValue(runCtx, invocationKey{}, inv)
	if hosted && c.daemonCtx != nil {
		runCtx = channel.Hosted(runCtx, c.daemonCtx)
	}

	var notify func(string)
	if progress != nil {
		notify = func(msg string) {
			if msg == "" {
				return
			}
			progress(toolserver.ProgressUpdate{
				Message: msg,
				Content: []toolserver.ContentBlock{{Type: "text", Text: msg}},
			})
		}
	}

	text, isErr := entry.tool.Handler(runCtx, args, notify)
	if !isErr {
		return toolserver.CallOutcome{
			IsError: false,
			Content: []toolserver.ContentBlock{{Type: "text", Text: text}},
		}
	}
	msg := cmp.Or(strings.TrimSpace(text), "tool execution failed")
	return toolserver.CallOutcome{
		IsError: true,
		Content: []toolserver.ContentBlock{{Type: "text", Text: text}},
		Error: &toolserver.ToolError{
			Code:    classifyToolError(msg),
			Message: msg,
		},
	}
}

func resolveFromCWD(cwd, raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || filepath.IsAbs(trimmed) || cwd == "" {
		return trimmed
	}
	return filepath.Join(cwd, trimmed)
}

func classifyToolError(msg string) string {
	lower := strings.ToLower(msg)
	switch {
	case strings.HasPrefix(lower, "decode "),
		strings.Contains(lower, ": no field "),
		strings.Contains(lower, ": give "),
		strings.Contains(lower, "expected json object"),
		strings.Contains(lower, "unknown kind"):
		return "invalid_arguments"
	case strings.Contains(lower, "not found"),
		strings.Contains(lower, "no record"):
		return "not_found"
	default:
		return "tool_error"
	}
}

type daemonToolsServer struct {
	srv *toolserver.Server
	ln  *toolserver.Listener
}

func (s *daemonToolsServer) Serve(ctx context.Context) error {
	defer func() { _ = s.ln.Close() }()
	return s.srv.Serve(ctx, s.ln)
}

func (s *daemonToolsServer) CancelCalls() {
	s.srv.CancelCalls()
}

func ServeTools(socketPath string) daemon.ToolsStarter {
	return func(daemonCtx context.Context, st *store.Store, home string, onUpgrade func()) (daemon.ToolsServer, error) {
		var (
			ln  *toolserver.Listener
			err error
		)
		if socketPath != "" {
			ln, err = toolserver.ListenAt(socketPath, "cci", version.String())
		} else {
			ln, err = toolserver.Listen("", "cci", version.String())
		}
		if err != nil {
			return nil, err
		}
		var binaryChanged func() bool
		if exe, err := os.Executable(); err == nil {
			if watcher, err := toolserver.NewExecutableWatcher(exe); err == nil {
				binaryChanged = watcher
			}
		}
		srv := toolserver.New(toolserver.Config{
			Name:          "cci",
			Version:       version.String(),
			Instructions:  toolsInstructions,
			Catalog:       NewToolCatalog(daemonCtx, st, home),
			BinaryChanged: binaryChanged,
			OnUpgrade:     onUpgrade,
		})
		return &daemonToolsServer{srv: srv, ln: ln}, nil
	}
}
