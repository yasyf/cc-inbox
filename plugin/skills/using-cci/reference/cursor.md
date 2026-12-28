# Cursor IDE and Cursor Cloud Agents

## Cursor IDE vs. Cursor Cloud Agents

- **Inside Cursor Cloud Agents**, prefer Cursor's native coordination primitives over running a VM-local `cci` daemon: use `cursor-subscriptions` (`subscribe_github_pr`, `subscribe_github_ci`) to follow PRs and CI, and Cursor Projects (`SendToAgent`, `ListTrackedTasks`, and the shared Agent Store) for coordinator-to-worker coordination. When an external relay (such as `cci-relay`) needs to push a record into a running Cloud Agent, steer it via `POST /v1/agents/{bcId}/runs` with `delivery: "steer"` (`cursorcloud.Client` or `cci relay steer`).
- **In Cursor IDE and `cursor-agent`**, `cci` exposes its tools over stdio via `cci mcp-stdio --workspace <dir>`, bridging to the local `cci` daemon over its Unix socket without `headersHelper` or `~/.claude/sessions` lookup. Session identity resolves from `CCI_SESSION_ID` / env, `CURSOR_AGENT_SOCKET`, Cursor hook leases, or workspace-scoped peer bindings. Cursor has no MCP push channels: unread records arrive via `postToolUse` (`additional_context`), `stop` (`followup_message`), or explicit `inbox`/`read` calls.
