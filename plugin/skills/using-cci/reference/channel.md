# Channel subscriptions and Monitor watches

## Receive records over the channel

A session launched with `--channels plugin:cc-inbox@cc-inbox` can take its
records as pushed `<channel source="plugin:cc-inbox:channel">` tags instead
of a Monitor. `cci subscribe` checks the window's launch flags (reading
process arguments or, for a `claude --bg` `--bg-spare` window, the job's
`respawnFlags` under `<config dir>/jobs/<session prefix>/state.json`) and
exits non-zero without storing a subscription when `--channels
plugin:cc-inbox@cc-inbox` (or `--dangerously-load-development-channels`) is
absent, telling you to launch with that flag or wait with a Monitor over
`cci watch`. Resuming a previously subscribed session in an unchanneled window
drops its prior subscription instead of keeping a dead one, and `cci claim
--wake` refuses an unchanneled window the same way. The plugin's `channel`
server, `cci channel --no-tools`, has no
tools, so no tool call, a subagent's included, starts or replaces it; its `cci`
server, the daemon's HTTP endpoint at `127.0.0.1:7377/mcp`, serves the tools.
The channel runs through a `python3` launcher that names no plugin version and
execs the newest installed plugin's own `bin/cci`, so it starts with the same
config in every plugin version and a plugin update and `/reload-plugins` leave
it running. Subscribe once:

```bash
cci subscribe --drive release-demo --reader root --kind incident,decide,ask
```

From this session's start each record addressed to its peer: address arrives,
and after it runs `cci subscribe` each record for its reader too, as a
<channel source="plugin:cc-inbox:channel" seq kind lane> tag whose body is its
compact line under an `@<time>` line,
`<seq> <kind> <lane> [^<re>] [x<closed>] [<repo>#<pr>] [t:<topic>] [+] <text>`;
act on it as on a `cci tail` line. A `+` marks text or a body the line leaves
out, and the read tool prints the record whole; a record addressed to its
reader carries that rest under its line when it fits 2,000 bytes, so it needs
no read. In Bash, `cci show <seq>` prints the record whole too. The PostToolUse
hook skips each record the channel sent, unless the session stops hearing the
channel; a record's cursor moves once this session's transcript shows its tag,
so a restarted channel repeats one it sent before then: skip a seq you have
already handled. In a window launched with the channel, the channel also skips
what the hook delivered first, and because the cursor moves only once the
main-thread transcript shows the tag, a tag Claude Code never showed the
session still reaches it through the hook, and a tag arriving mid-turn can
arrive from the hook as well. The subscription survives compaction and `/clear`,
and the `SessionStart` hook carries it into a resumed session. Re-running
`cci subscribe` replaces it, and `cci unsubscribe` ends it. Only the main
thread subscribes: both commands refuse to run in a subagent or teammate,
whose lane records reach it through the `PostToolUse` hook instead.
The cursor starts at the head when you subscribe and defaults to
`channel-<session>`. A channel Claude Code starts, as on a resume or a
reconnect, begins at the head instead of replaying what the cursor missed. A
`skipped` tag counts the records addressed to the reader from before this
channel started, which the inbox tool reads; a session `cci session register`
keeps gets them instead, its owner records one tag each, then the rest as one
`batch` tag. `cci tail --since` also reads skipped records. Claude Code reads
only a
window's newest channel server and leaves the older ones running, so the newest
to start owns the window: an older one delivers nothing, moves no cursor, and
exits. A subscribed channel that stops any other way, such as Claude Code
closing it on a reconnect, a reload or an exit, posts a `disconnect` record
from the reader's lane to `communicator` and the drive's `root` (skipping the
reader's own lane, or using the registration's `--notify` lanes when set). So
does a channel whose session transcript still lacks a sent tag either once
Claude Code answered two requests built after it went out (the later one three
minutes after), or three minutes after the send while the session sits idle at
a turn end with no requests in between; the next tag the session hears posts
`recovered`, closing it. Stop any Monitor that watched the same records after
subscribing; records in the overlap arrive twice.

A long-lived session, such as a drive's coordinator, communicator or meta
session, registers instead, so cci keeps it alive and its subscription belongs
to an alias rather than to one Claude Code process:

```bash
cci session register release-demo-coordinator --new --cwd ~/work/release-demo --command "claude --channels plugin:cc-inbox@cc-inbox" --resume-prompt "Resume as the coordinator" --drive release-demo --reader root --cursor coordinator
```

It takes the flags `cci subscribe` takes, plus `--command`, `--cwd`,
`--resume-prompt`, `--notify`, and `--session` (this session by default) or
`--new`. cci runs the session in the tmux session named by the alias, where
`cci session run` starts the command and starts it again with `--resume` and
the resume prompt each time Claude Code exits; `cci session attach <alias>`
shows it in a terminal such as Orca's, whose `ORCA_TERMINAL_HANDLE` the tmux
session keeps and each start passes to Claude Code. Each window the session runs in hears
the alias's subscription, and the session never runs `cci subscribe`, which
refuses it, as `cci unsubscribe` does. When its channel disconnects while
Claude Code runs on, or its session stops hearing it, cci types
`/mcp reconnect plugin:cc-inbox:channel` into its tmux session once per open
`disconnect`, and that record goes to each `--notify` lane, or `communicator`
and the drive's `root` (excluding the reader's own lane) by default. Its next channel replays from the cursor: each `owner` record it
missed as its own tag, then the rest as one `batch` tag ending in the
`cci tail` that reads what the tag leaves out. Register the alias again to change what it
delivers; its cursor stays. `cci session list` names each alias, its session,
where it runs and its cursor, and `cci session rm <alias>` ends it.

A `claude --bg` session subscribed with `cci subscribe` gets the same automatic
channel repair without registering in tmux. When its channel disconnects while
Claude Code keeps running, or its session stops hearing tags, cci attaches to
the job with `claude attach <short id>` under a pseudo-terminal, waits for the
prompt to render, types `/mcp reconnect plugin:cc-inbox:channel` and Enter, and
detaches so the session keeps running. It follows the same rules as tmux repair:
skipping an exited or replaced window, skipping when a `disconnect` is already
open, typing at most three reconnects an hour, and waiting for the current turn
to end on the deaf path. Unlike a registered session, its next channel starts
live with a `skipped` tag if records arrived while it was down rather than
replaying them.

Every record addressed to the reader arrives, whatever its kind: no kind list
keeps a lane from a record sent to it, and `cci watch` delivers the same. For
`--reader root` (or `main`), `--batch-kinds` defaults to `done` in a window
launched with `--channels`.

A pull request the session claims reaches its channel with no other flag.
`cci claim --pr 123 --rel landing` is enough, as is the `opened` claim
`ccx vcs ship` makes. The channel reads the claims each time it looks, so a
claim made after subscribing counts and `cci unclaim` stops it. A bare number
claims that pull request in every repo; `owner/repo#123` claims it in one. A
claim delivers two kinds of record that name the pull request:

- each `ejected` record on the `trunk` drive, when Trunk takes it out of its
  merge queue
- each `github` record on the `github` drive, except a check still running
  (`queued`, `in_progress` or `pending`), a check created already `completed`
  or concluded `skipped`, and an `edited`, `labeled` or `unlabeled` pull
  request: a merge, close, reopen, push, draft change, review
  or finished check arrives, so poll neither `gh pr view` nor `gh pr checks`

A commit status, such as `buildkite/test`, names a commit rather than a pull
request. It reaches the session when a `github` pull request record on the same
drive carries that commit for a claimed pull request, as an opened or pushed
one does with its head: `success`, `failure` and `error` arrive, and `pending`
stays off.

A build or stack the session claims brings each `release` record on the
`release` drive that names it, whatever its outcome: `held`, `converged`,
`applied`, `failed` or `cancelled`. `cci claim --build 19053 --rel started`,
`--build https://buildkite.com/forge/release/builds/19053`, and
`cci claim --ref stack:<project>/<env> --wake` (or `--stack <project>/<env>
--wake`) all route matching `release` records to the session's channel, so a
lane waiting on a release or one stack applying claims it and ends its turn
instead of polling.

`release` records with outcome `applied` reach a channel subscription only
through a stack or build claim or explicit addressing, never as a
`--kind release` or `--follow release=release` broadcast, so per-stack
applies do not wake every release subscriber. `cci tail`, `cci find` and
`cci grep` still show them.

Only the channel routes by claim, never the `PostToolUse` hook. To hear every
record of a kind (other than unaddressed `applied` releases), follow its drive:
`cci subscribe --follow trunk=ejected`, `--follow github=github` or
`--follow release=release`.

`--batch-kinds report,note` holds those addressed kinds off a window until one
tag carries them together, at most every five minutes and at once ahead of any
other record, so they never wake it alone (keeping kinds separate). A `batch`
tag carries several records, one compact line each: the newest per lane and
topic, per pull request for head, and per pull request and check for github,
within about 3 KB, ending in a `+N more` line naming the cci tail that reads
the rest. `cci tail --to <lane> --mail`, from
the thread bound as that lane, reads its mail through the hook's cursor, so a
wait and the hook deliver a record once. `--to <stem> --mail` from a numbered
lane that holds the stem reads the same mail through the same cursor. A delivered line names no recipients;
`cci show <seq>` does.
`--mute-kinds report,opened` keeps those kinds off the channel and out of the
hook's delivery when they are not addressed to the reader, those to `all`
included; one addressed to the reader still arrives, and `cci tail` still reads
them all. An `urgent` record repeating its lane's `urgent` topic within 30
minutes reaches no channel and no hook, for any reader; post a stall once and
repeat it no sooner than every 30 minutes. `cci me` prints the window's
subscription, to confirm a subscribe took.

## Watch GO lines with a Monitor

Run the watch as a persistent Monitor's command:

```bash
cci watch --drive monitor-demo --kind go --cursor monitor
```

It polls once a second until interrupted. Restart it with the same cursor.
A session that can take the channel subscribes once instead, as the section above says.
Without a saved cursor or explicit window, it starts at the current head.
Use one cursor per filtered watch.

Text record lines print whole unless `--width N` clips them before reply
marks.
Watch has no total byte budget in text or JSON form.

## Cursor IDE, `cursor-agent`, and Cloud Agents

Cursor does not support Claude Code MCP push channels (`notifications/claude/channel`)
or HTTP MCP `headersHelper`:

- **Cursor IDE and `cursor-agent`**: run the stdio MCP server (`cci mcp-stdio --workspace <dir>`),
  which relays over the local `cci` daemon's Unix socket (`cci.sock`) and resolves the
  active session from `CCI_SESSION_ID` / environment variables, `CURSOR_AGENT_SOCKET`,
  Cursor hook leases written by `cci hook`, or workspace-scoped peer bindings. Unread
  records addressed to your lane arrive via Cursor's `postToolUse` (`additional_context`)
  and `stop` (`followup_message`) hooks, or on demand via `inbox` and `read`.
- **Cursor Cloud Agents**: prefer `cursor-subscriptions` (`subscribe_github_pr`,
  `subscribe_github_ci`) for PR and CI updates and Cursor Projects (`SendToAgent`,
  `ListTrackedTasks`) for multi-agent coordination instead of running a VM-local `cci`
  daemon. To push external `cci-relay` events into a running Cloud Agent, deliver them
  via `POST /v1/agents/{bcId}/runs` with `delivery: "steer"` using `cursorcloud.Client`
  or `cci relay steer --agent <bcId> --text <msg>`.
