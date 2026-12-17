# cc-inbox

**Local, typed, append-only inbox CLI (cci) and Claude Code plugin for multi-agent drive coordination with bounded reads**

## Get started

Install the CLI with Homebrew:

```bash
brew install yasyf/tap/cci
```

Post an ask, answer it with a GO, and read the drive:

```bash
cci post --drive demo --lane planner --kind ask --topic rollout --text 'Ready to deploy?'
cci post --drive demo --lane root --kind go --topic rollout --text 'Deploy after the checks pass.'
cci tail --drive demo --since 0
```

```text
#1
#2
#1 <time> ASK planner [rollout] Ready to deploy?
#2 <time> GO root [rollout] Deploy after the checks pass.
```

Output was captured from separate empty stores for each example. Console times
are shown as `<time>`, session IDs as `<session>`, and the working directory as
`<cwd>`. Sequence numbers depend on the records already in your store.

<details>
<summary>Install with Go</summary>

```bash
go install github.com/yasyf/cc-inbox/cmd/cci@latest
```

</details>

Driving with an agent? Paste this:

```bash
claude plugin marketplace add yasyf/cc-inbox
claude plugin install cc-inbox@cc-inbox
```

After a cc-inbox release workflow finishes, move every install on the machine
with one command:

```bash
cci upgrade
```

It runs `claude plugin marketplace update cc-inbox` and `claude plugin update`
when the plugin is installed, `brew upgrade --cask` when the cask is, and
replaces each standalone `cci` on `PATH`, such as `~/.local/bin/cci`, from the
release asset. Then it runs `serve` from the newest install, standalone copies
included, which moves the daemon onto it.

An older `cci` hands each call to the newest plugin or cask install only once
that install has run on this machine. Until then it starts the new install
once in the background to warm it, and serves the call itself.

The plugin includes the [using-cci skill](plugin/skills/using-cci/SKILL.md) and
[hooks](#plugin-hooks). Drive coordination goes to `cci`. Durable rulings,
runbooks, and design docs stay in `cc-notes`. Use `decision` for a call a lane
made that other lanes build on; use `decide` to request a decision.

---

## Use cases

### Resume after compaction without rereading the inbox

The root reads drive coordination through `cci digest`, `cci tail`, and
`cci watch`. `cci tail` saves what it printed under the current session's cursor,
so later reads skip those records after conversation compaction.

Inside Claude Code, bind the root to a drive. `cci drive use` requires
`CLAUDE_CODE_SESSION_ID`; keep the value supplied by the session. Each bind
sets that session's cursor to the drive's latest record, including when you
bind the same drive again. An empty drive starts at sequence 0. Subagents
share the parent's session ID; one whose Bash commands carry `CCI_AGENT_ID`
binds, claims and reads as its own thread, and one without it acts as the
root, so give each such lane a named cursor for its reads.

```console
$ cci drive use release-demo --root
session <session> -> release-demo
$ cci post --lane api --kind state --text 'Checks passed.'
#1
$ cci tail
#1 <time> STATE api Checks passed.
$ cci post --lane api --kind done --text 'Fix ready for review.'
#2
$ cci tail
#2 <time> DONE api Fix ready for review.
$ cci tail
```

After binding, tail starts with records posted after the bind. Only the new
record appears after the next post; another read prints nothing. The cursor
survives conversation compaction. Reads advance it only through printed records;
rebinding resets it to the drive's latest record. Named lane cursors are
unchanged, and one with no saved position reads the past hour.

An explicit `--since` accepts a sequence number, a duration such as `90m`,
`36h`, `5d` or `2w`, a local clock time such as `09:00` or `9:00 AM` (the latest
one at or before now), a date such as `2026-10-26`, or an RFC 3339 time, and leaves the cursor untouched, even when `--cursor` is also set. Use
`--since 0` to replay older records. `--kind` accepts repeated flags or
comma-separated kinds, such as `--kind hold,defect`.

Lanes read their deliveries with `cci tail --cursor api --reader api`, so their
reads do not advance the root's position. This delivers records addressed to
`api` and broadcasts from other lanes, excluding `api`'s own broadcasts.

### Watch only GO lines in a Monitor

A Monitor tailing a markdown file receives status chatter alongside permissions
to proceed. Filter by kind instead. Post two events, then run a two-second sample
that reads the last hour:

```bash
cci post --drive monitor-demo --lane api --kind state --text 'Checks passed.'
cci post --drive monitor-demo --lane root --kind go --topic rollout --text 'Deploy after the checks pass.'
cci watch --drive monitor-demo --kind go --cursor monitor --since 1h --for 2s
```

```text
#1
#2
#2 <time> GO root [rollout] Deploy after the checks pass.
```

The watch prints only the GO record. For a persistent Monitor, omit `--for`:
the watch then runs until it is interrupted. A watch restarted with the same
cursor and no `--since` resumes after the last printed record. A watch without a saved cursor or
an explicit time window starts at the current head.

### Receive records in the session without a Monitor

A Monitor holds a process open for the whole session, and a record posted
while it is down waits until it restarts. The plugin's channel removes the
Monitor. Each new record is pushed into the session as soon as it is posted.
The plugin declares two Model Context Protocol (MCP) servers. `channel`,
`cci channel --no-tools`, runs once per session through a `python3` launcher
that names no plugin version and execs the newest installed plugin's own
`bin/cci`, so it starts with the same config in every plugin version and a
plugin update and `/reload-plugins` leave it running. It delivers records and
has no tools, so no tool call, a subagent's included, ever starts or replaces
it. `cci` serves the tools and delivers nothing: the daemon answers it over
HTTP at `127.0.0.1:7377/mcp`, so no session runs a tools process of its own.
The plugin's `scripts/tools-headers.sh` sends the session's `claude` pid with
each connection, and the daemon reads that pid's entry in
`~/.claude/sessions` on every tool call for the session id and cwd. Launch the session
with the channel enabled, then subscribe once:

```bash
claude --channels plugin:cc-inbox@cc-inbox
```

```bash
cci subscribe --drive release-demo --reader root --kind incident,decide,ask --mute-kinds state,review,note
```

```text
window 29348 (session 900424b6-…) subscribed: drive release-demo as root, kinds incident,decide,ask, muted state,review,note, batched done, topic kinds none, followed none, urgent repeats held 30m0s, cursor channel-900424b6-… at #28325; records arrive as <channel source="plugin:cc-inbox:channel"> tags
```

`cci subscribe` checks that the window was launched with
`--channels plugin:cc-inbox@cc-inbox` (reading process arguments or, for a
`claude --bg` `--bg-spare` window, the job's `respawnFlags` under
`<config dir>/jobs/<session prefix>/state.json`) and exits non-zero without
storing a subscription when it was not, pointing to `--channels
plugin:cc-inbox@cc-inbox` or a Monitor over `cci watch`.

What arrives:

- every record addressed to `root` or to its other name, `main`, whatever its
  kind;
- other lanes' broadcasts of each `--kind` (excluding unaddressed `release`
  records with outcome `applied`, which arrive only through a stack or build
  claim or explicit addressing);
- records on the `trunk`, `github`, and `release` drives matching pull
  requests, builds, or stacks this session claims (for example
  `cci claim --ref stack:<project>/<env> --wake` for one stack applying).

No kind list keeps a reader from a record addressed to it. In a window launched
with `--channels`, `--batch-kinds` defaults to `done` for `root`, so a lane's
`done` arrives in the next batch while `answer` and `owner` arrive at once.

What never arrives:

- records of a `--batch-kinds` kind addressed to the reader, on arrival: the
  channel carries them together in one tag, at most every five minutes and at
  once ahead of any other record, and the hook leaves them to it. A tag keeps
  the newest record per lane and topic, and per pull request for `head`, within
  about 3 KB, and ends in a `+N more` line naming the `cci tail` that reads the
  rest. A window not launched with `--channels` cannot use this flag;
- records of a `--mute-kinds` kind not addressed to the reader, those to `all`
  included; neither the channel nor the `PostToolUse` hook delivers them, and
  `cci tail` still reads them. One addressed to the reader still arrives;
- an `urgent` record whose lane posted another `urgent` record with the same
  `--topic` within the previous 30 minutes. The first of a run arrives, a
  repeat 30 minutes or more after the last one arrives again, and `cci tail`
  reads every one. This holds for every lane's hook delivery too.

`cci me` prints the window's subscription under its registry line, so a check
that a subscription took is `cci me`.

Each record arrives as one tag whose `seq`, `kind`, and `lane` attributes
carry the record's header and whose body is its compact line under an
`@<clock>` line, the form a batch tag and text `tail` use. A text the store cut
at 400 characters, or a record with a body, shows `+` before its text; the
`read` tool or `cci show <seq>` prints the whole record.

In a window launched with the channel, the `PostToolUse` hook
skips records the channel delivered, and the channel skips records the hook
delivered first. The subscription's cursor starts at the head when you
subscribe, and the channel moves it past a record only once the session's
transcript, `<config dir>/projects/*/<session>.jsonl`, shows that record's tag
on the main thread, in the order the tags went out. A tag Claude Code never
showed the session leaves the cursor where it was, so the hook still delivers
that record. Claude Code writes a tag that arrives mid-turn after the hook
runs, so such a record can arrive twice. A channel Claude Code starts, as on a resume or a reconnect,
begins at the head instead of replaying what the cursor missed: one `skipped`
tag counts the records addressed to the reader it passed over, and the `inbox`
tool or `cci tail --since` reads them. A registered session's channel replays
instead: each `owner` record its cursor missed arrives as its own tag, then the
rest as one `batch` tag, less what the hook already delivered. Claude Code reads only a window's newest
channel server and leaves the older ones running, so the newest to start owns
the window: an older one delivers nothing, moves no cursor, and exits. A
subscribed channel that stops any other way, such as Claude Code closing it on
a reconnect, a reload or an exit, posts a `disconnect` record from the reader's
lane to `communicator` and the drive's `root` (skipping the reader's own lane,
or using a registration's `--notify` lanes when set), naming the window, the
session and `/mcp reconnect plugin:cc-inbox:channel`. So does a channel whose
session stops hearing it: a tag its transcript still lacks either once Claude
Code answered two requests built after the channel sent it (the later one three
minutes after, since Claude Code folds each queued message into the next request
it builds while a long tool call builds none), or three minutes after the send
while the session sits idle at a turn end with no requests in between. For a
registered tmux session or a `claude --bg` background session whose Claude Code
process is still running, cci repairs the channel automatically by typing
`/mcp reconnect plugin:cc-inbox:channel` into its tmux pane or through
`claude attach <short id>` under a pseudo-terminal and detaching, at most three
times an hour, skipping exited or replaced windows and already-open disconnects,
and waiting for the current turn to end when the session went deaf. The next
tag the session hears posts `recovered`, which closes it; a daemon handing its
channels to a new release posts neither. The cursor defaults to `channel-<session>`; give each subscription
its own cursor. When a Monitor watched the same records, stop it after
subscribing; records in the overlap arrive twice. A subscription belongs to the
Claude Code window: compaction and `/clear` keep it, and the `SessionStart`
hook moves it to the new window when the session is resumed with channels
(and drops any prior subscription if the session resumes without channels).
`cci unsubscribe` stops delivery. Subagents and teammates share the window
but never see its channel tags, so both commands refuse to run where
`CCI_AGENT_ID` is set rather than replace the root's subscription with a
lane's.

Claude Code delivers channel tags only from plugins named in `--channels` at
launch. An organization whose managed settings set `allowedChannelPlugins`
must also list `cc-inbox@cc-inbox`.

### Find why a stack cannot deploy

Attach the stack and target to both the problem and the work addressing it.
This keeps the dashboard's stack query useful as different lanes post updates:

```bash
cci post --drive stack-demo --lane walker --kind defect --stack api/plat-usw2-prod --target api --text 'Wave cycle blocks this stack.'
cci post --drive stack-demo --lane walker --kind blocked --stack api/plat-usw2-prod --target api --re 1 --text 'Platy cannot deploy this stack.'
cci post --drive stack-demo --lane wave-fix --kind opened --pr 30440 --stack api/plat-usw2-prod --target api --resolves 1 --text 'Fix ready for review.'
cci tail --drive stack-demo --stack api/plat-usw2-prod --since 0
```

```text
#1
#2
#3
@<time>
1 defect walker stack:api/plat-usw2-prod target:api Wave cycle blocks this stack. [RE #2] [RESOLVED #3]
2 blocked walker ^1 stack:api/plat-usw2-prod target:api Platy cannot deploy this stack.
3 opened wave-fix x1 #30440 stack:api/plat-usw2-prod target:api Fix ready for review.
```

The `opened` record explicitly resolves the defect. The deployment block stays
open until a later record closes it. Once the stack can deploy, post:

```bash
cci post --drive stack-demo --lane walker --kind unblock --stack api/plat-usw2-prod --target api --re 2 --text 'Platy can deploy this stack.'
```

Add `--json` to the tail command to read each opener's computed `status`.

### Move a drive off markdown inbox files

Existing desks may still append to inbox files while the root moves to `cci`.
Import inbox files that lanes append to; the long-running runner's
`runner-state.md` is a rendered view rewritten in place, not an inbox.
Import a file once to register it, then read its records through a cursor:

```console
$ printf '%s\n' 'GO root Deploy after the checks pass.' > legacy.md
$ cci import legacy.md --drive migration
<cwd>/legacy.md: 1 entries, 1 new, 0 reparsed
$ cci tail --drive migration --cursor root
#1 <time> GO root Deploy after the checks pass.
```

The daemon refreshes registered imports every second. Run `cci serve` to start
or reuse it, or start any Claude Code session with the plugin installed.
Append another record:

```bash
cci serve
printf '%s\n' 'STATE api Checks passed.' >> legacy.md
```

After the next refresh, read the new record with the same cursor:

```bash
cci tail --drive migration --cursor root
```

`cci import` tracks offsets, inodes, and the parser version. It rereads files
from the start when they shrink or rotation replaces them, and imports each
source line at most once per drive.

The store remembers every line it has consumed, including lines a reparse
skipped and records `cci compact` folded away. Rereading a file, its rotation
archive, or a copy of it never re-appends an old line as a new record.

After a parser version change, the next import or daemon refresh reparses
already-consumed lines, even if the file's size and inode are unchanged. Matching records get updated parsed fields and
expiry based on their stored time. Their timestamps stay unchanged, and
records folded away by `cci compact` stay gone. The import output reports
the number reparsed.

Import dates stamps relative to the file's modification time. A stamp
more than five minutes after that time moves to the previous day. A one-day
forward correction must stay within the same limit. Out-of-order stamps
stay on their day.

The daemon also imports new `<inbox>.md.archive/*.md` files with the inbox's
drive and lane; direct archive imports default to the inbox name.

Import extracts all matching PR references (`#30440` or `/pull/30440`), Buildkite
build URLs, bare stack names such as `api/plat-usw2-prod`, and explicit
`stack:<project>/<env>` and `target:<name>` tokens. Repeated references appear
once per record. PR numbers must have four to six digits. Bare stack names
require region-shaped environments; ordinary paths such as `infra/lib` and
short environments such as `api/staging` are skipped. An explicit
`stack:api/staging` token supplies a stack ref without that region restriction.
Use lowercase letters, digits, and hyphens in explicit names; projects and
targets start with a letter, and environments start with a letter or digit.
Labels such as `tunnel/T`, `k8s/T`, and box names do not supply a stack ref.
Name the full stack, for example `stack:tunnel/tnt-usw2-1frg9c7`.

In keyed runner lines (`HH:MM KIND <key> <lane>: ...`), a `msg_<id>` key
keeps the worker as the lane. Other keys put the event under `runner` with
the subject lane as `topic`. When the subject is `runner:`, the first
`<lane>=ctx_` token supplies the topic. These runner event kinds do not
close native open items.

At cutover, change lane instructions to post records directly and stop appending
to the markdown files.

---

### Found a relay mesh

The relay admits its first owner only with proof that a release operator
signed in. On an owner Mac that has run `cci node endorse`:

```bash
ci cci-relay prove --mesh default --pub "$(cci node --json | jq -r .public_key)" \
  | cci relay found --url https://<relay URL> --proof -
```

`cci relay found` sends the proof and this node's endorsement, then joins the
mesh as its owner and mints the first group key. Admit another owner Mac
that synckit already pins, or a scoped service key for CI, with Touch ID:

```bash
cci relay enroll <node> --tier owner --endorsement <its endorsement.json>
cci relay enroll --tier service --pub <base64 key> --allow 'page:*|oncall.say' --label platy
```

The new member then runs `cci relay join --url https://<relay URL> --tier <tier> --owner <the enrolling owner's public key>`, so it trusts that owner's group-key wraps. Every other owner pins the new member from the relay's `peer.joined`, which carries the enrolling owner's signed grant; against a relay older than relay-api v3.5, pin a new service by hand with `cci relay join --service <its public key>`.

A short-lived machine, such as a cloud worker, joins as an instance its owner delegates, and holds no key but its own. The owner signs it a delegation of at most 24 hours, wraps it every group key, and registers both with the relay; the worker joins with the printed delegation on stdin:

```bash
cci relay delegate --pub <the worker's public key> --drive <drive> \
  | ssh worker cci relay join --url https://<relay URL> --owner <this owner's public key> --delegation -
```

Workers get the group keys through the owner's ring: each epoch key sealed under a ring key that the owner wraps once for each worker it delegates, so a worker reads every epoch in two relay reads and a rotation writes one new ring without the workers it revoked.

An owner issues delegations only under a live issuer grant: `cci relay grant` asks for Touch ID once at the Mac and covers the next 24 hours, and with no live grant the relay refuses `cci relay delegate`.

Run `cci relay delegate` for the same key again before the delegation expires to renew it. The relay takes the renewal at once and still accepts the delegation it replaced, the worker adopts the renewal from its next pull, and a worker its owner stops renewing drops off the relay when the delegation expires. `cci relay revoke <instance>` ends one sooner.

### Hear Trunk merge-queue changes as records

A webhook receiver can write records with no local store. Enroll its service
key for one drive and its two kinds:

```bash
cci relay enroll --tier service --pub <base64 key> --allow 'trunk|queue,ejected' --label trunk
```

The receiver wraps `trunk.Handler` from `github.com/yasyf/cc-inbox/trunk`
around a `service.Writer` that holds the key `e2e.ParseKey` reads from its
PEM and the owner public keys it trusts. Each Svix-signed `pull_request.*` delivery from Trunk becomes one
record on the `trunk` drive, carrying the pull request, Trunk's state
as its outcome, the reason, the failing checks, and Trunk's details URL. A
`failed`, `pending_failure` or `cancelled` state is an `ejected` record, and
every other state is a `queue` record. A channel subscriber hears each
`ejected` record about a pull request its session claims, with
`cci claim --pr <n> --rel <rel>`, and no `--follow`. A
redelivery of the same message stays one record. A bad signature answers
401, and a relay failure answers 502 so Svix retries.

```bash
cci tail --drive trunk --kind queue,ejected --json
```

### Hear GitHub pull-request events as records

Enroll a GitHub webhook receiver's service key for the `github` drive and kind:

```bash
cci relay enroll --tier service --pub <base64 key> --allow 'github|github' --label github
```

The receiver wraps `github.Handler` from `github.com/yasyf/cc-inbox/github`
around a `service.Writer`, as the Trunk receiver does. A delivery that verifies
under `X-Hub-Signature-256` becomes one `github` record on the `github` drive:
a pull request's open, push, close, merge, draft, base and label changes, a
submitted or dismissed review, a created or finished check run, a commit status,
and a push to the repository's default branch. Each carries the
pull request when the event names one, the head commit, and the action, review
state or conclusion as its outcome; a check still running, such as a rerun at
the same commit, carries its status, `queued`, `in_progress` or `pending`. A pull request record names its author as
`author` and its labels, comma-separated, as `labels`, and a check run or
status record names its repository as `repo`. A pull request push and a default-branch
push carry the commit they replaced as `before`, and a check run or status
carries GitHub's id as `id`, which orders two that finished in the same second.
An opened, reopened or edited pull request record carries the pull request's
description as its JSON body `{"body": ...}`, clipped to its first 30,000 bytes.
A channel subscriber hears each record naming a pull request its session
claims, with no `--follow`, except a check still running, a check run
GitHub created already `completed` (its conclusion follows as a record of
its own), a `skipped` check, and an edited, labeled or unlabeled pull request. It also hears each finished commit status
on a commit that a pull request record for a claimed pull request carries.
A redelivery of the same `X-GitHub-Delivery` stays one record, as does a commit
status posted again with the same commit, context, state and target URL, and a
check run GitHub creates already `completed` makes none until its `completed`
delivery carries the conclusion. A bad signature
answers 401, and a relay failure answers 502 for GitHub to mark the delivery
failed.

```bash
cci tail --drive github --kind github --json
```

### Let a machine outside your mesh read a drive

A colleague's laptop sits outside your synckit mesh and should follow your
drives. On their machine:

```bash
cci pair --url https://<relay URL>
```

```text
pairing code  7K2M-Q9XD
fingerprint   3f9a 0c1d 2b4e 5f60 ...
On an owner machine run: cci pair accept 7K2M-Q9XD --mesh default
```

On one of your machines, check that the fingerprint matches, then approve:

```bash
cci pair accept 7K2M-Q9XD
```

The Touch ID sheet repeats the code and the fingerprint. When no one is at
that machine, `synckitd` routes the prompt to an attended owner host. Their
`cci pair` then prints your node's fingerprint for them to compare with
`cci node`. From then on their daemon pulls and decrypts your records. It is a reader:
the relay rejects any record it posts, unpairs it on every node, and the
owners rotate the group key. `cci unpair <node>` does the same on demand,
and `cci peers --mesh` shows who can still read.

## Commands

Use `cci --help` for the command list and `cci post --help` for posting options.
Commands that select a drive accept `--drive` or use the current session binding.
`--drive` applies to that one call, never binds an unbound thread, and never
moves an existing binding; `cci drive use`, `cci subscribe`, `cci session register`,
and `cci announce --lane` bind or move it.

| Command | Behavior |
| --- | --- |
| `cci post` | Append one typed record. Requires lane, kind, and text, given as `--text` or the one argument, which a bare `-` reads from stdin; prints its sequence number. `{at}` in that text becomes the record's own Pacific time in the form readers print, such as `10:52 AM`. A clock typed in a leading `R<n> (<clock>)` stamp, such as `R84 (10:59 AM)`, is replaced with that time. A leading `H:MM AM/PM` label that labels the post, a time followed by a colon or beside the lane's own name, is replaced the same way, with a one-line hint on stderr. Any other time in the text is stored as typed, and no time refuses a post. A deadline goes in an attribute, such as `--attr due=3:00 PM`. Text taken from a `--path` file is stored as written. `--quoted` appends another writer's words, such as a relayed Slack page, after one space, and cci replaces no `{at}` and checks no withdrawal in them. |
| `cci tail` | Read after a saved cursor, bounded by bytes. The default cursor is the session, `CLAUDE_CODE_SESSION_ID` or else `CODEX_THREAD_ID`; `drive use` sets it to the selected drive's latest record. `--since` reads an explicit window without changing the cursor. |
| `cci watch` | Stream matching records. Polls once a second until interrupted; `--for` exits after a duration. |
| `cci subscribe` | Deliver every record addressed to `--reader`, plus other lanes' broadcasts of each `--kind` (excluding unaddressed `applied` releases), plus each `--follow <drive>=<kinds>` drive's broadcasts of those kinds, plus records of each `--topic-kinds` kind on any topic a record addressed to `--reader` has carried, whoever they are addressed to, plus records routed by the session's pull-request, build, and stack claims, minus each `--mute-kinds` kind not addressed to `--reader` and urgent repeats, to this Claude Code window's `cci` channel, advancing `--cursor`. Refuses windows launched without `--channels plugin:cc-inbox@cc-inbox` (checking `respawnFlags` for `claude --bg` windows) and points to a Monitor over `cci watch`. A root follows the on-call feed with `--follow oncall=incident`. The cursor defaults to `channel-<session>`; a new cursor starts at the head. |
| `cci unsubscribe` | Stop this window's channel delivery. |
| `cci session register <alias>` | Keep a session alive under `<alias>` in the tmux session named `<alias>`, where `cci session run` starts `--command` from `--cwd` and starts it again with `--resume` and `--resume-prompt` each time Claude Code exits. `--session` defaults to this one and `--new` starts a fresh one (with no drive/reader flags, `--new` subscribes to peer mail only). The alias owns the session's channel subscription, set by the flags `cci subscribe` takes, so each window the session runs in hears it; `--notify` names the lanes told when its channel disconnects, `communicator` and the drive's `root` (excluding the reader's own lane) by default. Registering again replaces what the alias holds and keeps its cursor; `cci subscribe` and `cci unsubscribe` refuse a registered session. Once a node has a member name in a writable relay mesh, `cci` automatically registers and keeps `cci-router` running (`--model sonnet`, `/cc-inbox:router`) subscribed to `peer:<node>/router` so incoming `peer:<user>` messages are answered, forwarded, or handed to a new session. |
| `cci session list` | Each alias, the session it keeps, the window it runs in, its tmux session, its cursor and the lanes it notifies. |
| `cci session attach <alias>` | Attach this terminal, such as an Orca terminal, to the alias's tmux session, launching it when it is down; the tmux session keeps the terminal's `ORCA_TERMINAL_HANDLE` for the next start. |
| `cci session type <alias> <line>` | Type `<line>` at the session's prompt and press Enter, as cci does with `/mcp reconnect plugin:cc-inbox:channel` when the session's channel disconnects while Claude Code runs on. |
| `cci session run <alias>` | The tmux session's own command: start the registered command, wait for Claude Code to exit, and start it again resuming the session, until `cci session rm`. |
| `cci session rm <alias>` | Stop keeping the alias's session: drop the subscription it owned, and once Claude Code exits nothing starts it again and its tmux session ends. |
| `cci digest` | Summarize the last 24 hours by default with counts, open items, and the latest record per lane. |
| `cci grep` | Search the compact record lines it prints with a case-insensitive regular expression, newest first, including expired records. Several words before, between or after the flags are one pattern joined by single spaces, so `cci grep --drive d Send them ahead` searches for `Send them ahead`. `-F` matches the pattern literally. |
| `cci show SEQ...` | Print records whole, in the order named: each line without a width cut, then the full text or `--path` body file the record names. A node joined to a relay reads a record it lacks from the relay's log. |
| `cci state` | Show the latest `head`, `contract`, and `state` per lane and topic, skipping withdrawn records, within a byte budget. Text output names the drive when no records match. |
| `cci import` | Import markdown files incrementally. Unrecognized lines become `note` records. |
| `cci compact` | Fold records older than 48 hours by default into daily digests, then delete the folded rows. Still-open items remain, and so does any record a peer node has not acked. |
| `cci cursor set <name> <seq>` | Move a named cursor to `seq`, backwards included, so a restarted reader replays from the point it committed. |
| `cci cursor show <name>` | Print the seq a named cursor stands at without moving it; refuses when the cursor was never set. |
| `cci drive use` | Bind the current Claude Code session, or the Codex session named by `CODEX_THREAD_ID` when `CLAUDE_CODE_SESSION_ID` is unset, and reset its cursor to the drive's latest record in one transaction. `--root` enables owner-prompt capture. `--clear` removes the session's drive binding so later commands derive their drive again. |
| `cci drive ls` | List drives by their most recent activity. |
| `cci announce` | Register this session in the machine-wide peer registry with its role, worktree, branch, `origin` slug, description and tags. The `SessionStart` hook and `drive use` call it with an inferred role. `--lane <lane>` binds the thread to that lane over any lane a post without `--drive` gave it, so its hooks deliver and block for that lane alone. |
| `cci me` | Print this session's registry line, ending with the `uds:` address `SendMessage` accepts. |
| `cci node` | Print this machine's node id, key fingerprint, and Secure Enclave endorsement; `--json` adds the public key. `cci node endorse` signs the node key with the authkit Secure Enclave key, one Touch ID tap. |
| `cci who` | List live peer sessions, joined with the Claude Code session registry under `~/.claude/sessions`. Subagents and teammates list as their own peers, and sessions replicated from other nodes via presence records list too with `user=<name>`, addressed as `peer:<user>/<session prefix or name>` or `peer:<node>/<session>`. Narrow with `--session <id or prefix>`, `--agent <id or name>`, `--origin <node prefix>`, where `-` selects this machine, `--name`, `--role`, `--drive`, `--lane`, `--tag`, `--repo`, `--worktree`, `--branch`, or `-q`, or by claim with `--pr`, `--build`, `--ref <kind>:<key>` and `--rel`; a match by claim lists the claims that selected it. Unnarrowed, or narrowed by `--drive` alone, it folds subagents and workflow agents that hold no lane, and sessions idle over an hour, into one closing `+N more` count line. `--all` includes ended sessions and lists every row; `--json` emits one object per peer. |
| `cci pair` | Join an owner's mesh as a read-only node. Prints a one-time code and this node's fingerprint, then waits up to `--wait` (default 10 minutes) for an owner to accept. `--url` names the relay, `--mesh` the mesh (default `default`). On acceptance it pins the owners from the accepting owner's signed roster and prints that owner's fingerprint to compare with `cci node` there. |
| `cci pair accept CODE` | Owner side. Shows the joining node's fingerprint, then asks for Touch ID through `synckitd consent request`, which prompts here or on another attended owner host. The sheet shows the code and the full fingerprint. `--tier service --allow '<drives>\|<kinds>' --label <name>` admits a scoped writer instead of a reader. |
| `cci unpair NODE` | Owner side. Revokes a node, named by id or fingerprint prefix, through the relay, drops its pin here, and rotates the mesh's group key so it cannot read records written afterward. |
| `cci relay found` | Found a relay mesh as its first owner. `--proof` names the output of `ci cci-relay prove`, or `-` for stdin; the node must carry its Secure Enclave endorsement. Then joins as owner. |
| `cci relay enroll [NODE]` | Owner side. Admits an owner NODE pinned here, or with `--tier service --pub <key> --allow '<drives>\|<kinds>' --label <name>` a scoped writer, after Touch ID through `synckitd consent request`, and shares the current group key with it. `--endorsement` carries an owner's endorsement so it can approve pairings. |
| `cci relay join` | Join a relay mesh: pin the relay key, open this node's queue, and fetch the group key. `--proof <file\|->` sends a caller-supplied proof to `POST /v1/join/proof`, pins the returned owners and service members from `/v1/members`, and waits up to `--wait` (default 2 minutes) for an online owner to wrap the group key on `/v1/keys`. |
| `cci peers` | List the nodes this one trusts per mesh with tier, user label, and how each was admitted: `self`, `mesh`, `pair`, or `relay`. `--mesh` adds each joined relay's member directory, flagging nodes the relay lists that are not pinned here and tier mismatches. `--json` emits one object per node. |
| `cci claim` | Tie this session to artifacts as `<rel> <kind>:<key>`: `--pr`, `--build`, `--branch`, `--worktree`, `--issue`, `--thread`, `--stack`, `--target`, `--subsystem`, or `--ref <kind>:<key>`, with `--rel` (default `owns`); `--for <lane>@<drive>` ties the lane's live session instead; `--wake` verifies the session has a working channel subscription (launched with `--channels plugin:cc-inbox@cc-inbox`). Claimed pull requests, builds, and stacks route matching `trunk`, `github`, and `release` records to the session's channel. Posted records derive claims on their own `--pr`, `--build`, `--stack` and `--target` refs for the posting lane's sessions. |
| `cci unclaim` | Drop this session's explicit claims; derived ones stay with their records. |
| `cci serve` | Start or reuse the daemon, print its HTTP URL, and return. |
| `cci supervise` | Linux only. Run the daemon's supervisor in the foreground and start the daemon under it, for a host with no launchd. |
| `cci upgrade` | Upgrade the plugin, the Homebrew cask, and each standalone `cci` on `PATH`, printing every command it runs, then run `serve` from the newest install. |
| `cci hook` | Run a plugin hook entry point. |

| Post option | Stored value or behavior |
| --- | --- |
| `--pr <PR>`, `--build <URL-or-id>` | Repeat to populate `refs.prs` and `refs.builds`. A PR is a number, `owner/repo#N`, or a GitHub pull request URL; a URL is stored as `owner/repo#N`. |
| `--stack <project>/<env>`, `--target <name>` | Repeat to populate `refs.stacks` and `refs.targets`. Each stack requires two nonempty parts separated by one slash. |
| `--lane-ref <lane>` | Repeat to populate `refs.lanes`, the lanes the record is about. `--lane` identifies the writer. |
| `--path <file>`, `--ccn <id>`, `--url <URL>`, `--board <URL>` | Set `refs.path`, `refs.ccn`, `refs.url`, and `refs.board`. `refs.path` is stored as an absolute path. `--path -` reads the body from stdin; `-`, `/dev/stdin`, a process substitution, and any other path that is not a regular file are copied to a file under `blobs/`, and `refs.path` names that copy. An empty body is refused. Without a text argument or `--text`, the file's first line, clipped to 400 characters, becomes the text. `cci post` stores that line as written, with no clock or `{at}` replaced, so the record's text equals the file's first line. |
| `--env <environment>` | Repeat to populate `fields.envs`. |
| `--mode <mode>` | Set `fields.mode`: `platy`, `cli`, `manual`, or `walker`. |
| `--outcome <outcome>` | Set `fields.outcome`: `passed`, `failed`, `pending`, or `cancelled`. |
| `--commit <sha>` | Set `fields.commit` to the full commit SHA. |
| `--head <pr>=[<was>..]<sha>[ <note>]` | On a `head` record, repeat to set one `fields.attrs` entry per pull request, `head:<pr>` = `[<was>..]<sha>[ <note>]`, naming its commit, the head it replaced, and a note. Every PR joins `refs.prs`, so `cci tail --pr` finds the record, and the text opens with `HEAD <n> PRs: #<pr> <short sha>, ...` (`HEAD #<pr> <short sha>` for one), followed by the given text after a colon. Refused with `--commit` or on any other kind. |
| `--census '<JSON>'` | Set `fields.census`, for example `{"n":232,"denominator":293,"head":"<sha>","drift":0,"stacks_clean":["api/plat-usw2-prod"]}`. |
| `--count <name>=<integer>` | Set entries in `fields.counts`, for example `--count deletes=0`. |
| `--id <key>` | Set the record's idempotency key. A post whose key the drive already holds returns the stored record as a duplicate. |
| `--attr <name>=<value>` | Repeat to populate `fields.attrs`, a map of strings. |
| `--body-file <file>` | Set `body` to the file's JSON, at most 64 KiB; `-` reads stdin. |
| `--to peer:<user>`, `--to peer:<user>/<session prefix or name>`, `--to peer:<session prefix or name>[/<agent id or name>]`, `--to peer:<agent id or label>`, `--to peer:<node>/<session>[/<agent>]`, `--to <lane>@<drive>` | Address a teammate directly by member name (`peer:<user>`, beating any session of the same name, stored canonically as `peer:<node>/router` for the user's node with the newest live presence, and routed to that node's `cci-router` session over a writable mesh), a teammate's session on another node (`peer:<user>/<session prefix or name>`, stored canonically as `peer:<node>/<session>` and routed to a writable mesh the recipient can read), one session's root thread or one of its subagents, one of the posting session's own subagents or Workflow agents (by label, live ones first), on this machine or another node, resolved at post time, or a lane in another drive; `root@<drive>` and `main@<drive>` both reach that drive's root. A bare lane that registered on the posting drive stays on it, whether or not a live session reads it right now; one that never registered there, but that a live thread reads in exactly one other drive, becomes `<lane>@<that drive>`, with a note on stderr, and one read in several other drives fails the post. When no live session reads a `<lane>@<drive>` target on that drive, the post still stores the record and warns on stderr with the lane, its drive, and when it was last seen (or `never seen`); a lane whose newest post on that drive came from another node is not reported. Such a record reaches its recipient's reads from any drive, and `--resolves` may name it across drives. Replies (`--re`) and `close` against a record from another node, or against a record forwarded by `cci-router`, default `--to` to `peer:<origin>/<session>` so the reply threads back to the original sender. |
| `--topic <key>`, `--re <seq>` | Group related events or link a reply to an earlier record. |
| `--re`, `--resolves`, `--pr` with `t:<topic>`, `ccn:<id or text prefix>`, `card:<id>`, `pr#N`, `last:<kind>[:<lane>]` | Name the record by alias instead of seq. The alias resolves at post time to its one open record, else its one record, and is refused with the candidates named when it matches none or several; `--resolves` takes only an open record and `--pr` copies the named record's pull requests. Readers print `^<seq>(<alias>)`, and `cci find <alias>` prints the record an alias names. |
| `--resolves <seq>` | Must name an existing record in the same drive, or one addressed across drives with `peer:` or `<lane>@<drive>`. Only a later record closes the open item, regardless of the new record's kind. Repeat the flag, or give a comma list, to close several: the one record resolves every seq, and its line reads `resolves #<a>,#<b>`. A repeated `--re` writes one record per seq with the same text, and an `--id` becomes `<id>#<seq>` on each; a post cannot repeat both. |
| `--to <lane>` | Address one or more lanes. Use `--to owner` when the owner needs to act. A lane that has not started yet is addressed like any other, and reads the record once it binds. Whenever no live session reads an addressed lane on its drive (whether never seen or gone), the post still stores the record and warns on stderr with the lane, its drive, and when it was last seen (or `never seen`); a lane whose newest post on that drive came from another node is not reported. A bare lane that no thread is bound as and no record was posted as on the drive, and that looks like a slip for a live lane (one or two edits from it, or an older number of it, such as `desk-3` while `desk-4` runs), is refused naming that lane; `--force` addresses it as typed. A lane that stood down, or a stem whose every lane stood down, is refused before anything is written, naming its live successor or `root`; an owner record, or any post from `owner-relay`, so refused also posts a blocker to `owner-relay` carrying its text. |
| `--owned-by <lane>` | With `--kind decide` and one `--to` lane, record the lane that owns it, such as the lane that maintains a script posting as `stall-watch`: later asks, decides and defects addressed to the owned lane also reach the owner and its successors. The newest such decide wins. |
| `--successor <lane>` | With `--kind stand-down` and one `--to` lane, record the lane taking over: a later post addressed to the stood-down lane is refused naming the successor, mail it held reaches the successor, and `cci who` prints the lane with `stood-down successor=<lane>`. `cci who --successor-of <lane> [--json]` prints the lane standing in for it now. |

| Read option | Commands | Behavior |
| --- | --- | --- |
| `-F`, `--fixed-strings` | `grep` | Match the pattern literally. The default reads it as a regular expression, so `a\|b` matches either alternative. |
| `-i`, `--ignore-case` | `grep` | Match case-insensitively, the default; `--ignore-case=false` matches case exactly. |
| `--kind <kind>` | `tail`, `watch`, `grep` | Select kinds; repeat the flag or separate kinds with commas. |
| `--lane <lane>` | `tail`, `watch`, `grep`, `state` | Select posting lanes; repeat for multiple lanes. A name with no number, such as `sv`, reads every lane that has held it, as `--to sv` reaches it; `sv-2` reads that lane alone. |
| `--topic <topic>` | `tail`, `watch`, `grep`, `state` | Select topics; repeat for multiple topics. |
| `--stack <project>/<env>` | `tail`, `watch`, `grep`, `state` | Match a member of `refs.stacks`. |
| `--target <name>` | `tail`, `watch`, `grep`, `state` | Match a member of `refs.targets`. |
| `--pr <PR>` | `tail`, `watch`, `grep`, `state` | Match a member of `refs.prs`, written as a number, `owner/repo#N`, or a URL. A bare number matches only bare numbers. |
| `--origin <node>` | `tail`, `watch`, `grep`, `state` | Keep only records written on that node; `cci node` prints this machine's id. |
| `--to <lane>` | `tail`, `watch`, `grep`, `state` | Keep only records whose `to` list contains the lane, or contains `all` and another lane wrote them. |
| `--reader <lane>` | `tail`, `watch`, `grep`, `state` | Deliver records addressed to the reader regardless of kind, lane, or topic filters, plus other lanes' broadcasts that match those filters. Exclude the reader's own broadcasts, including the root's own prompts for `root` and `main`. |
| `--since <point>` | `tail` | Read from a sequence number, a duration such as `2h` or `5d`, a local clock time such as `9:00 AM`, a date, or an RFC 3339 time without reading or advancing the cursor. A sequence number selects records after that number. |
| `--oldest` | `tail` | When the budget cuts a text `--since` window, keep its oldest records and end with a resume trailer, as `--json` reads always do so a pager can follow the trailer. By default the window keeps its newest records and ends with `... CUT <n> older records before #<seq>; --oldest reads them first`. |
| `--open` | `tail` | Print every open ask, blocker and question-ending decide whose first addressee is `--to`, or the lane this thread is bound as, and that another lane wrote, newest first at any age, under one `open asks addressed to <lane> (<n>, newest first):` line. These are the asks the `PostToolUse` hook lists. Reads no cursor; takes only `--to`, `--kind`, `--drive`, `--budget` and `--width`. |
| `-n`, `--limit <count>` | `tail`, `grep` | Print only the newest `count` matching records, oldest first for `tail` and newest first for `grep`, as `tail -n` does. `tail` advances its cursor to the newest record printed. |
| `--budget <bytes>` | `tail`, `grep`, `state`, text `digest` | Bound output to whole lines; defaults to 6,144 bytes, or 4,000 for `digest`, and honors any larger value. When stdout is a pipe or a file, a text `tail` or `grep` that the budget or `-n` cuts also prints its `... more` or `... CUT` trailer on stderr, so `cci tail \| grep ASK` still shows the cut. |
| `--width <characters>` | `tail`, `watch`, text `digest` | Clip each rendered record line to this width. Records print whole by default. JSON ignores it. |

Broadcasts have an empty `to` list or one that names `all`. With `--reader`, kind,
lane, and topic filters apply only to broadcasts; records addressed only to other lanes are excluded.
Stack, target, and PR filters apply to addressed records too. Each takes one
value per read; when combined, all must match.

Text `tail`, `grep` and `show` print one compact line per record:
`<seq> <kind> <lane>[><to>] [^<re>] [x<closed>] [<repo>#<pr>] [t:<topic>] [stack:… target:… build:… ccn:…] [<url>] [+] <text>`,
under an `@<clock>` line each time the minute changes. `+` marks a body that
`cci show` prints, and `t:<topic>` is left off only when the text already
holds it. `watch`, `state` and text `digest` keep the long line,
`#<seq> <time> <KIND> <lane> -> <to> re #<n> [<topic>] <text> <refs>`.

Tail and watch text lines append reply marks after clipping, so the marks stay
visible. Grep and the MCP `find` tool match each record's compact line as they
print it, before reply marks, so a token copied from a result, such as
`t:<topic>`, `^<re>` or `x<closed>`, finds every record that carries it. It
searches all matching
records newest first, including expired records, and prints whole lines with
reply marks within the byte budget. Patterns are case-insensitive regular
expressions by default, so `HOLD|DEFECT` matches either word; `-F` matches the
pattern literally.
When nothing matches, text output prints `no records on <drive> match; store
head #<seq>`, so an empty result reads differently from a stale store.

A reply names the record's sequence number with `--re`.
The marks are `[ANSWERED #12]`, `[WITHDRAWN #14]`,
`[LIFTED #n]`, `[DONE #n]`, `[GO #n]`, `[FIX-LIVE #n]`, or `[RE #n]` for other
reply kinds. A resolver adds `[RESOLVED #n]` to its target's line and
`resolves #n` to its own line. The first number identifies the resolver; the
second identifies the target. JSON records have no text marks. Text `cci tail`
cuts a resolved record to 160 characters and counts the cut lines in a
trailer; `--all` prints them whole.

Read `cci state` before asking a lane for its head, contract, or status. Publish
`head` on every push, `contract` for interfaces other lanes consume, and `state`
for lane status. The command selects the latest non-withdrawn record for each
kind, lane, and topic among `head`, `contract`, and `state`. Withdrawing one
with `--re` reveals its previous non-withdrawn record, if any. When no records
match, text output says `no head, contract, or state records on <drive>`.
An empty JSON read emits no records.

The digest groups open items from its window: asks and decision requests
(`decide`) in `open asks` (JSON `open_asks`), `blocker` and `blocked` records in
`open blockers` (`open_blockers`), and defects in `open defects` (`open_defects`).
Holds and incidents have their own sections. The digest counts older open
items on one line and selects each lane's latest record by time. Text
sections and the latest-per-lane list use sequence number order, newest
first. Use a longer window or a targeted read for older records.

Digest open-item tracking includes imported openers with a stack or target ref.
Imported `hold`, `defect`, `blocker`, and `blocked` records with either ref appear
in the digest's open sections and the dashboard's blocked view. Compaction
preserves tracked openers while open. Imported openers without either ref
remain untracked, with status `imported`. Text digest lists untracked imported
holds from its window on one `untracked holds` line after `open holds`, newest
first, so writers can add a `stack:<project>/<env>` or `target:<name>` ref.
JSON digest carries them as `untracked_holds`. A post with `--resolves <seq>`,
or a `lift` with `--re <seq>`, closes an untracked hold and drops it from that
line.

A record in the same drive closes a tracked open item by shared deployment
ref when it is later in recorded time, with sequence number breaking a tie.
It must be one of the opener's normal closers. A `hold` accepts `lift`;
`defect` accepts `fix-live` or `done`; `blocker` accepts `withdraw`, `answer`,
or `done`; `blocked` accepts `unblock`. Imported openers also accept
`fix-live`, `lift`, or `done`. A native hold still needs `lift`.

When both records name stacks, at least one stack must match. When either
names no stack, a shared target is enough. No matching topic or `--re` is
needed. A fix on `api/tnt-usw2-bbbb` does not close a defect on
`api/tnt-usw2-aaaa`, even when both name target `api`. Imports from older
archives cannot close newer regressions because closure compares recorded
time.

## Kinds and pairing

A dotted kind such as `oncall.fix.status` is a namespaced service kind outside
the fixed vocabulary. It opens and closes nothing and expires after 14 days
unless `--ttl` says otherwise.

Pair records within a drive using a shared `--topic` or a closing record's
`--re` pointing to the opener's sequence number. Those links require a later
sequence number and use the table's kind pairs.

A shared deployment ref also closes a tracked opener with one of its normal
closers. Imported openers also accept `fix-live`, `lift`, or `done`. Ref
closure requires a later recorded time; sequence number breaks a tie.
When both records name stacks, at least one stack must match. When either
names no stack, a shared target is enough. TTL means time to live; `--ttl`
overrides the default.

Use `--resolves <seq>` on a later record of any kind to close a specific `ask`,
`decide`, `blocker`, `blocked`, `defect`, `disconnect`, `hold`, or `incident`. The target must
already exist in the same drive; missing or cross-drive targets are rejected.
An `opened`, `landed`, `go`, or `fix-live` record can carry this link without a
matching topic or `--re`. Only a resolver with a later sequence closes the opener.
`matrix` is a status snapshot with a default expiry, not an open item.

| Kind | Default TTL | Pairing or requirement |
| --- | --- | --- |
| `ask`, `decide` | None | Open until `answer`, `go`, or `withdraw`. |
| `decision` | None | A call a lane made that others build on. Durable, with no default expiry; not an open item. |
| `blocker` | None | Open until `withdraw`, `answer`, or `done` with `--re` or the same `--topic`. |
| `blocked` | None | A stack or target cannot deploy. Open until `unblock` with `--re` or the same `--topic`, or an explicit resolver. |
| `unblock` | None | Closes a matching `blocked`; requires `--re`, `--topic`, or `--resolves`. |
| `answer`, `withdraw` | None | Close `ask`, `decide`, or `blocker`, and `withdraw` also `disconnect`; require `--re`, `--topic`, or `--resolves`. A withdrawal can also retract another kind of record named by `--re` or `--resolves`, which must name a record of the withdrawal's own drive. |
| `go` | None | Closes a matching `ask` or `decide`. |
| `hold` | None | Open until `lift`. It holds exactly the PRs its `--pr` names, and its text is prose; a hold whose text or topic names `#<number>` with no `--pr` at all is refused, so guards that read pull request refs see the hold, and a hold with `--pr` whose text names other pull requests posts with a line listing them as not held. |
| `lift` | None | Closes `hold`; its `--re` or `--resolves` must name an open hold, and a lift that names none is refused with the open holds on its `--pr` and on the pull requests of the records it named. |
| `incident`, `defect` | None | Open until `fix-live`, `done`, or an explicit resolver. |
| `fix-live` | None | Closes a matching `incident` or `defect`. |
| `done` | None | Closes a matching `incident`, `defect`, or `blocker`. |
| `opened`, `landed` | None | Require `--pr`. |
| `red` | None | Classifies a pull request's red CI at its head, such as `class=flake owner=<lane>`. Requires `--pr`. |
| `queue` | None | A merge-queue state change for a pull request, with the state in `--outcome`. Requires `--pr`. |
| `ejected` | None | Trunk took a pull request out of its merge queue (`failed`, `pending_failure` or `cancelled`), with the state in `--outcome`. Requires `--pr`. A channel subscriber hears one on the `trunk` drive for each pull request its session claims. |
| `github` | 14 days | A GitHub pull request, review or check change, or a push to the default branch, with the action or conclusion in `--outcome` and the commit in `--commit`. A commit status or a push names no pull request. A channel subscriber hears each one naming a pull request its session claims, and each status on a commit a claimed pull request's record carries, except a running or pending check and an edited, labeled or unlabeled pull request. |
| `spawn` | None | A lane's start: `--lane-ref <lane> --attr brief=<absolute path> --attr model=<model>`, with `--attr effort=` and `--attr task=` when known. Kept, never expiring; `cci who` lists the lane as spawned until a thread binds it. |
| `review` | None | A rules-review verdict; use `--outcome` for the result. |
| `disconnect` | None | A subscribed session's channel stopped or stopped hearing tags (across two API requests or after three minutes idle at a turn end); its channel server posts it to `communicator` and the drive's `root` (skipping the reader's own lane, or using `--notify` lanes). Open until `withdraw` or a resolver, such as the `recovered` record the session's next channel server posts with `--resolves`. |
| `release` | None | A production release's state, with `held`, `converged`, `applied`, `failed` or `cancelled` in `--outcome`, its release and launcher build URLs in `--build`, and its deploy stacks in `--stack`. A channel subscriber hears each one on the `release` drive naming a build (`cci claim --build`) or stack (`cci claim --ref stack:<project>/<env>`) its session claims. `applied` records reach a subscription only through a claim or explicit addressing, never as a `--kind release` or `--follow release=release` broadcast; `cci tail`, `find` and `grep` still show them. |
| `owner`, `mechanism`, `evidence`, `correction`, `applied`, `handoff`, `head`, `contract` | None | Unpaired. |
| `retro`, `posted`, `design`, `serving`, `ready`, `duplicate` | None | Unpaired. |
| `stand-down`, `not-ours`, `stopped`, `refuse`, `fail`, `recovered` | None | Unpaired. |
| `delete-list`, `skew`, `not-live`, `urgent` | None | Unpaired. |
| `digest` | None | Written only by compaction. |
| `claim`, `note`, `state`, `matrix`, `report`, `peer` | 24 hours | No automatic pairing. `peer` is the broadcast `cci announce` makes in its drive. |

`refused` is an alias for `refuse`; `failed` is an alias for `fail`.
Imported uppercase lead tokens map to their corresponding kinds. The 16 kinds
from `retro` through `urgent` above have no default expiry. They do not open
or close items through kind pairing.

`decide` requests a decision and stays open until closed. `decision` records a
call already made, and imported `DECISION` lines use this kind.

Posts require a known kind. A duplicate with the same drive, lane, kind, and
whitespace-normalized text within ten minutes returns the existing sequence
number. Refs and pairing fields do not distinguish duplicates. The text compared
is the stamped text, so a repost carrying `{at}` or a leading stamp is a
duplicate only within the same clock minute; `--id` identifies a record across
minutes.

## Record JSON

`post`, `tail`, `watch`, `grep`, and `state` can emit records with `--json`.
The following record was captured from a post and indented for readability:

```json
{
  "seq": 2,
  "drive": "demo",
  "lane": "root",
  "kind": "go",
  "at": "2026-10-05T08:04:02.913706Z",
  "text": "Proceed after review.",
  "topic": "rollout",
  "to": ["api"],
  "re": 1,
  "resolves": 1,
  "refs": {
    "path": "rollout.txt",
    "ccn": "ruling-42",
    "url": "https://example.com/review/42",
    "board": "https://example.com/board/release",
    "prs": [42, 43],
    "builds": ["https://example.com/build/42", "https://example.com/build/43"],
    "stacks": ["api/plat-usw2-prod"],
    "targets": ["api"],
    "lanes": ["wave-fix", "walker"]
  },
  "fields": {
    "envs": ["plat-usw2-prod", "plat-usw2-staging"],
    "mode": "platy",
    "outcome": "passed",
    "commit": "0123456789abcdef0123456789abcdef01234567",
    "census": {
      "n": 232,
      "denominator": 293,
      "head": "0123456789abcdef0123456789abcdef01234567",
      "drift": 0,
      "stacks_clean": ["api/plat-usw2-prod"]
    },
    "counts": {"checks": 3}
  },
  "expires_at": "2026-10-05T14:04:02.913706Z",
  "source": "post"
}
```

`seq` is monotonic across the machine's store, while `at` and `expires_at` use
RFC 3339 timestamps. A record replicated from another node adds `origin`, that
node's id, and `origin_seq`, its seq there; `(origin, origin_seq)` names a record
on every node, and text lines show it as `origin:<node>`. `id` carries a posted
`--id`. Unset optional values are omitted; `refs` and `fields` remain
objects. When `census` is present, `n`, `denominator`, and `drift` remain integers
even when zero; `head` and `stacks_clean` are optional.

JSON reads from `tail`, `grep`, `watch`, and `/v1/records` add a computed `status`
to opener kinds: `open`, `closed`, or `imported`. Other kinds omit it. Imported
openers with a stack or target ref use `open` or `closed`; those without either
ref use `imported` and remain outside open-item tracking.
`post --json`, `/v1/lanes`, and `/v1/stream` return records without computed status.

Schema 3 upgrades existing stores on open: `refs.pr` becomes `refs.prs`,
`refs.build` becomes `refs.builds`, and the PR numbers in `fields.stack` merge
into `refs.prs` without duplicates. `fields.env` becomes `fields.envs`.
The old keys are removed. Deploy stack names live in `refs.stacks`; use repeated
`--pr` flags for a stack of pull requests.

`source` is `post`, `hook:root`, `import:<file>`, or `compact`. Record reads emit one
JSON object per line; `digest --json` emits one summary object with counts,
`open_asks` (asks and `decide`), `open_blockers` (`blocker` and `blocked`),
`open_defects`, `open_holds`, `open_incidents`, `latest`, `older_open`, and `max_seq`.

---

## HTTP endpoints

`cci serve` starts or reuses the daemon, prints `http://127.0.0.1:7377/v1`, and
returns. The daemon serves these read-only endpoints from its hot SQLite store.
The listener is fixed at `127.0.0.1:7377`.

| Endpoint | Response |
| --- | --- |
| `GET /v1/drives` | Array of drives with record counts and latest activity. |
| `GET /v1/records?drive=D` | Array of records with computed opener `status`. Accepts repeatable `kind`, `lane`, and `topic`, plus `stack=<project>/<env>`, `target=<name>`, and `pr=<number>`. `to=<lane>` selects addressed records; `reader=<lane>` selects deliveries. `since` is a sequence number, `since_time` is an RFC 3339 timestamp, and `expired=1` includes expired records. `limit` defaults to 100 and caps at 500. |
| `GET /v1/digest?drive=D` | Digest for the last 24 hours. Set `since_time` to an RFC 3339 timestamp to change the window. |
| `GET /v1/lanes?drive=D` | Select each lane's latest record by time and list the results by sequence number, newest first, for liveness. Includes expired records, excludes compaction digests, and returns at most 500 lanes. Use each record's `at` timestamp to measure age. |
| `GET /v1/peers` | Array of peers as `cci who --json` prints them. Accepts `session`, `agent`, `name`, `role`, `drive`, `lane`, `tag`, `repo`, `worktree`, `branch`, `q`, one of `pr`, `build` or `ref=<kind>:<key>`, plus `rel`; `all=1` includes ended sessions. |
| `GET /v1/stream?drive=D` | Server-sent events with a record JSON payload and sequence number as the event ID. Starts at the current head; pass `since` to resume after a sequence number. Accepts repeatable `kind`, `lane`, and `topic`, plus `to`, `reader`, `stack`, `target`, and `pr`. |
| `POST /v1/follow` | Newline-delimited JSON wakes for cci's own readers. Takes `{"home","filter"}` and sends `{"first","head"}` when a record passes the filter, with zeros in both fields as a heartbeat every 30 seconds. Answers 409 when `home` names another store. |

On both records and stream endpoints, `reader=<lane>` delivers records addressed
to that lane regardless of `kind`, `lane`, or `topic` filters, plus other lanes'
broadcasts that match those filters. The reader's own broadcasts are excluded,
and so are the `owner` records the root's prompt hook wrote for readers `root` and `main`.
Stack, target, and PR filters apply to every returned record and combine with
AND. Query `/v1/records?drive=D&stack=api/plat-usw2-prod` to read a stack's
problems and the records addressing them, including whether each opener is closed.

### Daemon

`daemonkit` manages `com.yasyf.cc-inbox` through launchd on macOS. The daemon runs a copy of `cci` at
`~/.daemonkit/bin/com.yasyf.cc-inbox`, with state under
`~/.daemonkit/a/com.yasyf.cc-inbox`. It restarts on failure. When a different
`cci` build calls `Ensure` through `cci serve` or the `SessionStart` hook,
daemonkit drains and replaces the running daemon.

Linux has no launchd, so run `cci supervise` wherever the host starts
long-lived processes, such as a container entrypoint or a service-manager
entry. It holds the daemonkit supervisor in the foreground, starts the daemon
under it, and resumes the daemon when the host restarts it after a reboot. A
second `cci supervise` waits for the first to exit, then takes over.

A release daemon also follows upgrades by itself. When it starts, and every 30
seconds after, it reads the version directories of the plugin cache, skipping
ones Claude Code marked orphaned, and of the Homebrew cask. When one holds a
newer release than the daemon, the daemon runs that install's `cci serve` in a
session of its own, whose `Ensure` drains the daemon and starts the newer
build. It logs a failed hand-off or scan to
`~/.daemonkit/a/com.yasyf.cc-inbox/daemon.log` and retries on the next check. A development build never
follows. A daemon older than this behavior needs one `cci serve` or
`cci upgrade` to reach it.

The daemon keeps one SQLite store open with a 256 MiB memory map and a 64 MiB
page cache. HTTP readers and the `digest` business operation reuse that store;
the `addr` operation returns the HTTP address. Each CLI process still writes
directly to SQLite's write-ahead log. CLI reads, including `tail`, `digest`,
`grep`, and `watch`, also stay direct and use the same reader code as the daemon.
Posting and CLI reads work without the daemon.

The daemon also pushes this node's records to every joined relay mesh and
pulls the mesh's records into the store. A failed push or pull retries with
backoff that doubles up to a minute, so a node that joined a relay needs no
`cci relay push` or `cci relay pull` loop of its own.

## Plugin hooks

Each entry invokes the plugin's `bin/cci`;
[hooks.json](plugin/hooks/hooks.json) sets the event matchers and timeouts.

| Claude Code event | Entry point | Behavior |
| --- | --- | --- |
| `SessionStart` | `cci hook session-start` | Move this session's channel subscription to the current Claude Code window, inject the bound drive's digest and unseen session tail into model context, including after conversation compaction, then start or reuse the daemon. A lane session gets its unseen addressed records instead of the digest. |
| `SessionStart` | `cci hook announce` | Announce the session in the peer registry: role inferred from its binding unless already set, worktree, branch and `origin` slug from git, process identity, Orca and long-running variables. A separate hook so a missing `git` never costs a session its digest. |
| `PostToolUse`, `PostToolUseFailure` | `POST /v1/hook/post-tool-use` on the daemon | Refresh the session's `seen_at` in the peer registry. In a lane session, inject every unseen record addressed to the lane, of any kind, after each tool call. When anything is unseen, the injection leads with the five newest open records the lane owes, each with its age in minutes, so a fresh ask never waits behind the cursor's backlog; when that set is the one last listed, a single line counts it instead. In a root thread whose window runs the channel, records the channel delivered are skipped. The lane owes an ask, a blocker, or a decide whose text ends in a question mark when it is the record's first addressee and not its author, and nothing has answered or resolved the record. |
| `Stop` | `POST /v1/hook/stop` on the daemon | In a lane session, when a record the lane owes has gone unanswered for ten minutes, block the stop once with a reason naming the newest such record, its lane and age, and `cci post --resolves <seq>`. Each record blocks one stop; the next stop passes. The thread's first stop only records the head, so records posted before it never block. |
| `UserPromptSubmit` | `cci hook prompt` | Refresh the session's `seen_at` in the peer registry. In a session bound with `--root`, record ordinary user prompts as `owner` records with source `hook:root`. Lanes receive them as broadcasts; `--reader root` and `--reader main` never get them back. Long prompts get a blob ref; slash commands and prompts starting with `<` are skipped. |

A session becomes a lane session through `cci subscribe --drive <drive> --reader <lane>`,
`cci session register`, `cci announce --drive <drive> --lane <lane>`, `cci me`
(for a named subagent), or its first `cci post --lane <lane>` without `--drive`
(when `cci drive use`, an owner thread, or `CLAUDE_LONG_RUNNING_DRIVE` supplies
the drive), unless `cci drive use --root` bound it as the root. A post or close
that names `--drive` never binds or rebinds a session, whatever its lane; when
an unbound windowed thread posts or closes with `--drive` for a lane other than
`root` or `owner`, `cci` prints a one-line hint naming the command that binds it
(`cci subscribe` in a Claude Code window, `cci announce --drive --lane` in a
subagent or Codex window). Once bound, the session's delivery cursor,
`lane-<session>`, starts at the Claude Code window's start, so records
addressed to the lane before it bound still arrive. Other reads never
move it. Delivery is at-least-once: parallel tool calls can deliver one record
twice.

The hooks read the session ID from the hook payload and emit no context or
owner records for unbound sessions. `SessionStart` still
starts or reuses the daemon for unbound sessions. If that fails, the hook reports
a non-blocking error after any bound drive context has been written. The daemon
refreshes registered imports every second, independent of session bindings and
tool calls.

## Plugin channel

The plugin's `channel` MCP server, `cci channel --no-tools`, is a Claude Code channel built
on [cc-interact](https://github.com/yasyf/cc-interact)'s channel server. It
reads the subscription for its window every five seconds. While a
subscription exists, it streams that subscription's records through the same
watch loop as `cci watch`, polling once a second, and reads the session's
transcript once a second to move the cursor past each tag it shows. It has no
tools. Each record becomes a `notifications/claude/channel` push whose content
is the record line and whose meta carries `seq`, `kind`, and `lane`. The
plugin's `cci` MCP server, the daemon's `/mcp` endpoint, serves the tools,
`mcp__plugin_cc-inbox_cci__*`, and never claims a window or delivers a record.

## Store, budgets, and caps

The local store is `~/.cc-inbox/inbox.db`. Set `CCI_HOME` to move the whole store
directory, including cursors, bindings, import offsets, `blobs/`, and
`subscriptions/`, one JSON file per subscribed Claude Code window. Concurrent
sessions write to the same SQLite store without a daemon.

| Surface | Limit |
| --- | --- |
| Posted text | 400 characters, counted after `{at}` and a leading stamp take the record's time. Longer text spills to a file under `blobs/` as stamped. The record carries its first 400 characters with whitespace collapsed, cut at a word and ended with `…`; `refs.path` names the file, and `cci post` prints the path on stderr. `--path <file>` posts a file you wrote; its first line becomes the text as written. |
| Imported text and owner prompts | Truncated to 400 characters, with the original body saved under `blobs/` and referenced by path. |
| `tail`, `grep`, and `state` | Default 6,144-byte budget; `--budget` sets any other size. Output stops at a whole line. |
| Text `digest` | Default 4,000-byte budget, one screen; `--budget` sets any other size. Output stops at a whole line and says so. |
| Text record lines in `tail`, `watch`, and digest sections | Print whole records by default. `--width N` clips to N characters, including a final `…`. The limit excludes digest indentation and appended reply marks. |
| Text record lines in `grep` and `state` | Print whole records within the byte budget. |
| `tail` | At most 500 records per call. Repeat the same cursor read to continue. |
| Text `watch` | Output continues for the watch lifetime; `--budget` does not limit it. |
| JSON output | Record text is never clipped; `--width` has no effect. `tail`, `grep`, and `state` still apply their byte budgets. |
| JSON `watch` and `digest` | No byte-budget cap. |
| Text digest sections | Up to 8 asks and decision requests combined; 6 blockers and deployment blocks combined; 6 defects; 6 holds; 8 untracked holds on one line; 6 incidents; and 15 latest lane records, subject to the byte budget. |
| `SessionStart` context | Width 400 for both reads, with a digest budget of 2,500 bytes and a tail budget of 1,500 bytes. |
| Lane delivery context | Width 400, with a budget of 1,500 bytes per hook call; the rest arrives on the next tool call. |
| Oversized first record | Every budgeted read prints its first record whole, even past the budget, so a cursor never stalls behind one record. |

Wider record lines leave the byte budgets unchanged, so fewer records may fit.
Capped text tail and grep reads report omitted records; capped text digest
and state reads report truncation. `cci tail --json` prints its trailer on
stderr, so stdout stays one record per line; the other JSON forms omit it. Narrow
state output with `--lane` or `--topic`.

Tail and watch reads hide expired records; `grep` and `state` include them.
Compaction also folds old records that have no expiry into daily counts,
preserving still-open items.

Early, built for one long-running drive.
