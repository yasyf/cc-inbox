# Lanes: binding, ending a turn, successors and stems

## Bind a session to a drive

Use the task's drive and lane names. Pass `--drive` for a one-off call (it binds
nothing) or bind the current Claude Code session. Keep its existing
`CLAUDE_CODE_SESSION_ID`; subagents share their parent's value and add
`CCI_AGENT_ID` to it, so each subagent or teammate binds, claims and reads as
its own thread. A Codex lane has no `CLAUDE_CODE_SESSION_ID`; its
`CODEX_THREAD_ID` is the session, so `cci drive use` or `cci announce --drive
<drive> --lane <lane>` binds it and later `post`, `tail` and `watch` calls
resolve the drive without `--drive`. A session another session starts to post
for it, such as a drive handler's own `claude --bg` session, carries
`CCI_PARENT_SESSION` set to the starting session's id: its posts bind no lane,
so it posts as the lanes its parent holds without being refused as their second
binder. Each `cci drive use` sets the session's cursor to the selected drive's
latest record, including when rebinding the same drive. An empty drive starts at
sequence 0. A root binding also enables owner-prompt capture through the plugin,
and `cci drive use --clear` drops the session's drive binding so later commands
derive their drive again:

```bash
cci drive use release-demo --root
cci drive use --clear
```

Sessions bind to a drive and lane through `cci subscribe`, `cci session register`, `cci announce --lane <lane>`, `cci me` (for a named subagent), or a first `cci post --lane <lane>` without `--drive` when a drive is already bound; a post or close naming `--drive` or resolving a drive implicitly never binds a session. `cci drive use <drive> --root` binds a coordinator, and `cci drive use --clear` removes a session's drive binding so later commands derive their drive again. Any verb works without `--drive` or `--lane`: `lane` defaults to the thread's bound lane, subscription reader, or name, else `root`; `drive` resolves from the session's binding or subscription, the record answered or closed, the lane or peer addressed, recent peer mail, the sole drive in the store, or `default`.

## Refused posts, turn ends and successors

A post or `cci announce --lane` that exits 76 was refused because another live
thread holds the lane, on this machine or on another node; nothing was stored.
Stop. The name passes to another thread only after the lane stands down.
A launched lane's turn ends only on a typed record: `cci hook stop` refuses
every other stop and prints the commands. The records that end a turn are
`done`, `stopped`, `stand-down`, a `handoff` with no doc, and an open `ask`,
`blocker` or `blocked`. To wait on an event, post `blocked` with `--pr`,
`--target`, `--lane-ref`, or a `card-` id in the text; that event wakes the lane.
To wait on a monitor or clock the lane armed itself, post `blocked` with
`--attr until=<span>`, such as `45m`; no event wakes it, and past the span the
supervisor pages it as overdue.
A second stop with nothing new posted writes the blocker for the lane.
A refused `cci post` stores a `blocker` to the posting lane holding the refusal
and the refused words, and the lane's next stored post closes it. Root, or the
lane's owner, hears of it only when the lane's next attempt is refused too,
in one blocker naming both, or when the lane ends its turn with no stored post. A new lane's first post needs
a `spawn` record naming it, or `CLAUDE_LONG_RUNNING_LANE` set to its name.
A lane that has not started yet is addressed like any other and reads the
record once it binds, with a warning on stderr while no live session reads it
(a lane whose newest post on that drive came from another node is not
reported). `cci post` refuses only a never-seen bare `--to` lane
that looks like a slip for a live one, one or two edits from it or an older
number of it, and names that lane; `--force` addresses it as typed. When a
lane is replaced, record it once with
`cci post --lane root --kind stand-down --to <old> --successor <new> "<why>"`:
a later `--to <old>` is refused naming `<new>`, `cci who` marks `<old>`
stood down, and `cci who --successor-of <old> --json` names who stands in.
A stand-down stands down its first `--to` lane only; the lanes it copies stay live.
A thread cannot post or bind as a lane another live thread holds until that lane
stands down: its `cci post` is refused and root hears a `defect`. Because
`--drive` posts never bind, two unbound local threads posting the same lane with
`--drive` are not refused locally, while cross-node refusal through `binder`
still applies. A numbered successor binding beside its live predecessor binds,
and cci stands the predecessor down for it at once, as lane `registry`, so mail
to either name reaches the successor; the predecessor posts its handoff and
stops.

## Address a numbered lane by its stem

Readers name a writer by the stem it holds, so the name in a line is the one to
address; a writer that no longer holds its stem keeps its number.
Address a numbered lane by its stem, the name without its trailing `-<n>`:
`--to signal-valkey` reaches the stem's newest live lane, the one whose first
post, thread binding or spawn record came last, or the successor a stand-down
named. A running `signal-valkey-2` still reads what is addressed to it by name.
`cci post` stores `--to signal-valkey-2` as `--to signal-valkey` whenever the stem
reaches that same lane, so the record follows the stem to whichever lane holds it
next; a stand-down or an `--owned-by` decide keeps the lane it is about.
Once it stands down, that mail reaches the successor it named, else the stem's
newest live lane, and `cci post` prints a line naming the stem. The lane holding
a stem reads, in its tail, hook mail and open asks, what was addressed to the
stem and to its stood-down predecessors, so it never watches two names. When no
live session reads a `--to` name (bare or `<lane>@<drive>`), `cci post` warns
on stderr with the lane, its drive, and when it was last seen (or `never seen`)
and still stores the record until one subscribes (a lane whose newest post on
that drive came from another node is not reported); when no lane has registered
under a stem or several running lanes share it, `cci post` notes that on stderr
too.

## A lane's binding and mail

A session binds to a lane through `cci subscribe --drive <drive> --reader <lane>`,
`cci session register`, `cci announce --drive <drive> --lane <lane>`, `cci me`
(for a named subagent or teammate, which defaults `--lane` to its name), or its
first `cci post --lane <lane>` without `--drive` (when `cci drive use`, an owner
thread, or `CLAUDE_LONG_RUNNING_DRIVE` supplies the drive). Once bound, later
posts keep that drive and default `--lane` to that lane. Records posted to a
lane before any thread bound it arrive on the first binding. A record stamped
before the lane started that `cci relay seed` applies after it bound stays out
of its mail and its open asks, while `cci relay sync` and the relay stream
always deliver; `cci tail --to <lane>` still reads it.

`--drive` on a post, close, `--batch`, or cursor applies to that one call and
never binds or rebinds a session, for any lane. When an unbound windowed thread
posts or closes with `--drive <drive> --lane <lane>` for a lane other than
`root` or `owner`, cci prints a one-line hint on stderr (and appends a `hint:`
line to MCP `post` and `close` results) naming the command that binds this
caller: `cci subscribe --drive <drive> --reader <lane>` in a Claude Code window,
or `cci announce --drive <drive> --lane <lane>` in a subagent or Codex window. A
session already bound to a drive is still refused any other `--drive`; reach a
lane in another drive with `--to <lane>@<drive>`.

A post never rebinds a bound thread; only an explicit binding moves it:
`cci drive use`, `cci announce --lane <lane>`, `cci session register`, or
`cci subscribe --reader <lane>`, which binds the window's root thread to its
reader, and a session a `/clear` starts in that window takes the same lane. The
explicit lane wins over the one a post without `--drive` or a name gave the
thread, so a bridge window that once posted `--lane root` and subscribes as
`--reader owner-relay` hears and owes only owner-relay's records. Claiming a
lane another live thread holds and never stood down is refused, as a second
binder's post is. An unbound thread defaults its lane to `root` and resolves
its drive from the record answered, the lane addressed, its peer mail, the sole
drive, or `default`, without binding the thread.

Once a thread is bound to its lane, every record addressed to the lane arrives
as hook context after the next tool call, including records posted since the
window started. A `head`, `review`, `state`, `claim` or `matrix` record arrives
only when the lane is its first addressee; read the ones it is copied on with
`cci tail --reader <lane>`, which also moves the hook past what it printed. The
open asks the lane owes lead that context once each: an ask the hook has not
printed before brings one line counting the new ones and naming `cci tail --open`,
which prints every one, newest first at any age; `--kind ask` narrows it and
`--to <lane>` reads another lane's. The first delivery after a session start or
compaction lists them in full. A `stopped`, `hold`, or `owner` record addressed
to you lands mid-task; act on it before your next edit.
