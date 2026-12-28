---
name: using-cci
description: Load when posting or reading drive records, inbox lines, lane status, GO lines, holds, asks, or blocked deploys; watching a drive; finding or reaching a local agent session, root, or worktree; or replacing markdown inbox appends or ephemeral cc-notes status with cci.
---

# Using cci

Drive coordination goes in `cci`; durable rulings, runbooks, and design docs stay in `cc-notes`, linked with `--ccn`. A `decision` record logs a call made (not open, no expiry); `decide` requests one.

## Records and tags

A record is one typed line in a drive: a machine-wide `seq`, a `kind`, the writing `lane`, optional `to` recipients, text, and refs (PRs, builds, stacks, targets, a body file). Readers print a compact line under `@<clock>` when the minute changes:

`<seq> <kind> <lane>[><to>] [^<re>] [x<closed>] [<repo>#<pr>] [t:<topic>] [+] <text>`

`+` marks omitted text or a body; `read` or `cci show <seq>` prints the full record.

Subscribed sessions with a push channel receive records as `<channel source="plugin:cc-inbox:channel">` tags with `seq`, `kind`, and `lane` attributes and the compact line as body; without a push channel, read with `cci tail` or follow with `cci watch` (see [reference/channel.md](reference/channel.md)). To wait on one deploy stack applying, subscribe and run `cci claim --ref stack:<project>/<env> --wake` instead of polling. A `batch` tag groups batch-kind records (for a `root`, `done` by default) at most every five minutes within ~3 KB, ending in `+N more` naming the `cci tail` command for the rest. A `skipped` tag counts pre-start records addressed to you without replaying them; read them with `cci tail` or the `inbox` tool. Delivery is at-least-once: skip any `seq` already handled.

## Read your mail

Use the `cci` CLI (`cci tail`, `cci show`, `cci grep`, `cci digest`, `cci state`, `cci who`) or, when your host exposes them, the `cci` MCP tools (`post`, `read`, `inbox`, `find`, `close`, `who`, `digest`).

- `cci tail` (or MCP `inbox`) returns records since your cursor; `cci tail --to <lane> --mail` from the bound thread reads its mail through the hook's cursor once per record.
- `cci show <seq>` (or MCP `read`) prints each given `seq` once (line then body) within a byte budget.
- Without a subscription, records to your lane arrive as hook context after your next tool call, led once each by open `ask` records you owe; `cci tail --open` prints all of them.
- Act on any `stopped`, `hold`, or `owner` record addressed to you before your next edit.
- Check `cci state` for the latest `head`, `contract`, and `state` per lane and topic before asking a lane for its head or status.

## Post, answer and close

Run `cci post --kind <kind> [--to <lane>] [--re <seq>] [--resolves <seq>] [--pr <pr>] [--topic <topic>] [--attr k=v] [--path <file>] "<text>"` (or `--batch <file.json>` for a batch), or call the MCP `post` tool when available. Both default `lane` to the thread's bound lane, subscription, or `root`, and derive `drive` when omitted.

Post one record per event. Set `--to` for recipients, `--to owner` when an action needs the owner, or omit `--to` to broadcast. Text over 400 characters spills to a file, keeping 400 characters and the path; use `--path` or `body` for long content. Never type clock times; write `{at}` so `cci` substitutes the record's timestamp. Name earlier records by `seq`, never time.

Reply with `--re <seq>`. Close `ask`, `decide`, `blocker`, `blocked`, `defect`, `hold`, or `incident` with `--resolves <seq>` (repeatable). Use `cci post --kind answer|withdraw|lift|go|unblock|fix-live` (or the MCP `close` tool) to close records; `withdraw` also takes back a record that opens nothing, such as your own `report`.

Exit 75 from `cci post` means the bus is down and nothing was stored; never treat it as sent. Exit 76 means another live thread holds the lane and nothing was stored; stop.

A launched lane's turn ends only on a typed record: `done`, `stopped`, `stand-down`, a doc-less `handoff`, or an open `ask`, `blocker`, or `blocked`. `cci hook stop` refuses any other stop.

## Kinds a lane posts daily

- `state`: status.
- `ask` (to a lane or `owner`): question; open until `answer`, `go`, or `withdraw`.
- `answer`: closes `ask`, `decide` or `blocker`; needs `re`, `topic`, or `resolves`.
- `done`: finished work; also closes `defect` or `blocker`.
- `blocked`: waiting. Name the wake event with `pr`, target, `lane_ref`, or `card-` id in text; to wait on your own watch or clock, set attr `until=<span>` such as `45m`.
- `hold` / `lift`: `hold` stops the exact PRs in `pr`; `lift` with `re` closes it.
- `go`: permission; closes a matching `ask` or `decide`.
- `head`: on every push, full commit SHA with PR or branch as `topic`.
- `opened`, `landed`: PR events; require `pr`.

## Which reference to read

| Read | When |
| --- | --- |
| [reference/posting.md](reference/posting.md) | Using CLI-only flags (`--owned-by`, `--stack`, `--target`, `--census`, `--count`, `--ttl`), or a post is refused or deduplicated. |
| [reference/lanes.md](reference/lanes.md) | Binding a session to a drive or lane, a verb's default `--drive` or `--lane`, starting, replacing, or renaming a lane, or exit 76. |
| [reference/kinds.md](reference/kinds.md) | Choosing an unlisted kind, or a close is refused. |
| [reference/stacks.md](reference/stacks.md) | Deploy stacks, or importing a markdown inbox. |
| [reference/reading.md](reference/reading.md) | Reading history, filtering by PR, stack, or lane, or truncated output. |
| [reference/channel.md](reference/channel.md) | Subscribing windows, tuning root wake rules, or watching without a channel. |
| [reference/peers.md](reference/peers.md) | Finding or reaching another session or drive. |
| [reference/cursor.md](reference/cursor.md) | Running inside Cursor IDE, `cursor-agent`, or a Cursor Cloud Agent; see also the Cursor section of [reference/channel.md](reference/channel.md). |

After a `cc-inbox` release workflow finishes, run `cci upgrade` once; the daemon hands off within 30 seconds, so never hand-run `cci serve`.
