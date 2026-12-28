import type {
  ExtensionAPI,
  ExtensionContext,
  MessageRenderer,
} from "@earendil-works/pi-coding-agent";
import { Box, matchesKey, Text, truncateToWidth, wrapTextWithAnsi } from "@earendil-works/pi-tui";
import { CciController, DEFAULT_DAEMON_URL, fetchDrives, fetchPeerRecords } from "./cci-follow.ts";
import {
  allowedCloseHows,
  buildPostArgs,
  formatCciMessageLines,
  formatRecordHead,
  parseJsonRecord,
  plainRecordHead,
  type CciMessageDetails,
  type CciRecord,
} from "./cci-model.ts";

const MAX_BODY_ROWS = 18;

const renderCciMessage: MessageRenderer<CciMessageDetails> = (message, options, theme) => {
  const fallback =
    typeof message.content === "string"
      ? message.content
      : message.content.flatMap((b) => (b.type === "text" ? [b.text] : [])).join("\n");
  const lines = formatCciMessageLines(
    message.details,
    fallback,
    options.expanded,
    options.keyHint("app.tools.expand", "to expand"),
    theme,
  );
  const box = new Box(options.outputPad, 0, (t) => theme.bg("customMessageBg", t));
  box.addChild(new Text(lines.join("\n"), 0, 0));
  return box;
};

async function showScrollOverlay<T>(
  ctx: ExtensionContext,
  title: string,
  hint: string,
  load: () => Promise<string[]>,
  onKey?: (data: string) => T | undefined,
): Promise<T | undefined> {
  let lines = await load();
  return ctx.ui.custom<T | undefined>(
    (tui, theme, _kb, done) => {
      let offset = 0;
      return {
        invalidate() {},
        handleInput(data: string) {
          if (matchesKey(data, "escape") || data === "q") return done(undefined);
          if (data === "R") {
            void load().then((next) => {
              lines = next;
              tui.requestRender();
            });
            return;
          }
          const action = onKey?.(data);
          if (action !== undefined) return done(action);
          let step = 0;
          if (matchesKey(data, "up") || data === "k") step = -1;
          else if (matchesKey(data, "down") || data === "j") step = 1;
          else if (matchesKey(data, "pageUp")) step = -10;
          else if (matchesKey(data, "pageDown")) step = 10;
          if (step) {
            offset = Math.max(0, offset + step);
            tui.requestRender();
          }
        },
        render(width: number) {
          const inner = Math.max(20, width - 4);
          const b = (s: string) => theme.fg("border", s);
          const rule = b("─".repeat(inner));
          const sep = `${b("├─")}${rule}${b("─┤")}`;
          const row = (s: string) => `${b("│")} ${truncateToWidth(s, inner, "…", true)} ${b("│")}`;
          const wrapped = lines.flatMap((l) => wrapTextWithAnsi(l, inner));
          offset = Math.min(offset, Math.max(0, wrapped.length - MAX_BODY_ROWS));
          return [
            `${b("╭─")}${rule}${b("─╮")}`,
            row(title),
            sep,
            ...wrapped.slice(offset, offset + MAX_BODY_ROWS).map(row),
            sep,
            row(theme.fg("dim", hint)),
            `${b("╰─")}${rule}${b("─╯")}`,
          ];
        },
      };
    },
    {
      overlay: true,
      overlayOptions: { width: "92%", minWidth: 60, maxHeight: "86%", anchor: "center" },
    },
  );
}

async function refreshInbox(ctl: CciController, cwd: string, driveFilter?: string): Promise<void> {
  const id = ctl.store.identity;
  const drive = driveFilter ?? id.drive;
  if (drive) {
    const res = await ctl.run(["grep", "--json", "--limit", "30", "--drive", drive, "."], cwd);
    if (res.ok) {
      for (const line of res.stdout.split("\n")) {
        try {
          const rec = parseJsonRecord(JSON.parse(line));
          if (rec) ctl.store.upsert(rec);
        } catch {}
      }
    }
  }
  if (!driveFilter && id.sessionId) {
    for (const rec of await fetchPeerRecords(ctl.daemonUrl, id.sessionId)) ctl.store.upsert(rec);
  }
  ctl.notifyChange();
}

function formatInboxOption(rec: CciRecord, unread: boolean, open: boolean, closed: boolean) {
  const summary = rec.text.replace(/\s+/g, " ").trim();
  return [
    unread ? "●" : " ",
    ...plainRecordHead(rec),
    ...(open ? ["[open]"] : closed ? ["[closed]"] : []),
    ...(summary ? [summary.length > 72 ? `${summary.slice(0, 71)}…` : summary] : []),
    ...(rec.hasMore ? ["+"] : []),
  ].join(" ");
}

async function postAction(
  ctx: ExtensionContext,
  ctl: CciController,
  kind: "reply" | "close",
  rec: CciRecord,
): Promise<void> {
  let postKind = rec.kind === "ask" || rec.kind === "decide" ? "answer" : "note";
  if (kind === "close") {
    const hows = allowedCloseHows(rec.kind);
    const picked =
      hows.length === 1
        ? hows[0]
        : await ctx.ui.select(`Close #${rec.seq} (${rec.sender}) as:`, [...hows]);
    if (!picked) return;
    postKind = picked;
  }
  const prompt =
    kind === "close" ? `Close #${rec.seq} as ${postKind}` : `Reply to #${rec.seq} (${rec.sender})`;
  const text = (await ctx.ui.input(prompt, rec.text))?.trim();
  if (!text) return;
  const res = await ctl.run(
    buildPostArgs(rec, postKind, text, ctl.store.identity, kind === "close"),
    ctx.cwd,
  );
  if (!res.ok) return ctx.ui.notify(res.stderr.trim() || "cci post failed", "error");
  if (kind === "close") ctl.store.markClosed(rec.seq);
  else ctl.store.unread.delete(rec.seq);
  ctl.notifyChange();
}

export default function cciExtension(pi: ExtensionAPI): void {
  const ctl = new CciController({
    daemonUrl: process.env.CCI_DAEMON_URL || DEFAULT_DAEMON_URL,
    sendMessage: (message, options) => pi.sendMessage(message, options),
    appendEntry: (customType, data) => pi.appendEntry(customType, data),
  });
  const runLines = async (args: string[], cwd: string, fallback: string[]) => {
    const res = await ctl.run(args, cwd);
    return res.ok && res.stdout.trim() ? res.stdout.trimEnd().split("\n") : fallback;
  };
  pi.registerMessageRenderer<CciMessageDetails>("cci", renderCciMessage);
  pi.on("session_start", (_event, ctx) => ctl.onSessionStart(ctx));
  pi.on("tool_result", (event) => ctl.onToolResult(event));
  pi.on("session_shutdown", () => ctl.onSessionShutdown());

  pi.registerCommand("inbox", {
    description: "Open cci inbox (open asks and recent records)",
    handler: async (args, ctx) => {
      if (ctx.mode !== "tui") return;
      const driveFilter = args.trim().split(/\s+/)[0] || undefined;
      await refreshInbox(ctl, ctx.cwd, driveFilter);
      for (;;) {
        const { store } = ctl;
        const { openAsks, recent } = store.list(driveFilter);
        const all = [...openAsks, ...recent];
        if (all.length === 0) return ctx.ui.notify("No cci records yet", "info");
        const options = all.map((r, i) =>
          formatInboxOption(
            r,
            store.unread.has(r.seq),
            i < openAsks.length,
            store.closed.has(r.seq),
          ),
        );
        if (store.unread.size > 0) options.push("Mark all read");
        options.push("Refresh");
        const { openAsks: asks, unread } = store.counts();
        const pick = await ctx.ui.select(
          `cci inbox${driveFilter ? ` @${driveFilter}` : ""} · ${asks} asks · ${unread} unread`,
          options,
        );
        if (!pick) return;
        if (pick === "Mark all read") {
          store.unread.clear();
          ctl.notifyChange();
          continue;
        }
        if (pick === "Refresh") {
          await refreshInbox(ctl, ctx.cwd, driveFilter);
          continue;
        }
        const rec = all[options.indexOf(pick)];
        store.unread.delete(rec.seq);
        ctl.notifyChange();
        const fallback = [rec.text, ...(rec.body ? ["", ...rec.body.split("\n")] : [])];
        const next = await showScrollOverlay<"reply" | "close">(
          ctx,
          formatRecordHead(rec, ctx.ui.theme).join(" "),
          "j/k scroll · r reply · c close · R refresh · Esc back",
          () => runLines(["show", String(rec.seq)], ctx.cwd, fallback),
          (d) => (d === "r" ? "reply" : d === "c" ? "close" : undefined),
        );
        if (next) await postAction(ctx, ctl, next, rec);
      }
    },
  });

  pi.registerCommand("drives", {
    description: "Open cci drives digest",
    handler: async (args, ctx) => {
      if (ctx.mode !== "tui") return;
      const fixed = args.trim().split(/\s+/)[0] || ctl.store.identity.drive;
      const openDigest = (drive: string) =>
        showScrollOverlay<never>(
          ctx,
          ctx.ui.theme.bold(ctx.ui.theme.fg("accent", `cci digest: ${drive}`)),
          "j/k scroll · R refresh · Esc close",
          () => runLines(["digest", "--drive", drive], ctx.cwd, ["cci digest failed"]),
        );
      if (fixed) return void (await openDigest(fixed));
      const drives = await fetchDrives(ctl.daemonUrl);
      if (drives.length === 0) return ctx.ui.notify("No active cci drives", "info");
      for (;;) {
        const pick = await ctx.ui.select(
          "cci drives",
          drives.map((d) => `${d.drive} (${d.records} records)`),
        );
        if (!pick) return;
        await openDigest(pick.split(" ")[0]);
      }
    },
  });
}
