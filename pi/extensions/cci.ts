import type { ExtensionAPI, ExtensionContext, MessageRenderer, Theme } from "@earendil-works/pi-coding-agent";
import {
  Box, Input, matchesKey, Text, truncateToWidth, visibleWidth, wrapTextWithAnsi,
  type Component, type Focusable, type TUI,
} from "@earendil-works/pi-tui";
import { CciController, DEFAULT_DAEMON_URL, fetchDrives, fetchPeerRecords, runCci, type CciDriveInfo } from "./cci-follow.ts";
import {
  allowedCloseHows, buildCloseCliArgs, buildReplyCliArgs, cciKindColor, defaultCloseHow,
  formatCciMessageLines, parseJsonRecord, type CciMessageDetails, type CciRecord, type CloseHow,
} from "./cci-model.ts";

type OverlayTab = "inbox" | "drives";
type OverlayMode = "list" | "detail" | "reply" | "close";

const MAX_LIST_ROWS = 14;
const MAX_BODY_ROWS = 18;

const renderCciMessage: MessageRenderer<CciMessageDetails> = (message, options, theme) => {
  const fallback = typeof message.content === "string"
    ? message.content
    : message.content.filter((b): b is { type: "text"; text: string } => b.type === "text").map((b) => b.text).join("\n");
  const lines = formatCciMessageLines(message.details, fallback, options.expanded, options.keyHint("app.tools.expand", "to expand"), theme);
  const box = new Box(options.outputPad, 0, (t) => theme.bg("customMessageBg", t));
  box.addChild(new Text(lines.join("\n"), 0, 0));
  return box;
};

function navDelta(data: string): number {
  if (matchesKey(data, "up") || data === "k") return -1;
  if (matchesKey(data, "down") || data === "j") return 1;
  if (matchesKey(data, "pageUp")) return -10;
  if (matchesKey(data, "pageDown")) return 10;
  return 0;
}

type OverlayOpts = { controller: CciController; tui: TUI; theme: Theme; cwd: string; tab: OverlayTab; driveFilter?: string; done: () => void };

class CciOverlayComponent implements Component, Focusable {
  private readonly o: OverlayOpts;
  private readonly unsubscribe: () => void;
  private readonly input = new Input({ placeholder: "Type text and press Enter" });
  private tab: OverlayTab;
  private mode: OverlayMode = "list";
  private cursor = 0;
  private scrollOffset = 0;
  private detailRecord?: CciRecord;
  private viewLines: string[] = [];
  private drivesList: CciDriveInfo[] = [];
  private digestDrive?: string;
  private closeHow: CloseHow = "answer";
  private statusNote = "";
  private focusedValue = false;

  constructor(o: OverlayOpts) {
    this.o = o;
    this.tab = o.tab;
    this.input.onSubmit = (value) => void this.submitInput(value);
    this.input.onEscape = () => { this.mode = this.detailRecord ? "detail" : "list"; this.input.setValue(""); this.statusNote = ""; this.redraw(); };
    this.unsubscribe = o.controller.subscribe(() => this.redraw());
    void (o.tab === "inbox" ? this.refreshInbox() : this.refreshDrives());
  }

  get focused(): boolean { return this.focusedValue; }
  set focused(value: boolean) {
    this.focusedValue = value;
    this.input.focused = value && (this.mode === "reply" || this.mode === "close");
  }

  dispose(): void { this.unsubscribe(); }
  invalidate(): void { this.input.invalidate(); }

  private redraw(): void {
    this.input.focused = this.focusedValue && (this.mode === "reply" || this.mode === "close");
    this.o.tui.requestRender();
  }

  private cci(args: string[]) {
    return runCci(args, { cwd: this.o.cwd, sessionId: this.o.controller.store.identity.sessionId });
  }

  private async withLoad(note: string, fn: () => Promise<void>): Promise<void> {
    this.statusNote = note;
    this.redraw();
    try { await fn(); } finally {
      if (this.statusNote === note) this.statusNote = "";
      this.redraw();
    }
  }

  private rows(): CciRecord[] {
    const { openAsks, recent } = this.o.controller.store.list(this.o.driveFilter);
    return [...openAsks, ...recent];
  }

  private refreshInbox(): Promise<void> {
    return this.withLoad("loading…", async () => {
      const id = this.o.controller.store.identity;
      const drive = this.o.driveFilter ?? id.drive;
      if (drive) {
        const res = await this.cci(["grep", "--json", "--limit", "30", "--drive", drive, "."]);
        if (res.ok) {
          for (const line of res.stdout.split("\n")) {
            if (!line.trimStart().startsWith("{")) continue;
            try { const rec = parseJsonRecord(JSON.parse(line)); if (rec) this.o.controller.store.upsert(rec); } catch {}
          }
        } else {
          this.statusNote = res.stderr.trim() || "cci grep failed";
        }
      }
      if (!this.o.driveFilter && id.sessionId) {
        for (const rec of await fetchPeerRecords(this.o.controller.daemonUrl, id.sessionId)) this.o.controller.store.upsert(rec);
      }
      this.o.controller.notifyChange();
    });
  }

  private refreshDrives(targetDrive?: string): Promise<void> {
    this.scrollOffset = 0;
    return this.withLoad("loading…", async () => {
      const drive = targetDrive ?? this.o.driveFilter ?? this.o.controller.store.identity.drive;
      if (drive) {
        this.digestDrive = drive;
        const res = await this.cci(["digest", "--drive", drive]);
        this.viewLines = (res.ok ? res.stdout : res.stderr || "cci digest failed").trimEnd().split("\n");
        if (!res.ok) this.statusNote = "digest failed";
      } else {
        this.digestDrive = undefined;
        this.viewLines = [];
        this.drivesList = await fetchDrives(this.o.controller.daemonUrl);
        this.cursor = Math.min(this.cursor, Math.max(0, this.drivesList.length - 1));
        if (this.drivesList.length === 0) this.statusNote = "no active drives";
      }
    });
  }

  private openDetail(rec: CciRecord): Promise<void> {
    this.detailRecord = rec;
    this.mode = "detail";
    this.scrollOffset = 0;
    this.viewLines = [rec.text, ...(rec.body ? ["", ...rec.body.split("\n")] : [])];
    this.o.controller.store.markRead(rec.seq);
    this.o.controller.notifyChange();
    return this.withLoad("loading…", async () => {
      const res = await this.cci(["show", String(rec.seq)]);
      if (this.detailRecord?.seq === rec.seq && res.ok && res.stdout.trim()) this.viewLines = res.stdout.trimEnd().split("\n");
    });
  }

  private startInput(mode: "reply" | "close", rec: CciRecord): void {
    this.detailRecord = rec;
    this.mode = mode;
    this.closeHow = defaultCloseHow(rec.kind);
    this.input.setValue("");
    this.statusNote = "";
    this.redraw();
  }

  private async submitInput(raw: string): Promise<void> {
    const text = raw.trim();
    const rec = this.detailRecord;
    if (!rec || !text) return;
    const id = this.o.controller.store.identity;
    const closing = this.mode === "close";
    const args = closing ? buildCloseCliArgs(rec, this.closeHow, text, id) : buildReplyCliArgs(rec, text, id);
    await this.withLoad(closing ? `closing #${rec.seq}…` : `replying to #${rec.seq}…`, async () => {
      const res = await this.cci(args);
      if (!res.ok) { this.statusNote = res.stderr.trim() || "cci post failed"; return; }
      if (closing) this.o.controller.store.markClosed(rec.seq);
      else this.o.controller.store.markRead(rec.seq);
      this.input.setValue("");
      this.mode = "list";
      this.detailRecord = undefined;
      this.statusNote = closing ? `closed #${rec.seq} (${this.closeHow})` : `replied to #${rec.seq}`;
      this.o.controller.notifyChange();
    });
  }

  handleInput(data: string): void {
    if (this.mode === "reply" || this.mode === "close") {
      if (this.mode === "close" && matchesKey(data, "tab") && this.detailRecord) {
        const hows = allowedCloseHows(this.detailRecord.kind);
        this.closeHow = hows[(hows.indexOf(this.closeHow) + 1) % hows.length];
      } else this.input.handleInput(data);
      this.redraw();
      return;
    }
    if (matchesKey(data, "escape") || data === "q") {
      if (this.tab === "inbox" && this.mode === "detail") { this.mode = "list"; this.detailRecord = undefined; this.redraw(); return; }
      if (this.tab === "drives" && this.digestDrive && !this.o.driveFilter && !this.o.controller.store.identity.drive) {
        this.digestDrive = undefined; this.viewLines = []; this.redraw(); return;
      }
      this.o.done();
      return;
    }
    if (matchesKey(data, "tab")) {
      this.tab = this.tab === "inbox" ? "drives" : "inbox";
      this.mode = "list"; this.cursor = 0; this.detailRecord = undefined;
      void (this.tab === "inbox" ? this.refreshInbox() : this.refreshDrives());
      return;
    }
    if (data === "R") { void (this.tab === "inbox" ? this.refreshInbox() : this.refreshDrives(this.digestDrive)); return; }
    const delta = navDelta(data);
    if (this.tab === "drives") {
      if (!this.digestDrive) {
        if (delta) this.cursor = Math.max(0, Math.min(Math.max(0, this.drivesList.length - 1), this.cursor + Math.sign(delta)));
        else if (matchesKey(data, "return") && this.drivesList[this.cursor]) { void this.refreshDrives(this.drivesList[this.cursor].drive); return; }
      } else if (delta) this.scrollOffset = Math.max(0, this.scrollOffset + delta);
      this.redraw();
      return;
    }
    if (this.mode === "detail") {
      if (delta) this.scrollOffset = Math.max(0, this.scrollOffset + delta);
      else if (data === "r" && this.detailRecord) this.startInput("reply", this.detailRecord);
      else if (data === "c" && this.detailRecord) this.startInput("close", this.detailRecord);
      this.redraw();
      return;
    }
    const items = this.rows();
    const cur = items[Math.min(this.cursor, Math.max(0, items.length - 1))];
    if (delta) this.cursor = Math.max(0, Math.min(Math.max(0, items.length - 1), this.cursor + Math.sign(delta)));
    else if ((matchesKey(data, "return") || data === "o") && cur) { void this.openDetail(cur); return; }
    else if (data === "r" && cur) { this.startInput("reply", cur); return; }
    else if (data === "c" && cur) { this.startInput("close", cur); return; }
    else if (data === "m") { this.o.controller.store.markAllRead(); this.statusNote = "all marked read"; this.o.controller.notifyChange(); return; }
    this.redraw();
  }

  private highlight(text: string, selected: boolean, width: number): string {
    const clipped = truncateToWidth(text, width);
    return selected ? this.o.theme.bg("selectedBg", `${clipped}${" ".repeat(Math.max(0, width - visibleWidth(clipped)))}`) : clipped;
  }

  private renderScrollView(header: string, innerWidth: number): string[] {
    const wrapped = this.viewLines.flatMap((l) => wrapTextWithAnsi(l, innerWidth));
    this.scrollOffset = Math.min(this.scrollOffset, Math.max(0, wrapped.length - MAX_BODY_ROWS));
    return [truncateToWidth(header, innerWidth), ...wrapped.slice(this.scrollOffset, this.scrollOffset + MAX_BODY_ROWS)];
  }

  private renderBody(innerWidth: number): string[] {
    const t = this.o.theme;
    if (this.tab === "drives") {
      if (this.digestDrive) return this.renderScrollView(t.bold(t.fg("accent", `Digest: ${this.digestDrive}`)), innerWidth);
      if (this.drivesList.length === 0) return [t.fg("muted", this.statusNote === "loading…" ? "Loading drives…" : "No drives found.")];
      const start = Math.max(0, this.cursor - MAX_LIST_ROWS + 1);
      return this.drivesList.slice(start, start + MAX_LIST_ROWS).map((d, i) =>
        this.highlight(`${t.bold(t.fg("accent", d.drive))} ${t.fg("muted", `${d.records} records`)}`, start + i === this.cursor, innerWidth),
      );
    }
    if (this.mode === "detail" && this.detailRecord) {
      const rec = this.detailRecord;
      return this.renderScrollView(`${t.fg("dim", `#${rec.seq}`)} ${t.bold(t.fg(cciKindColor(rec.kind), rec.kind.toUpperCase()))} ${rec.sender}`, innerWidth);
    }
    if ((this.mode === "reply" || this.mode === "close") && this.detailRecord) {
      const rec = this.detailRecord;
      const label = this.mode === "close"
        ? `Close #${rec.seq} as [${this.closeHow}] (Tab: ${allowedCloseHows(rec.kind).join(", ")})`
        : `Reply to #${rec.seq} (${rec.sender})`;
      return [truncateToWidth(t.bold(t.fg("accent", label)), innerWidth), truncateToWidth(t.fg("muted", rec.text), innerWidth), "", ...this.input.render(innerWidth)];
    }
    const { openAsks, recent } = this.o.controller.store.list(this.o.driveFilter);
    const all = [...openAsks, ...recent];
    if (all.length === 0) return [t.fg("muted", this.statusNote === "loading…" ? "Loading inbox…" : "No cci records yet.")];
    this.cursor = Math.max(0, Math.min(this.cursor, all.length - 1));
    const lines: string[] = [];
    const start = Math.max(0, this.cursor - MAX_LIST_ROWS + 1);
    const end = Math.min(all.length, start + MAX_LIST_ROWS);
    let shownOpen = false;
    let shownRecent = false;
    for (let i = start; i < end; i++) {
      if (i < openAsks.length && !shownOpen) { lines.push(t.bold(t.fg("warning", `OPEN (${openAsks.length})`))); shownOpen = true; }
      else if (i >= openAsks.length && !shownRecent) { lines.push(t.fg("muted", `RECENT (${recent.length})`)); shownRecent = true; }
      const rec = all[i];
      const parts = [
        this.o.controller.store.isUnread(rec.seq) ? t.fg("accent", "●") : " ",
        t.fg("dim", `#${rec.seq}`), t.bold(t.fg(cciKindColor(rec.kind), rec.kind.toUpperCase())), t.fg("text", rec.sender),
        ...(rec.to.length > 0 ? [t.fg("muted", `-> ${rec.to.join(",")}`)] : []),
        ...(rec.closed ? [t.fg("muted", "[closed]")] : []),
        ...(rec.text ? [t.fg("text", rec.text)] : []),
        ...(rec.hasMore ? [t.fg("accent", "+")] : []),
      ];
      lines.push(this.highlight(parts.join(" "), i === this.cursor, innerWidth));
    }
    return lines;
  }

  render(width: number): string[] {
    const t = this.o.theme;
    const inner = Math.max(20, width - 4);
    const frame = (line: string) => {
      const clipped = truncateToWidth(line, inner);
      return `${t.fg("border", "│")} ${clipped}${" ".repeat(Math.max(0, inner - visibleWidth(clipped)))} ${t.fg("border", "│")}`;
    };
    const counts = this.o.controller.store.counts();
    const inboxTab = this.tab === "inbox" ? t.bold(t.fg("accent", "[Inbox]")) : t.fg("muted", " Inbox ");
    const drivesTab = this.tab === "drives" ? t.bold(t.fg("accent", "[Drives]")) : t.fg("muted", " Drives ");
    const title = `${t.bold("cci")} ${inboxTab} ${drivesTab}${this.o.driveFilter ? t.fg("dim", ` @${this.o.driveFilter}`) : ""}  ${t.fg("muted", `${counts.openAsks} asks · ${counts.unread} unread`)}${this.statusNote ? ` ${t.fg("warning", this.statusNote)}` : ""}`;
    const hint = this.mode === "reply" || this.mode === "close"
      ? `Enter post · Esc cancel${this.mode === "close" ? " · Tab cycle kind" : ""}`
      : this.tab === "drives"
        ? "j/k move · Enter digest · R refresh · Tab inbox · Esc close"
        : "j/k move · Enter read · r reply · c close · m read-all · R refresh · Tab drives · Esc close";
    const rule = t.fg("border", "─".repeat(inner));
    return [`${t.fg("border", "╭─")}${rule}${t.fg("border", "─╮")}`, frame(title), frame(rule), ...this.renderBody(inner).map(frame), frame(rule), frame(t.fg("dim", hint)), `${t.fg("border", "╰─")}${rule}${t.fg("border", "─╯")}`];
  }
}

export default function cciExtension(pi: ExtensionAPI): void {
  const controller = new CciController({
    daemonUrl: process.env.CCI_DAEMON_URL || DEFAULT_DAEMON_URL,
    sendMessage: (message, options) => pi.sendMessage(message, options),
  });
  pi.registerMessageRenderer<CciMessageDetails>("cci", renderCciMessage);
  pi.on("session_start", (_event, ctx) => controller.onSessionStart(ctx));
  pi.on("tool_result", (event) => controller.onToolResult(event));
  pi.on("session_shutdown", () => controller.onSessionShutdown());
  const openOverlay = async (tab: OverlayTab, args: string, ctx: ExtensionContext): Promise<void> => {
    if (ctx.mode !== "tui") return;
    const driveFilter = args.trim().split(/\s+/)[0] || undefined;
    await ctx.ui.custom<void>(
      (tui, theme, _kb, done) => new CciOverlayComponent({ controller, tui, theme, cwd: ctx.cwd, tab, driveFilter, done: () => done(undefined) }),
      { overlay: true, overlayOptions: { width: "92%", minWidth: 60, maxHeight: "86%", anchor: "center" } },
    );
  };
  pi.registerCommand("inbox", { description: "Open cci inbox (open asks and recent records)", handler: (args, ctx) => openOverlay("inbox", args, ctx) });
  pi.registerCommand("drives", { description: "Open cci drives digest", handler: (args, ctx) => openOverlay("drives", args, ctx) });
}
