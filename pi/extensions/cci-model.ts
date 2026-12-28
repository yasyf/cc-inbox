export type CciKindColor = "accent" | "error" | "warning" | "success" | "muted" | "dim";
export type CloseHow = "answer" | "go" | "withdraw" | "lift" | "fix-live" | "done" | "unblock";

export interface CciRecord {
  seq: number;
  kind: string;
  sender: string;
  drive?: string;
  clock?: string;
  to: string[];
  re?: number;
  resolves: number[];
  topic?: string;
  badges: string[];
  text: string;
  hasMore: boolean;
  body?: string;
  closed?: boolean;
  session?: string;
}

export type CciSessionIdentity = { sessionId?: string; drive?: string; lane?: string };
export type CciCounts = { openAsks: number; unread: number };
export type CciMessageDetails = { record?: CciRecord };
export type CciTheme = {
  fg(color: CciKindColor | "text" | "customMessageLabel" | "customMessageText", text: string): string;
  bold(text: string): string;
};

export const OPENERS: Readonly<Record<string, readonly CloseHow[]>> = {
  ask: ["answer", "go", "withdraw"], decide: ["answer", "go", "withdraw"],
  hold: ["lift"], incident: ["fix-live", "done"], blocker: ["withdraw", "answer", "done"],
  blocked: ["unblock"], defect: ["fix-live", "done"], disconnect: ["withdraw"],
};

const KIND_GROUPS: ReadonlyArray<readonly [CciKindColor, ReadonlySet<string>]> = [
  ["warning", new Set(["ask", "decide", "urgent"])],
  ["error", new Set(["blocker", "blocked", "hold", "incident", "defect", "fail", "red", "ejected", "refuse", "disconnect"])],
  ["success", new Set(["go", "answer", "done", "landed", "fix-live", "lift", "unblock", "ready", "recovered", "release", "applied"])],
  ["muted", new Set(["note", "state", "claim", "report", "matrix", "head", "review", "github", "peer", "withdraw", "stand-down", "stopped"])],
];

const INLINE_BODY_MAX = 2000;
const COLLAPSED_PREVIEW_LINES = 2;

export const isOpenerKind = (kind: string): boolean => Object.prototype.hasOwnProperty.call(OPENERS, kind.toLowerCase());
export const allowedCloseHows = (kind: string): readonly CloseHow[] => OPENERS[kind.toLowerCase()] ?? ["withdraw"];
export const defaultCloseHow = (kind: string): CloseHow => allowedCloseHows(kind)[0];
export const kindClosesOpener = (closer: string, opener: string): boolean =>
  Boolean(OPENERS[opener.toLowerCase()]?.includes(closer.toLowerCase() as CloseHow));

export function cciKindColor(kind: string): CciKindColor {
  const k = kind.toLowerCase();
  for (const [color, set] of KIND_GROUPS) if (set.has(k)) return color;
  return "accent";
}

const str = (v: unknown): string | undefined => (typeof v === "string" && v ? v : undefined);
const strs = (v: unknown): string[] => (Array.isArray(v) ? v.filter((x): x is string => typeof x === "string" && x.length > 0) : []);

function collectBadges(o: Record<string, unknown>): string[] {
  const badges: string[] = [];
  const refs = o.refs as Record<string, unknown> | undefined;
  if (refs && typeof refs === "object") {
    for (const pr of Array.isArray(refs.prs) ? refs.prs : []) {
      if (typeof pr === "number" && pr > 0) badges.push(`#${pr}`);
      else if (typeof pr === "string" && pr) badges.push(pr.includes("#") ? pr : `#${pr}`);
    }
    for (const [key, prefix] of [["stacks", "stack"], ["targets", "target"], ["builds", "build"]] as const) {
      for (const v of strs(refs[key])) badges.push(`${prefix}:${v}`);
    }
    if (str(refs.ccn)) badges.push(`ccn:${refs.ccn}`);
  }
  const fields = o.fields as Record<string, unknown> | undefined;
  if (fields && typeof fields === "object") {
    if (str(fields.outcome)) badges.push(`outcome:${fields.outcome}`);
    const attrs = fields.attrs as Record<string, unknown> | undefined;
    if (attrs && typeof attrs === "object") {
      for (const [k, v] of Object.entries(attrs)) if (str(v)) badges.push(`${k}:${v}`);
    }
  }
  return badges;
}

export function parseJsonRecord(raw: unknown): CciRecord | undefined {
  if (!raw || typeof raw !== "object") return undefined;
  const o = raw as Record<string, unknown>;
  if (typeof o.seq !== "number" || !Number.isInteger(o.seq) || o.seq <= 0 || !str(o.kind)) return undefined;
  const resolves: number[] = [];
  for (const s of [o.resolves, ...(Array.isArray(o.also_resolves) ? o.also_resolves : [])]) {
    if (typeof s === "number" && Number.isInteger(s) && s > 0 && !resolves.includes(s)) resolves.push(s);
  }
  const d = str(o.at) ? new Date(o.at as string) : undefined;
  const clock = d && !Number.isNaN(d.getTime()) ? d.toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit" }) : undefined;
  const body = o.body == null ? undefined : typeof o.body === "string" ? o.body : JSON.stringify(o.body, null, 2);
  const refs = o.refs as Record<string, unknown> | undefined;
  return {
    seq: o.seq,
    kind: (o.kind as string).toLowerCase(),
    sender: str(o.stem) ?? str(o.lane) ?? "?",
    drive: str(o.drive),
    clock,
    to: strs(o.to),
    re: typeof o.re === "number" && o.re > 0 ? o.re : undefined,
    resolves,
    topic: str(o.topic),
    badges: collectBadges(o),
    text: typeof o.text === "string" ? o.text : "",
    hasMore: Boolean(body || (refs && str(refs.path))),
    body,
    closed: o.status === "closed",
    session: str(o.session),
  };
}

export function isSelfAuthored(record: CciRecord, identity: CciSessionIdentity): boolean {
  if (identity.sessionId && record.session) return record.session === identity.sessionId;
  return Boolean(identity.lane && record.sender === identity.lane && (!identity.drive || !record.drive || record.drive === identity.drive));
}

function buildPostArgs(record: CciRecord, kind: string, text: string, identity: CciSessionIdentity, resolve: boolean): string[] {
  const args = ["post", "--kind", kind, "--re", String(record.seq)];
  if (resolve && isOpenerKind(record.kind)) args.push("--resolves", String(record.seq));
  if (identity.lane) args.push("--lane", identity.lane);
  if (!identity.drive && record.drive) args.push("--drive", record.drive);
  args.push("--text", text);
  return args;
}

export const buildReplyCliArgs = (
  record: CciRecord,
  text: string,
  identity: CciSessionIdentity,
  opts?: { kind?: string; resolves?: boolean },
): string[] => buildPostArgs(record, opts?.kind ?? (record.kind === "ask" || record.kind === "decide" ? "answer" : "note"), text, identity, Boolean(opts?.resolves));

export const buildCloseCliArgs = (record: CciRecord, how: CloseHow, text: string, identity: CciSessionIdentity): string[] =>
  buildPostArgs(record, how, text, identity, true);

export function extractPostedClosures(command: string): number[] {
  if (!/\bcci\s+post\b/.test(command)) return [];
  const out: number[] = [];
  for (const m of command.matchAll(/--(?:also-)?resolves(?:=|\s+)#?(\d+)/g)) {
    const seq = Number.parseInt(m[1], 10);
    if (seq > 0 && !out.includes(seq)) out.push(seq);
  }
  return out;
}

export const isCciBindingCommand = (command: string): boolean => /\bcci\s+(?:drive\s+use|announce|subscribe)\b/.test(command);

export class CciInboxStore {
  private readonly records = new Map<number, CciRecord>();
  private readonly unread = new Set<number>();
  private readonly closed = new Set<number>();
  private readonly delivered = new Set<number>();
  private identityValue: CciSessionIdentity;
  private maxSeq = 0;

  constructor(identity: CciSessionIdentity = {}) { this.identityValue = { ...identity }; }

  get identity(): CciSessionIdentity { return this.identityValue; }
  get lastSeq(): number { return this.maxSeq; }
  setIdentity(identity: CciSessionIdentity): void { this.identityValue = { ...identity }; }
  isClosed(seq: number): boolean { return this.closed.has(seq); }
  isUnread(seq: number): boolean { return this.unread.has(seq); }
  hasDelivered(seq: number): boolean { return this.delivered.has(seq); }
  markDelivered(seq: number): void { this.delivered.add(seq); }
  markRead(seq: number): void { this.unread.delete(seq); }
  markAllRead(): void { this.unread.clear(); }

  markClosed(seq: number): void {
    this.closed.add(seq);
    this.unread.delete(seq);
    const existing = this.records.get(seq);
    if (existing) existing.closed = true;
  }

  upsert(record: CciRecord, opts?: { markUnread?: boolean; delivered?: boolean }): boolean {
    const prev = this.records.get(record.seq);
    const body = record.body ?? prev?.body;
    const merged: CciRecord = { ...record, body, hasMore: record.hasMore || Boolean(body), closed: Boolean(record.closed || prev?.closed || this.closed.has(record.seq)) };
    this.records.set(merged.seq, merged);
    if (merged.seq > this.maxSeq) this.maxSeq = merged.seq;
    if (opts?.delivered) this.delivered.add(merged.seq);
    if (merged.closed) this.markClosed(merged.seq);
    for (const seq of merged.resolves) this.markClosed(seq);
    const reTarget = merged.re ? this.records.get(merged.re) : undefined;
    if (reTarget && kindClosesOpener(merged.kind, reTarget.kind)) this.markClosed(reTarget.seq);
    if (isOpenerKind(merged.kind) && !this.closed.has(merged.seq)) {
      for (const other of this.records.values()) {
        if (other.resolves.includes(merged.seq) || (other.re === merged.seq && kindClosesOpener(other.kind, merged.kind))) {
          this.markClosed(merged.seq);
          break;
        }
      }
    }
    if (!prev && opts?.markUnread && !isSelfAuthored(merged, this.identityValue) && !this.closed.has(merged.seq)) this.unread.add(merged.seq);
    return !prev;
  }

  list(drive?: string): { openAsks: CciRecord[]; recent: CciRecord[] } {
    const openAsks: CciRecord[] = [];
    const recent: CciRecord[] = [];
    for (const r of [...this.records.values()].filter((x) => !drive || x.drive === drive).sort((a, b) => b.seq - a.seq)) {
      (isOpenerKind(r.kind) && !this.closed.has(r.seq) ? openAsks : recent).push(r);
    }
    openAsks.sort((a, b) => (a.kind === "ask" || a.kind === "decide" ? 0 : 1) - (b.kind === "ask" || b.kind === "decide" ? 0 : 1) || b.seq - a.seq);
    return { openAsks, recent };
  }

  counts(): CciCounts {
    let openAsks = 0;
    for (const r of this.records.values()) if ((r.kind === "ask" || r.kind === "decide") && !this.closed.has(r.seq)) openAsks += 1;
    return { openAsks, unread: this.unread.size };
  }
}

export function formatRecordForModel(record: CciRecord): string {
  const parts = [
    `#${record.seq}`, record.kind.toUpperCase(), record.sender,
    ...(record.to.length > 0 ? [`-> ${record.to.join(",")}`] : []),
    ...(record.drive ? [`@${record.drive}`] : []),
    ...(record.re ? [`re #${record.re}`] : []),
    ...(record.topic ? [`[${record.topic}]`] : []),
    ...record.badges,
  ];
  const head = `[cci ${parts.join(" ")}] ${record.text}`.trim();
  if (!record.body) return record.hasMore ? `${head}\n(+ run cci show ${record.seq} for full body)` : head;
  if (record.body.length <= INLINE_BODY_MAX) return `${head}\n${record.body}`;
  return `${head}\n${record.body.slice(0, INLINE_BODY_MAX)}…\n(+ run cci show ${record.seq} for full body)`;
}

export function formatCciStatus(counts: CciCounts, theme: CciTheme): string | undefined {
  const parts: string[] = [];
  if (counts.openAsks > 0) parts.push(theme.bold(theme.fg("warning", `${counts.openAsks} ${counts.openAsks === 1 ? "ask" : "asks"}`)));
  if (counts.unread > 0) parts.push(theme.fg("accent", `${counts.unread} unread`));
  return parts.length === 0 ? undefined : `${theme.fg("muted", "cci:")} ${parts.join(theme.fg("dim", " · "))}`;
}

export function formatCciMessageLines(
  details: CciMessageDetails | undefined, fallbackText: string, expanded: boolean, expandHint: string, theme: CciTheme,
): string[] {
  const rec = details?.record;
  if (!rec) return [`${theme.fg("customMessageLabel", theme.bold("cci"))} ${theme.fg("customMessageText", fallbackText.trim())}`];
  const header = [
    theme.fg("customMessageLabel", theme.bold("cci")), theme.fg("dim", `#${rec.seq}`),
    theme.bold(theme.fg(cciKindColor(rec.kind), rec.kind.toUpperCase())), theme.fg("text", rec.sender),
    ...(rec.to.length > 0 ? [theme.fg("muted", `-> ${rec.to.join(",")}`)] : []),
    ...(rec.drive ? [theme.fg("dim", `@${rec.drive}`)] : []),
    ...(rec.re ? [theme.fg("dim", `re #${rec.re}`)] : []),
    ...(rec.closed ? [theme.fg("muted", "[closed]")] : []),
    ...(rec.clock ? [theme.fg("dim", rec.clock)] : []),
  ];
  const meta = [...(rec.topic ? [theme.fg("accent", `[${rec.topic}]`)] : []), ...rec.badges.map((b) => theme.fg("muted", b))];
  const lines = [header.join(" ")];
  const lead = meta.length > 0 ? `${meta.join(" ")} ` : "";
  if (rec.text) lines.push(`${lead}${theme.fg("customMessageText", rec.text)}`);
  else if (meta.length > 0) lines.push(meta.join(" "));
  if (rec.body) {
    const bodyLines = rec.body.split("\n");
    const visible = expanded || bodyLines.length <= COLLAPSED_PREVIEW_LINES ? bodyLines : bodyLines.slice(0, COLLAPSED_PREVIEW_LINES);
    for (const l of visible) lines.push(theme.fg("muted", l));
    if (visible.length < bodyLines.length) lines.push(theme.fg("dim", `… +${bodyLines.length - visible.length} lines (${expandHint})`));
  } else if (rec.hasMore) {
    lines.push(theme.fg("dim", `+ cci show ${rec.seq}`));
  }
  return lines;
}
