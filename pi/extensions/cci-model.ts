export type CciKindColor = "accent" | "error" | "warning" | "success" | "muted" | "dim";

export interface CciRecord {
  seq: number;
  kind: string;
  sender: string;
  drive?: string;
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
type CciFg = CciKindColor | "text" | "customMessageLabel" | "customMessageText";
export type CciTheme = { fg(color: CciFg, text: string): string; bold(text: string): string };

export const OPENERS: Readonly<Record<string, readonly string[]>> = {
  ask: ["answer", "go", "withdraw"],
  decide: ["answer", "go", "withdraw"],
  hold: ["lift"],
  incident: ["fix-live", "done"],
  blocker: ["withdraw", "answer", "done"],
  blocked: ["unblock"],
  defect: ["fix-live", "done"],
  disconnect: ["withdraw"],
};

const KIND_COLORS: ReadonlyArray<readonly [CciKindColor, string]> = [
  ["warning", " ask decide urgent "],
  ["error", " blocker blocked hold incident defect fail red ejected refuse disconnect "],
  ["success", " go answer done landed fix-live lift unblock ready recovered release applied "],
  ["muted", " note state claim report matrix head review github peer withdraw stand-down stopped "],
];

const INLINE_BODY_MAX = 2000;
const COLLAPSED_PREVIEW_LINES = 2;

export const isOpenerKind = (kind: string): boolean => Object.hasOwn(OPENERS, kind.toLowerCase());
export const allowedCloseHows = (kind: string): readonly string[] =>
  OPENERS[kind.toLowerCase()] ?? ["withdraw"];
export const kindClosesOpener = (closer: string, opener: string): boolean =>
  Boolean(OPENERS[opener.toLowerCase()]?.includes(closer.toLowerCase()));

export function cciKindColor(kind: string): CciKindColor {
  const token = ` ${kind.toLowerCase()} `;
  for (const [color, list] of KIND_COLORS) if (list.includes(token)) return color;
  return "accent";
}

const str = (v: unknown): string | undefined => (typeof v === "string" && v ? v : undefined);
const posInt = (v: unknown): v is number => typeof v === "number" && Number.isInteger(v) && v > 0;
const obj = (v: unknown): Record<string, unknown> | undefined =>
  v && typeof v === "object" ? (v as Record<string, unknown>) : undefined;
const strs = (v: unknown): string[] =>
  Array.isArray(v) ? v.filter((x): x is string => typeof x === "string" && x.length > 0) : [];

function collectBadges(o: Record<string, unknown>): string[] {
  const out: string[] = [];
  const refs = obj(o.refs);
  for (const pr of Array.isArray(refs?.prs) ? refs.prs : []) {
    if (posInt(pr)) out.push(`#${pr}`);
    else if (str(pr)) out.push(String(pr).includes("#") ? String(pr) : `#${pr}`);
  }
  for (const k of ["stacks", "targets", "builds"] as const) {
    for (const v of strs(refs?.[k])) out.push(`${k.slice(0, -1)}:${v}`);
  }
  if (str(refs?.ccn)) out.push(`ccn:${refs?.ccn}`);
  const fields = obj(o.fields);
  if (str(fields?.outcome)) out.push(`outcome:${fields?.outcome}`);
  for (const [k, v] of Object.entries(obj(fields?.attrs) ?? {})) {
    if (str(v)) out.push(`${k}:${v}`);
  }
  return out;
}

export function parseJsonRecord(raw: unknown): CciRecord | undefined {
  const o = obj(raw);
  const kind = o ? str(o.kind) : undefined;
  if (!o || !posInt(o.seq) || !kind) return undefined;
  const also = Array.isArray(o.also_resolves) ? o.also_resolves : [];
  const resolves = [...new Set([o.resolves, ...also].filter(posInt))];
  const body =
    o.body == null
      ? undefined
      : typeof o.body === "string"
        ? o.body
        : JSON.stringify(o.body, null, 2);
  return {
    seq: o.seq,
    kind: kind.toLowerCase(),
    sender: str(o.stem) ?? str(o.lane) ?? "?",
    drive: str(o.drive),
    to: strs(o.to),
    re: posInt(o.re) ? o.re : undefined,
    resolves,
    topic: str(o.topic),
    badges: collectBadges(o),
    text: typeof o.text === "string" ? o.text : "",
    hasMore: Boolean(body || str(obj(o.refs)?.path)),
    body,
    closed: o.status === "closed",
    session: str(o.session),
  };
}

export function isSelfAuthored(record: CciRecord, identity: CciSessionIdentity): boolean {
  if (identity.sessionId && record.session) return record.session === identity.sessionId;
  return Boolean(
    identity.lane &&
    record.sender === identity.lane &&
    (!identity.drive || !record.drive || record.drive === identity.drive),
  );
}

export function isAddressedTo(record: CciRecord, id: CciSessionIdentity): boolean {
  if (isSelfAuthored(record, id)) return false;
  const sid = id.sessionId;
  const isPeer = (t: string) =>
    t === `peer:${sid}` || (t.startsWith("peer:") && t.endsWith(`/${sid}`));
  if (sid && record.to.some(isPeer)) return true;
  if (!id.drive || !id.lane) return false;
  if (record.to.includes(`${id.lane}@${id.drive}`)) return true;
  return record.drive === id.drive && (record.to.includes(id.lane) || record.to.includes("all"));
}

export function buildPostArgs(
  record: CciRecord,
  kind: string,
  text: string,
  id: CciSessionIdentity,
  resolve = false,
): string[] {
  const args = ["post", "--kind", kind, "--re", String(record.seq)];
  if (resolve && isOpenerKind(record.kind)) args.push("--resolves", String(record.seq));
  if (id.lane) args.push("--lane", id.lane);
  if (!id.drive && record.drive) args.push("--drive", record.drive);
  args.push("--text", text);
  return args;
}

export function extractPostedClosures(command: string): number[] {
  if (!/\bcci\s+post\b/.test(command)) return [];
  const out: number[] = [];
  for (const m of command.matchAll(/--(?:also-)?resolves(?:=|\s+)#?(\d+)/g)) {
    const seq = Number.parseInt(m[1], 10);
    if (seq > 0 && !out.includes(seq)) out.push(seq);
  }
  return out;
}

export const isCciBindingCommand = (command: string): boolean =>
  /\bcci\s+(?:drive\s+use|announce|subscribe)\b/.test(command);

export class CciInboxStore {
  private readonly records = new Map<number, CciRecord>();
  readonly unread = new Set<number>();
  readonly closed = new Set<number>();
  readonly delivered = new Set<number>();
  identity: CciSessionIdentity;

  constructor(identity: CciSessionIdentity = {}) {
    this.identity = { ...identity };
  }

  markClosed(seq: number): void {
    this.closed.add(seq);
    this.unread.delete(seq);
  }

  upsert(record: CciRecord, opts?: { markUnread?: boolean; delivered?: boolean }): void {
    const prev = this.records.get(record.seq);
    const body = record.body ?? prev?.body;
    const merged: CciRecord = { ...record, body, hasMore: record.hasMore || Boolean(body) };
    this.records.set(merged.seq, merged);
    if (opts?.delivered) this.delivered.add(merged.seq);
    if (record.closed || prev?.closed) this.markClosed(merged.seq);
    for (const seq of merged.resolves) this.markClosed(seq);
    const reTarget = merged.re ? this.records.get(merged.re) : undefined;
    if (reTarget && kindClosesOpener(merged.kind, reTarget.kind)) this.markClosed(reTarget.seq);
    const hasCloser = [...this.records.values()].some(
      (o) => o.re === merged.seq && kindClosesOpener(o.kind, merged.kind),
    );
    if (isOpenerKind(merged.kind) && !this.closed.has(merged.seq) && hasCloser) {
      this.markClosed(merged.seq);
    }
    if (
      !prev &&
      opts?.markUnread &&
      !isSelfAuthored(merged, this.identity) &&
      !this.closed.has(merged.seq)
    ) {
      this.unread.add(merged.seq);
    }
  }

  list(drive?: string): { openAsks: CciRecord[]; recent: CciRecord[] } {
    const openAsks: CciRecord[] = [];
    const recent: CciRecord[] = [];
    for (const r of [...this.records.values()].sort((a, b) => b.seq - a.seq)) {
      if (drive && r.drive !== drive) continue;
      (isOpenerKind(r.kind) && !this.closed.has(r.seq) ? openAsks : recent).push(r);
    }
    const pri = (r: CciRecord) => (r.kind === "ask" || r.kind === "decide" ? 0 : 1);
    openAsks.sort((a, b) => pri(a) - pri(b) || b.seq - a.seq);
    return { openAsks, recent };
  }

  counts(): CciCounts {
    let openAsks = 0;
    for (const r of this.records.values()) {
      if (this.closed.has(r.seq) || (r.kind !== "ask" && r.kind !== "decide")) continue;
      if (
        !isSelfAuthored(r, this.identity) &&
        (this.delivered.has(r.seq) || isAddressedTo(r, this.identity))
      ) {
        openAsks += 1;
      }
    }
    return { openAsks, unread: this.unread.size };
  }
}

export const plainRecordHead = (r: CciRecord): string[] => [
  `#${r.seq}`,
  r.kind.toUpperCase(),
  r.sender,
  ...(r.to.length > 0 ? [`-> ${r.to.join(",")}`] : []),
];

export function formatRecordForModel(record: CciRecord): string {
  const parts = [
    ...plainRecordHead(record),
    ...(record.drive ? [`@${record.drive}`] : []),
    ...(record.re ? [`re #${record.re}`] : []),
    ...(record.topic ? [`[${record.topic}]`] : []),
    ...record.badges,
  ];
  const head = `[cci ${parts.join(" ")}] ${record.text}`.trim();
  const more = `\n(+ run cci show ${record.seq} for full body)`;
  if (!record.body) return record.hasMore ? `${head}${more}` : head;
  return record.body.length <= INLINE_BODY_MAX
    ? `${head}\n${record.body}`
    : `${head}\n${record.body.slice(0, INLINE_BODY_MAX)}…${more}`;
}

export function formatCciStatus(counts: CciCounts, theme: CciTheme): string | undefined {
  const parts: string[] = [];
  if (counts.openAsks > 0) {
    const label = `${counts.openAsks} ${counts.openAsks === 1 ? "ask" : "asks"}`;
    parts.push(theme.bold(theme.fg("warning", label)));
  }
  if (counts.unread > 0) parts.push(theme.fg("accent", `${counts.unread} unread`));
  return parts.length
    ? `${theme.fg("muted", "cci:")} ${parts.join(theme.fg("dim", " · "))}`
    : undefined;
}

export function formatRecordHead(rec: CciRecord, theme: CciTheme): string[] {
  return [
    theme.fg("dim", `#${rec.seq}`),
    theme.bold(theme.fg(cciKindColor(rec.kind), rec.kind.toUpperCase())),
    theme.fg("text", rec.sender),
    ...(rec.to.length > 0 ? [theme.fg("muted", `-> ${rec.to.join(",")}`)] : []),
  ];
}

export function formatCciMessageLines(
  details: CciMessageDetails | undefined,
  fallbackText: string,
  expanded: boolean,
  expandHint: string,
  theme: CciTheme,
): string[] {
  const rec = details?.record;
  const label = theme.fg("customMessageLabel", theme.bold("cci"));
  if (!rec) return [`${label} ${theme.fg("customMessageText", fallbackText.trim())}`];
  const header = [
    label,
    ...formatRecordHead(rec, theme),
    ...(rec.drive ? [theme.fg("dim", `@${rec.drive}`)] : []),
    ...(rec.re ? [theme.fg("dim", `re #${rec.re}`)] : []),
    ...(rec.closed ? [theme.fg("muted", "[closed]")] : []),
  ];
  const meta = [
    ...(rec.topic ? [theme.fg("accent", `[${rec.topic}]`)] : []),
    ...rec.badges.map((b) => theme.fg("muted", b)),
  ];
  const lines = [header.join(" ")];
  const lead = meta.length > 0 ? `${meta.join(" ")} ` : "";
  if (rec.text) lines.push(`${lead}${theme.fg("customMessageText", rec.text)}`);
  else if (meta.length > 0) lines.push(meta.join(" "));
  if (rec.body) {
    const bodyLines = rec.body.split("\n");
    const visible = expanded ? bodyLines : bodyLines.slice(0, COLLAPSED_PREVIEW_LINES);
    for (const l of visible) lines.push(theme.fg("muted", l));
    if (visible.length < bodyLines.length) {
      lines.push(theme.fg("dim", `… +${bodyLines.length - visible.length} lines (${expandHint})`));
    }
  } else if (rec.hasMore) {
    lines.push(theme.fg("dim", `+ cci show ${rec.seq}`));
  }
  return lines;
}
