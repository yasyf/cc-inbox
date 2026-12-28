import { execFile } from "node:child_process";
import {
  CciInboxStore,
  extractPostedClosures,
  formatCciStatus,
  formatRecordForModel,
  isCciBindingCommand,
  isSelfAuthored,
  parseJsonRecord,
  type CciMessageDetails,
  type CciRecord,
  type CciSessionIdentity,
  type CciTheme,
} from "./cci-model.ts";

export const DEFAULT_DAEMON_URL = "http://127.0.0.1:7377";

export type CciDriveInfo = { drive: string; records: number };

export type CciBranchEntry = {
  type: string;
  customType?: string;
  details?: unknown;
  data?: unknown;
};

export interface CciControllerContext {
  hasUI: boolean;
  sessionManager: { getSessionId(): string; getBranch(): ReadonlyArray<CciBranchEntry> };
  ui: { readonly theme: CciTheme; setStatus(key: string, text: string | undefined): void };
}

export interface CciControllerDeps {
  daemonUrl?: string;
  sendMessage(
    message: { customType: "cci"; content: string; display: true; details: CciMessageDetails },
    options: { deliverAs: "followUp"; triggerTurn: true },
  ): void;
  appendEntry?(customType: string, data?: unknown): void;
  reconnectMs?: number;
}

function apiUrl(base: string, path: string, params: Record<string, string | undefined> = {}) {
  const url = new URL(path, base);
  for (const [k, v] of Object.entries(params)) if (v) url.searchParams.set(k, v);
  return url.toString();
}

export function buildStreamUrl(daemonUrl: string, id: CciSessionIdentity, since?: number): string {
  const bound = Boolean(id.drive && id.lane);
  return apiUrl(daemonUrl, "/v1/stream", {
    peer: id.sessionId,
    drive: bound ? id.drive : undefined,
    to: bound ? id.lane : undefined,
    since: since !== undefined ? String(since) : undefined,
  });
}

async function fetchJson<T>(
  base: string,
  path: string,
  params?: Record<string, string | undefined>,
): Promise<T | undefined> {
  try {
    const res = await fetch(apiUrl(base, path, params), { signal: AbortSignal.timeout(2500) });
    return res.ok ? ((await res.json()) as T) : undefined;
  } catch {
    return undefined;
  }
}

export async function fetchPeerIdentity(
  daemonUrl: string,
  sessionId: string,
): Promise<CciSessionIdentity | undefined> {
  const views = await fetchJson<Array<Record<string, unknown>>>(daemonUrl, "/v1/peers", {
    session: sessionId,
    all: "1",
  });
  if (!Array.isArray(views)) return undefined;
  const m = views.find((v) => v.session === sessionId && !v.agent);
  if (!m) return { sessionId };
  return {
    sessionId,
    drive: typeof m.drive === "string" && m.drive ? m.drive : undefined,
    lane: typeof m.lane === "string" && m.lane ? m.lane : m.root === true ? "root" : undefined,
  };
}

export async function fetchPeerRecords(daemonUrl: string, sessionId: string): Promise<CciRecord[]> {
  const raw = await fetchJson<unknown[]>(daemonUrl, "/v1/records", { peer: sessionId });
  return Array.isArray(raw)
    ? raw.map(parseJsonRecord).filter((r): r is CciRecord => r !== undefined)
    : [];
}

export async function fetchDrives(daemonUrl: string): Promise<CciDriveInfo[]> {
  const raw = await fetchJson<Array<{ drive?: unknown; records?: unknown }>>(
    daemonUrl,
    "/v1/drives",
  );
  if (!Array.isArray(raw)) return [];
  return raw.flatMap((d) =>
    typeof d.drive === "string" && d.drive
      ? [{ drive: d.drive, records: typeof d.records === "number" ? d.records : 0 }]
      : [],
  );
}

export class CciController {
  readonly daemonUrl: string;
  store = new CciInboxStore();
  private readonly deps: CciControllerDeps;
  private readonly baseRetryMs: number;
  private ctx?: CciControllerContext;
  private since: number | undefined;
  private abort?: AbortController;
  private retryTimer?: ReturnType<typeof setTimeout>;
  private retryDelayMs: number;
  private generation = 0;
  private stopped = true;

  constructor(deps: CciControllerDeps) {
    this.deps = deps;
    this.daemonUrl = deps.daemonUrl ?? DEFAULT_DAEMON_URL;
    this.baseRetryMs = deps.reconnectMs ?? 250;
    this.retryDelayMs = this.baseRetryMs;
  }

  run(args: string[], cwd: string): Promise<{ ok: boolean; stdout: string; stderr: string }> {
    const sid = this.store.identity.sessionId;
    const env = sid ? { ...process.env, PI_SESSION_ID: sid } : process.env;
    const opts = { cwd, env, timeout: 15000, maxBuffer: 4 * 1024 * 1024 };
    return new Promise((resolve) =>
      execFile("cci", args, opts, (e, out, err) =>
        resolve({ ok: !e, stdout: String(out ?? ""), stderr: String(err || e?.message || "") }),
      ),
    );
  }

  notifyChange(): void {
    if (this.ctx?.hasUI) {
      this.ctx.ui.setStatus("cci", formatCciStatus(this.store.counts(), this.ctx.ui.theme));
    }
  }

  onSessionStart(ctx: CciControllerContext): void {
    this.stopStream();
    this.ctx = ctx;
    const sessionId = ctx.sessionManager.getSessionId();
    this.store = new CciInboxStore({ sessionId });
    this.since = undefined;
    for (const entry of ctx.sessionManager.getBranch()) {
      if (entry.type === "custom_message" && entry.customType === "cci") {
        const rec = (entry.details as CciMessageDetails | undefined)?.record;
        if (rec) {
          this.store.upsert(rec, { delivered: true });
          this.advanceCursor(rec.seq);
        }
      } else if (entry.type === "custom" && entry.customType === "cci-cursor") {
        const seq = (entry.data as { seq?: unknown } | undefined)?.seq;
        if (typeof seq === "number" && Number.isInteger(seq) && seq >= 0) this.advanceCursor(seq);
      }
    }
    this.notifyChange();
    if (!sessionId) return;
    this.stopped = false;
    this.retryDelayMs = this.baseRetryMs;
    void this.connect();
  }

  onToolResult(event: {
    toolName: string;
    isError: boolean;
    input: Record<string, unknown>;
  }): void {
    if (event.toolName !== "bash" || event.isError || typeof event.input.command !== "string") {
      return;
    }
    const closures = extractPostedClosures(event.input.command);
    for (const seq of closures) this.store.markClosed(seq);
    if (closures.length > 0) this.notifyChange();
    if (isCciBindingCommand(event.input.command)) void this.rebind();
  }

  onSessionShutdown(): void {
    this.stopStream();
    if (this.ctx?.hasUI) this.ctx.ui.setStatus("cci", undefined);
    this.ctx = undefined;
  }

  private stopStream(): void {
    this.stopped = true;
    this.generation += 1;
    this.clearHandles();
  }

  private clearHandles(): void {
    if (this.retryTimer) clearTimeout(this.retryTimer);
    this.retryTimer = undefined;
    this.abort?.abort();
    this.abort = undefined;
  }

  private advanceCursor(seq: number, persist = false): void {
    if (this.since !== undefined && seq <= this.since) return;
    this.since = seq;
    if (persist) this.deps.appendEntry?.("cci-cursor", { seq });
  }

  private async rebind(): Promise<void> {
    const sid = this.store.identity.sessionId;
    if (this.stopped || !sid) return;
    const id = await fetchPeerIdentity(this.daemonUrl, sid);
    if (this.stopped || !id) return;
    const prev = this.store.identity;
    if (id.drive === prev.drive && id.lane === prev.lane && this.abort) return;
    this.retryDelayMs = this.baseRetryMs;
    void this.connect(id);
  }

  private async connect(resolved?: CciSessionIdentity): Promise<void> {
    const sid = this.store.identity.sessionId;
    if (this.stopped || !sid) return;
    const gen = ++this.generation;
    this.clearHandles();
    const ac = new AbortController();
    this.abort = ac;
    try {
      const id = resolved ?? (await fetchPeerIdentity(this.daemonUrl, sid));
      if (this.stopped || gen !== this.generation) return;
      if (!id) return this.scheduleReconnect(gen);
      this.store.identity = id;
      this.notifyChange();
      const res = await fetch(buildStreamUrl(this.daemonUrl, id, this.since), {
        signal: ac.signal,
        headers: { Accept: "text/event-stream", "Cache-Control": "no-cache" },
      });
      if (this.stopped || gen !== this.generation) return void res.body?.cancel();
      if (!res.ok || !res.body) {
        void res.body?.cancel();
        return this.scheduleReconnect(gen);
      }
      this.retryDelayMs = this.baseRetryMs;
      if (this.since === undefined) {
        const head = Number.parseInt(res.headers.get("x-cci-head") ?? "", 10);
        if (Number.isInteger(head) && head >= 0) this.advanceCursor(head, true);
      }
      await this.readStream(res.body, gen);
    } catch {}
    this.scheduleReconnect(gen);
  }

  private async readStream(body: NonNullable<Response["body"]>, gen: number): Promise<void> {
    const reader = body.getReader();
    const decoder = new TextDecoder();
    let buf = "";
    let eventName = "";
    let data: string[] = [];
    for (;;) {
      const { done, value } = await reader.read();
      if (done || this.stopped || gen !== this.generation) break;
      buf += decoder.decode(value, { stream: true });
      const lines = buf.split("\n");
      buf = lines.pop() ?? "";
      for (const raw of lines) {
        const line = raw.replace(/\r$/, "");
        if (line === "") {
          if (data.length > 0 && (!eventName || eventName === "record")) {
            try {
              const rec = parseJsonRecord(JSON.parse(data.join("\n")));
              if (rec) this.handleIncoming(rec);
            } catch {}
          }
          eventName = "";
          data = [];
        } else if (line.startsWith("event:")) eventName = line.slice(6).trim();
        else if (line.startsWith("data:")) data.push(line.slice(5).trimStart());
      }
    }
  }

  private scheduleReconnect(gen: number): void {
    if (this.stopped || gen !== this.generation || this.retryTimer) return;
    this.abort = undefined;
    const delay = this.retryDelayMs;
    this.retryDelayMs = Math.min(delay * 2, 5000);
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      if (!this.stopped && gen === this.generation) void this.connect();
    }, delay).unref();
  }

  private handleIncoming(record: CciRecord): void {
    this.advanceCursor(record.seq);
    const deliver =
      !isSelfAuthored(record, this.store.identity) && !this.store.delivered.has(record.seq);
    this.store.upsert(record, { markUnread: true, delivered: deliver });
    this.notifyChange();
    if (!deliver) return;
    this.deps.sendMessage(
      {
        customType: "cci",
        content: formatRecordForModel(record),
        display: true,
        details: { record },
      },
      { deliverAs: "followUp", triggerTurn: true },
    );
  }
}
