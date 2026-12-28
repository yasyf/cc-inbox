import { execFile } from "node:child_process";
import * as http from "node:http";
import * as https from "node:https";
import {
  CciInboxStore, extractPostedClosures, formatCciStatus, formatRecordForModel,
  isCciBindingCommand, isSelfAuthored, parseJsonRecord,
  type CciMessageDetails, type CciRecord, type CciSessionIdentity, type CciTheme,
} from "./cci-model.ts";

export const DEFAULT_DAEMON_URL = "http://127.0.0.1:7377";

export type CciDriveInfo = { drive: string; records: number };
export type CciExecResult = { ok: boolean; stdout: string; stderr: string };

export interface CciControllerContext {
  cwd: string;
  hasUI: boolean;
  sessionManager: {
    getSessionId(): string;
    getBranch(): ReadonlyArray<{ type: string; customType?: string; details?: unknown }>;
  };
  ui: { readonly theme: CciTheme; setStatus(key: string, text: string | undefined): void };
}

export interface CciControllerDeps {
  daemonUrl?: string;
  sendMessage(
    message: { customType: "cci"; content: string; display: true; details: CciMessageDetails },
    options: { deliverAs: "followUp"; triggerTurn: true },
  ): void;
  reconnectMs?: number;
}

function apiUrl(base: string, path: string, params: Record<string, string | undefined> = {}): string {
  const url = new URL(path, base);
  for (const [k, v] of Object.entries(params)) if (v) url.searchParams.set(k, v);
  return url.toString();
}

export function buildStreamUrl(daemonUrl: string, identity: CciSessionIdentity, since: number): string {
  return apiUrl(daemonUrl, "/v1/stream", {
    peer: identity.sessionId,
    drive: identity.drive && identity.lane ? identity.drive : undefined,
    to: identity.drive && identity.lane ? identity.lane : undefined,
    since: since > 0 ? String(since) : undefined,
  });
}

export async function fetchJson<T>(urlString: string, timeoutMs = 2500): Promise<T | undefined> {
  try {
    const res = await fetch(urlString, { signal: AbortSignal.timeout(timeoutMs) });
    return res.ok ? ((await res.json()) as T) : undefined;
  } catch {
    return undefined;
  }
}

export async function fetchPeerIdentity(daemonUrl: string, sessionId: string): Promise<CciSessionIdentity> {
  const views = await fetchJson<Array<Record<string, unknown>>>(apiUrl(daemonUrl, "/v1/peers", { session: sessionId, all: "1" }));
  const match = Array.isArray(views) ? views.find((v) => v.session === sessionId && !v.agent) : undefined;
  if (!match) return { sessionId };
  const drive = typeof match.drive === "string" && match.drive ? match.drive : undefined;
  const lane = typeof match.lane === "string" && match.lane ? match.lane : match.root === true ? "root" : undefined;
  return { sessionId, drive, lane };
}

export async function fetchPeerRecords(daemonUrl: string, sessionId: string): Promise<CciRecord[]> {
  const raw = await fetchJson<unknown[]>(apiUrl(daemonUrl, "/v1/records", { peer: sessionId }));
  return Array.isArray(raw) ? raw.map(parseJsonRecord).filter((r): r is CciRecord => r !== undefined) : [];
}

export async function fetchDrives(daemonUrl: string): Promise<CciDriveInfo[]> {
  const raw = await fetchJson<Array<Record<string, unknown>>>(apiUrl(daemonUrl, "/v1/drives"));
  if (!Array.isArray(raw)) return [];
  return raw
    .filter((d) => typeof d.drive === "string" && d.drive.length > 0)
    .map((d) => ({ drive: d.drive as string, records: typeof d.records === "number" ? d.records : 0 }));
}

export function runCci(args: string[], opts: { cwd?: string; sessionId?: string; timeoutMs?: number } = {}): Promise<CciExecResult> {
  return new Promise((resolve) => {
    const env = opts.sessionId ? { ...process.env, PI_SESSION_ID: opts.sessionId } : process.env;
    execFile("cci", args, { cwd: opts.cwd, env, timeout: opts.timeoutMs ?? 15000, maxBuffer: 4 * 1024 * 1024 }, (err, stdout, stderr) => {
      resolve({ ok: !err, stdout: String(stdout ?? ""), stderr: String(stderr ?? (err ? err.message : "")) });
    });
  });
}

export class CciDaemonFollower {
  private readonly opts: { daemonUrl: string; onRecord: (record: CciRecord) => void; reconnectMs?: number };
  private identity: CciSessionIdentity;
  private since: number;
  private stopped = false;
  private activeReq?: http.ClientRequest;
  private activeRes?: http.IncomingMessage;
  private retryTimer?: ReturnType<typeof setTimeout>;
  private retryDelayMs: number;
  private generation = 0;

  constructor(opts: { daemonUrl: string; identity: CciSessionIdentity; since?: number; onRecord: (record: CciRecord) => void; reconnectMs?: number }) {
    this.opts = opts;
    this.identity = { ...opts.identity };
    this.since = opts.since ?? 0;
    this.retryDelayMs = opts.reconnectMs ?? 250;
  }

  start(): void { this.stopped = false; this.connect(); }

  updateIdentity(next: CciSessionIdentity): void {
    if (next.sessionId === this.identity.sessionId && next.drive === this.identity.drive && next.lane === this.identity.lane) return;
    this.identity = { ...next };
    if (this.stopped) return;
    this.clearHandles();
    this.retryDelayMs = this.opts.reconnectMs ?? 250;
    this.connect();
  }

  stop(): void { this.stopped = true; this.generation += 1; this.clearHandles(); }

  private clearHandles(): void {
    if (this.retryTimer) { clearTimeout(this.retryTimer); this.retryTimer = undefined; }
    this.activeRes?.destroy();
    this.activeReq?.destroy();
    this.activeRes = undefined;
    this.activeReq = undefined;
  }

  private connect(): void {
    if (this.stopped || !this.identity.sessionId) return;
    const gen = ++this.generation;
    const retry = () => this.scheduleReconnect(gen);
    const url = new URL(buildStreamUrl(this.opts.daemonUrl, this.identity, this.since));
    const req = (url.protocol === "https:" ? https : http).get(
      url,
      { headers: { Accept: "text/event-stream", "Cache-Control": "no-cache" } },
      (res) => {
        if (this.stopped || gen !== this.generation) { res.destroy(); return; }
        if (res.statusCode !== 200) { res.resume(); retry(); return; }
        this.activeRes = res;
        this.retryDelayMs = this.opts.reconnectMs ?? 250;
        let buf = "";
        let eventName = "";
        let data: string[] = [];
        res.setEncoding("utf8");
        res.on("data", (chunk: string) => {
          if (this.stopped || gen !== this.generation) return;
          buf += chunk;
          for (let nl = buf.indexOf("\n"); nl !== -1; nl = buf.indexOf("\n")) {
            const line = buf.slice(0, nl).replace(/\r$/, "");
            buf = buf.slice(nl + 1);
            if (line === "") {
              if (data.length > 0 && (eventName === "" || eventName === "record")) {
                try {
                  const rec = parseJsonRecord(JSON.parse(data.join("\n")));
                  if (rec) {
                    if (rec.seq > this.since) this.since = rec.seq;
                    this.opts.onRecord(rec);
                  }
                } catch {}
              }
              eventName = "";
              data = [];
            } else if (line.startsWith("event:")) eventName = line.slice(6).trim();
            else if (line.startsWith("data:")) data.push(line.slice(5).trimStart());
            else if (line.startsWith("id:")) {
              const seq = Number.parseInt(line.slice(3).trim(), 10);
              if (Number.isInteger(seq) && seq > this.since) this.since = seq;
            }
          }
        });
        res.on("end", retry);
        res.on("error", retry);
      },
    );
    this.activeReq = req;
    req.on("error", retry);
  }

  private scheduleReconnect(gen: number): void {
    if (this.stopped || gen !== this.generation || this.retryTimer) return;
    this.activeReq = undefined;
    this.activeRes = undefined;
    const delay = this.retryDelayMs;
    this.retryDelayMs = Math.min(this.retryDelayMs * 2, 5000);
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined;
      if (!this.stopped && gen === this.generation) this.connect();
    }, delay);
    this.retryTimer.unref();
  }
}

export class CciController {
  readonly daemonUrl: string;
  store = new CciInboxStore();
  private readonly deps: CciControllerDeps;
  private readonly listeners = new Set<() => void>();
  private follower?: CciDaemonFollower;
  private ctx?: CciControllerContext;
  private syncGen = 0;

  constructor(deps: CciControllerDeps) {
    this.deps = deps;
    this.daemonUrl = deps.daemonUrl ?? DEFAULT_DAEMON_URL;
  }

  subscribe(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  notifyChange(): void {
    if (this.ctx?.hasUI) this.ctx.ui.setStatus("cci", formatCciStatus(this.store.counts(), this.ctx.ui.theme));
    for (const listener of this.listeners) listener();
  }

  onSessionStart(ctx: CciControllerContext): void {
    this.follower?.stop();
    this.follower = undefined;
    this.ctx = ctx;
    const sessionId = ctx.sessionManager.getSessionId();
    this.store = new CciInboxStore({ sessionId });
    for (const entry of ctx.sessionManager.getBranch()) {
      if (entry.type === "custom_message" && entry.customType === "cci") {
        const rec = (entry.details as CciMessageDetails | undefined)?.record;
        if (rec) this.store.upsert(rec, { delivered: true });
      }
    }
    this.notifyChange();
    if (!sessionId) return;
    const follower = new CciDaemonFollower({
      daemonUrl: this.daemonUrl,
      identity: this.store.identity,
      since: this.store.lastSeq,
      reconnectMs: this.deps.reconnectMs,
      onRecord: (record) => this.handleIncoming(record),
    });
    this.follower = follower;
    follower.start();
    void this.syncIdentity(sessionId, follower);
  }

  onToolResult(event: { toolName: string; isError: boolean; input: Record<string, unknown> }): void {
    if (event.toolName !== "bash" || event.isError) return;
    const command = typeof event.input.command === "string" ? event.input.command : "";
    if (!command) return;
    const closures = extractPostedClosures(command);
    for (const seq of closures) this.store.markClosed(seq);
    if (closures.length > 0) this.notifyChange();
    if (isCciBindingCommand(command) && this.store.identity.sessionId && this.follower) {
      void this.syncIdentity(this.store.identity.sessionId, this.follower);
    }
  }

  onSessionShutdown(): void {
    this.follower?.stop();
    this.follower = undefined;
    if (this.ctx?.hasUI) this.ctx.ui.setStatus("cci", undefined);
    this.ctx = undefined;
  }

  private async syncIdentity(sessionId: string, follower: CciDaemonFollower): Promise<void> {
    const gen = ++this.syncGen;
    const id = await fetchPeerIdentity(this.daemonUrl, sessionId);
    if (this.follower !== follower || gen !== this.syncGen) return;
    this.store.setIdentity(id);
    follower.updateIdentity(id);
  }

  private handleIncoming(record: CciRecord): void {
    this.store.upsert(record, { markUnread: true });
    this.notifyChange();
    if (isSelfAuthored(record, this.store.identity) || this.store.hasDelivered(record.seq)) return;
    this.store.markDelivered(record.seq);
    this.deps.sendMessage(
      { customType: "cci", content: formatRecordForModel(record), display: true, details: { record } },
      { deliverAs: "followUp", triggerTurn: true },
    );
  }
}
