import assert from "node:assert/strict";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import test from "node:test";
import type { TestContext } from "node:test";
import {
  CciController,
  buildStreamUrl,
  fetchDrives,
  fetchPeerIdentity,
  fetchPeerRecords,
  type CciControllerContext,
} from "../extensions/cci-follow.ts";
import {
  CciInboxStore,
  OPENERS,
  allowedCloseHows,
  buildCloseCliArgs,
  buildReplyCliArgs,
  cciKindColor,
  defaultCloseHow,
  extractPostedClosures,
  formatCciMessageLines,
  formatCciStatus,
  formatRecordForModel,
  isCciBindingCommand,
  isOpenerKind,
  isSelfAuthored,
  kindClosesOpener,
  parseJsonRecord,
  type CciMessageDetails,
  type CciRecord,
  type CciTheme,
} from "../extensions/cci-model.ts";

const PLAIN_THEME: CciTheme = {
  fg: (_color, text) => text,
  bold: (text) => text,
};

function makeRecord(overrides: Partial<CciRecord> & { seq: number; kind: string }): CciRecord {
  return {
    sender: "peer",
    to: [],
    resolves: [],
    badges: [],
    text: "hello",
    hasMore: false,
    ...overrides,
  };
}

function makeCtx(
  sessionId: string,
  branch: ReadonlyArray<{ type: string; customType?: string; details?: unknown }> = [],
  onStatus?: (key: string, text: string | undefined) => void,
): CciControllerContext {
  return {
    cwd: "/tmp",
    hasUI: true,
    sessionManager: {
      getSessionId: () => sessionId,
      getBranch: () => branch,
    },
    ui: {
      theme: PLAIN_THEME,
      setStatus: (key, text) => onStatus?.(key, text),
    },
  };
}

interface StreamConn {
  url: URL;
  req: http.IncomingMessage;
  res: http.ServerResponse;
  closed: Promise<void>;
}

interface MockDaemon {
  url: string;
  peers: Array<Record<string, unknown>>;
  records: Array<Record<string, unknown>>;
  drives: Array<Record<string, unknown>>;
  nextStream(): Promise<StreamConn>;
  nextPeersRequest(): Promise<URL>;
}

async function startMockDaemon(t: TestContext): Promise<MockDaemon> {
  const openStreams = new Set<http.ServerResponse>();
  const streamQueue: StreamConn[] = [];
  const streamWaiters: Array<(conn: StreamConn) => void> = [];
  const peerQueue: URL[] = [];
  const peerWaiters: Array<(url: URL) => void> = [];

  const daemon: MockDaemon = {
    url: "",
    peers: [],
    records: [],
    drives: [],
    nextStream: () => {
      const queued = streamQueue.shift();
      return queued ? Promise.resolve(queued) : new Promise((resolve) => streamWaiters.push(resolve));
    },
    nextPeersRequest: () => {
      const queued = peerQueue.shift();
      return queued ? Promise.resolve(queued) : new Promise((resolve) => peerWaiters.push(resolve));
    },
  };

  const server = http.createServer((req, res) => {
    const url = new URL(req.url ?? "/", daemon.url);
    if (url.pathname === "/v1/peers") {
      const waiter = peerWaiters.shift();
      if (waiter) waiter(url);
      else peerQueue.push(url);
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(daemon.peers));
      return;
    }
    if (url.pathname === "/v1/records") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(daemon.records));
      return;
    }
    if (url.pathname === "/v1/drives") {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(daemon.drives));
      return;
    }
    if (url.pathname === "/v1/stream") {
      res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
      res.flushHeaders();
      openStreams.add(res);
      const closed = new Promise<void>((resolve) => {
        req.on("close", () => {
          openStreams.delete(res);
          resolve();
        });
      });
      const conn: StreamConn = { url, req, res, closed };
      const waiter = streamWaiters.shift();
      if (waiter) waiter(conn);
      else streamQueue.push(conn);
      return;
    }
    res.writeHead(404);
    res.end();
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const { port } = server.address() as AddressInfo;
  daemon.url = `http://127.0.0.1:${port}`;

  t.after(async () => {
    for (const res of openStreams) res.destroy();
    server.closeAllConnections();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });

  return daemon;
}

test("parseJsonRecord parses store record shape, badges, closures, bodies, and rejects invalid inputs", () => {
  assert.equal(parseJsonRecord(null), undefined);
  assert.equal(parseJsonRecord({ seq: 0, kind: "ask" }), undefined);
  assert.equal(parseJsonRecord({ seq: 1.5, kind: "ask" }), undefined);
  assert.equal(parseJsonRecord({ seq: 1 }), undefined);

  const parsed = parseJsonRecord({
    seq: 42,
    kind: "ASK",
    lane: "worker-a",
    stem: "worker",
    drive: "release",
    at: "2026-06-01T12:34:00Z",
    to: ["root", "peer:s1"],
    re: 12,
    resolves: 10,
    also_resolves: [10, 11],
    topic: "deploy",
    text: "ship now?",
    status: "closed",
    session: "sess-a",
    refs: {
      prs: [123, "org/repo#9"],
      stacks: ["app/prod"],
      targets: ["api"],
      builds: ["b-7"],
      ccn: "note-1",
      path: "/blobs/42.md",
    },
    fields: {
      outcome: "passed",
      attrs: { env: "prod" },
    },
  });

  assert.ok(parsed);
  assert.equal(parsed.seq, 42);
  assert.equal(parsed.kind, "ask");
  assert.equal(parsed.sender, "worker");
  assert.equal(parsed.drive, "release");
  assert.ok(parsed.clock);
  assert.deepEqual(parsed.to, ["root", "peer:s1"]);
  assert.equal(parsed.re, 12);
  assert.deepEqual(parsed.resolves, [10, 11]);
  assert.equal(parsed.topic, "deploy");
  assert.equal(parsed.closed, true);
  assert.equal(parsed.session, "sess-a");
  assert.equal(parsed.hasMore, true);
  assert.deepEqual(parsed.badges, ["#123", "org/repo#9", "stack:app/prod", "target:api", "build:b-7", "ccn:note-1", "outcome:passed", "env:prod"]);

  const withObjBody = parseJsonRecord({ seq: 43, kind: "note", lane: "a", body: { ok: true } });
  assert.ok(withObjBody);
  assert.equal(withObjBody.hasMore, true);
  assert.equal(withObjBody.body, '{\n  "ok": true\n}');
});

test("closure taxonomy, CLI arg builders, and command extractors enforce cci rules", () => {
  for (const kind of Object.keys(OPENERS)) assert.equal(isOpenerKind(kind), true);
  assert.equal(isOpenerKind("note"), false);
  assert.equal(defaultCloseHow("ask"), "answer");
  assert.equal(defaultCloseHow("hold"), "lift");
  assert.deepEqual(allowedCloseHows("note"), ["withdraw"]);
  assert.equal(kindClosesOpener("answer", "ask"), true);
  assert.equal(kindClosesOpener("note", "ask"), false);
  assert.equal(cciKindColor("ask"), "warning");
  assert.equal(cciKindColor("blocker"), "error");
  assert.equal(cciKindColor("done"), "success");
  assert.equal(cciKindColor("report"), "muted");
  assert.equal(cciKindColor("custom"), "accent");

  const ask = makeRecord({ seq: 5, kind: "ask", drive: "d1" });
  const report = makeRecord({ seq: 6, kind: "report", drive: "d1" });

  assert.deepEqual(buildReplyCliArgs(ask, "yes", { sessionId: "s1" }), [
    "post", "--kind", "answer", "--re", "5", "--drive", "d1", "--text", "yes",
  ]);
  assert.deepEqual(buildReplyCliArgs(ask, "yes", { sessionId: "s1", drive: "d1", lane: "root" }, { resolves: true }), [
    "post", "--kind", "answer", "--re", "5", "--resolves", "5", "--lane", "root", "--text", "yes",
  ]);
  assert.deepEqual(buildReplyCliArgs(report, "noted", { sessionId: "s1", drive: "d1", lane: "root" }, { resolves: true }), [
    "post", "--kind", "note", "--re", "6", "--lane", "root", "--text", "noted",
  ]);

  assert.deepEqual(buildCloseCliArgs(ask, "go", "approved", { sessionId: "s1", drive: "d1", lane: "root" }), [
    "post", "--kind", "go", "--re", "5", "--resolves", "5", "--lane", "root", "--text", "approved",
  ]);
  assert.deepEqual(buildCloseCliArgs(report, "withdraw", "retracted", { sessionId: "s1", drive: "d1", lane: "root" }), [
    "post", "--kind", "withdraw", "--re", "6", "--lane", "root", "--text", "retracted",
  ]);

  assert.deepEqual(extractPostedClosures("cci post --kind answer --resolves #12 --also-resolves=13 --resolves 12"), [12, 13]);
  assert.deepEqual(extractPostedClosures("echo --resolves 12"), []);
  assert.equal(isCciBindingCommand("cci drive use release"), true);
  assert.equal(isCciBindingCommand("cci announce --lane worker"), true);
  assert.equal(isCciBindingCommand("cci subscribe --reader root"), true);
  assert.equal(isCciBindingCommand("cci post --kind note --text hi"), false);

  assert.equal(isSelfAuthored(makeRecord({ seq: 1, kind: "note", sender: "other", session: "s1" }), { sessionId: "s1", lane: "root" }), true);
  assert.equal(isSelfAuthored(makeRecord({ seq: 1, kind: "note", sender: "root", session: "s2" }), { sessionId: "s1", lane: "root" }), false);
  assert.equal(isSelfAuthored(makeRecord({ seq: 1, kind: "note", sender: "root", drive: "d1" }), { sessionId: "s1", drive: "d1", lane: "root" }), true);
  assert.equal(isSelfAuthored(makeRecord({ seq: 1, kind: "note", sender: "root", drive: "d2" }), { sessionId: "s1", drive: "d1", lane: "root" }), false);
});

test("CciInboxStore pins open asks, tracks bidirectional closures, preserves bodies, and manages unread counts", () => {
  const store = new CciInboxStore({ sessionId: "me", drive: "d1", lane: "root" });

  store.upsert(makeRecord({ seq: 1, kind: "blocker", drive: "d1", text: "blocked" }), { markUnread: true });
  store.upsert(makeRecord({ seq: 2, kind: "ask", drive: "d1", text: "question", body: "details" }), { markUnread: true });
  store.upsert(makeRecord({ seq: 3, kind: "note", drive: "d1", re: 2, text: "comment" }), { markUnread: true });
  store.upsert(makeRecord({ seq: 4, kind: "note", drive: "d2", text: "other drive" }), { markUnread: true });
  store.upsert(makeRecord({ seq: 5, kind: "note", drive: "d1", session: "me", text: "mine" }), { markUnread: true });

  assert.deepEqual(store.counts(), { openAsks: 1, unread: 4 });
  const listed = store.list("d1");
  assert.deepEqual(listed.openAsks.map((r) => r.seq), [2, 1]);
  assert.deepEqual(listed.recent.map((r) => r.seq), [5, 3]);

  store.upsert(makeRecord({ seq: 2, kind: "ask", drive: "d1", text: "question" }));
  assert.equal(store.list("d1").openAsks[0].body, "details");

  store.upsert(makeRecord({ seq: 6, kind: "answer", drive: "d1", re: 2, text: "yes" }), { markUnread: true });
  assert.equal(store.isClosed(2), true);
  assert.equal(store.isUnread(2), false);
  assert.deepEqual(store.counts(), { openAsks: 0, unread: 4 });

  store.upsert(makeRecord({ seq: 9, kind: "answer", drive: "d1", resolves: [8], text: "early close" }));
  store.upsert(makeRecord({ seq: 8, kind: "ask", drive: "d1", text: "out of order" }), { markUnread: true });
  assert.equal(store.isClosed(8), true);
  assert.equal(store.isUnread(8), false);

  store.upsert(makeRecord({ seq: 12, kind: "lift", drive: "d1", re: 11, text: "early lift" }));
  store.upsert(makeRecord({ seq: 11, kind: "hold", drive: "d1", text: "held" }), { markUnread: true });
  assert.equal(store.isClosed(11), true);
  assert.equal(store.isUnread(11), false);

  store.markAllRead();
  assert.deepEqual(store.counts(), { openAsks: 0, unread: 0 });
});

test("formatting helpers render model prompts, footer counts, and collapsed/expanded TUI lines", () => {
  assert.equal(formatCciStatus({ openAsks: 0, unread: 0 }, PLAIN_THEME), undefined);
  assert.equal(formatCciStatus({ openAsks: 1, unread: 0 }, PLAIN_THEME), "cci: 1 ask");
  assert.equal(formatCciStatus({ openAsks: 2, unread: 3 }, PLAIN_THEME), "cci: 2 asks · 3 unread");

  const shortRec = makeRecord({ seq: 7, kind: "ask", sender: "a", to: ["root"], drive: "d1", topic: "ci", badges: ["#9"], text: "ok?", body: "line1\nline2\nline3" });
  assert.equal(formatRecordForModel(shortRec), "[cci #7 ASK a -> root @d1 [ci] #9] ok?\nline1\nline2\nline3");

  const hugeRec = makeRecord({ seq: 8, kind: "report", body: "x".repeat(2100), hasMore: true });
  assert.ok(formatRecordForModel(hugeRec).includes("(+ run cci show 8 for full body)"));

  const blobRec = makeRecord({ seq: 9, kind: "report", hasMore: true });
  assert.ok(formatRecordForModel(blobRec).endsWith("(+ run cci show 9 for full body)"));

  const collapsed = formatCciMessageLines({ record: shortRec }, "fallback", false, "ctrl+o to expand", PLAIN_THEME);
  assert.ok(collapsed.some((l) => l.includes("+1 lines (ctrl+o to expand)")));
  const expanded = formatCciMessageLines({ record: shortRec }, "fallback", true, "ctrl+o to expand", PLAIN_THEME);
  assert.ok(expanded.includes("line3"));

  const fallback = formatCciMessageLines(undefined, "raw text", false, "ctrl+o", PLAIN_THEME);
  assert.deepEqual(fallback, ["cci raw text"]);

  assert.equal(buildStreamUrl("http://127.0.0.1:7377", { sessionId: "s1" }, 0), "http://127.0.0.1:7377/v1/stream?peer=s1");
  assert.equal(buildStreamUrl("http://127.0.0.1:7377", { sessionId: "s1", drive: "d1" }, 0), "http://127.0.0.1:7377/v1/stream?peer=s1");
  assert.equal(
    buildStreamUrl("http://127.0.0.1:7377", { sessionId: "s1", drive: "d1", lane: "worker" }, 12),
    "http://127.0.0.1:7377/v1/stream?peer=s1&drive=d1&to=worker&since=12",
  );
});

test("daemon HTTP helpers fetch peer identity, peer records, and drives", async (t) => {
  const daemon = await startMockDaemon(t);
  daemon.peers = [
    { session: "s1", agent: "sub", drive: "wrong", lane: "sub" },
    { session: "s1", drive: "d1", root: true },
  ];
  daemon.records = [{ seq: 3, kind: "ask", lane: "other", to: ["peer:s1"], text: "ping" }];
  daemon.drives = [{ drive: "d1", records: 12 }];

  assert.deepEqual(await fetchPeerIdentity(daemon.url, "s1"), { sessionId: "s1", drive: "d1", lane: "root" });
  const recs = await fetchPeerRecords(daemon.url, "s1");
  assert.deepEqual(recs.map((r) => r.seq), [3]);
  assert.deepEqual(await fetchDrives(daemon.url), [{ drive: "d1", records: 12 }]);
});

test("CciController wakes idle session on split SSE frames, updates footer, and suppresses self-authored mail", async (t) => {
  const daemon = await startMockDaemon(t);
  const sent: Array<{ content: string; details: CciMessageDetails; options: { deliverAs: "followUp"; triggerTurn: true } }> = [];
  const statuses: Array<string | undefined> = [];
  let waitMsg: ((seq: number) => void) | undefined;
  const expectSeq = (target: number) => new Promise<void>((resolve) => {
    if (sent.some((m) => m.details.record?.seq === target)) { resolve(); return; }
    waitMsg = (seq) => { if (seq === target) { waitMsg = undefined; resolve(); } };
  });

  const controller = new CciController({
    daemonUrl: daemon.url,
    reconnectMs: 20,
    sendMessage: (message, options) => {
      sent.push({ content: message.content, details: message.details, options });
      if (message.details.record) waitMsg?.(message.details.record.seq);
    },
  });
  t.after(() => controller.onSessionShutdown());

  controller.onSessionStart(makeCtx("sess-1", [], (_k, text) => statuses.push(text)));
  const conn = await daemon.nextStream();
  await daemon.nextPeersRequest();
  assert.equal(conn.url.searchParams.get("peer"), "sess-1");
  assert.equal(conn.url.searchParams.get("since"), null);

  const frame5 = `id: 5\nevent: record\ndata: ${JSON.stringify({ seq: 5, kind: "ask", lane: "other", to: ["peer:sess-1"], text: "need review" })}\n\n`;
  const got5 = expectSeq(5);
  conn.res.write(": heartbeat\n\n");
  conn.res.write(frame5.slice(0, 42));
  conn.res.write(frame5.slice(42));
  await got5;

  assert.equal(sent.length, 1);
  assert.deepEqual(sent[0].options, { deliverAs: "followUp", triggerTurn: true });
  assert.ok(sent[0].content.includes("#5 ASK other -> peer:sess-1"));
  assert.equal(statuses.at(-1), "cci: 1 ask · 1 unread");

  const got7 = expectSeq(7);
  conn.res.write(`id: 6\nevent: record\ndata: ${JSON.stringify({ seq: 6, kind: "note", lane: "me", session: "sess-1", text: "self" })}\n\n`);
  conn.res.write(`id: 7\nevent: record\ndata: ${JSON.stringify({ seq: 7, kind: "note", lane: "other", to: ["peer:sess-1"], text: "follow" })}\n\n`);
  await got7;

  assert.deepEqual(sent.map((m) => m.details.record?.seq), [5, 7]);
  assert.deepEqual(controller.store.counts(), { openAsks: 1, unread: 2 });
});

test("CciController reconnects from last seq and deduplicates replayed records", async (t) => {
  const daemon = await startMockDaemon(t);
  const seqs: number[] = [];
  let waitSeq: ((seq: number) => void) | undefined;
  const expectSeq = (target: number) => new Promise<void>((resolve) => {
    if (seqs.includes(target)) { resolve(); return; }
    waitSeq = (seq) => { if (seq === target) { waitSeq = undefined; resolve(); } };
  });

  const controller = new CciController({
    daemonUrl: daemon.url,
    reconnectMs: 20,
    sendMessage: (message) => {
      const seq = message.details.record?.seq;
      if (seq) { seqs.push(seq); waitSeq?.(seq); }
    },
  });
  t.after(() => controller.onSessionShutdown());

  controller.onSessionStart(makeCtx("sess-r"));
  const first = await daemon.nextStream();
  await daemon.nextPeersRequest();

  const got10 = expectSeq(10);
  first.res.write(`id: 10\nevent: record\ndata: ${JSON.stringify({ seq: 10, kind: "note", lane: "a", text: "first" })}\n\n`);
  await got10;
  first.res.end();

  const second = await daemon.nextStream();
  assert.equal(second.url.searchParams.get("since"), "10");

  const got11 = expectSeq(11);
  second.res.write(`id: 10\nevent: record\ndata: ${JSON.stringify({ seq: 10, kind: "note", lane: "a", text: "first" })}\n\n`);
  second.res.write(`id: 11\nevent: record\ndata: ${JSON.stringify({ seq: 11, kind: "note", lane: "a", text: "second" })}\n\n`);
  await got11;

  assert.deepEqual(seqs, [10, 11]);
});

test("CciController rebinds stream after cci announce, hydrates branch history, closes on tool_result, and shuts down cleanly", async (t) => {
  const daemon = await startMockDaemon(t);
  const sent: number[] = [];
  const statuses: Array<string | undefined> = [];

  const controller = new CciController({
    daemonUrl: daemon.url,
    reconnectMs: 20,
    sendMessage: (message) => {
      if (message.details.record) sent.push(message.details.record.seq);
    },
  });
  t.after(() => controller.onSessionShutdown());

  const ask40 = makeRecord({ seq: 40, kind: "ask", sender: "other", drive: "d1", text: "persisted ask" });
  controller.onSessionStart(
    makeCtx("sess-b", [{ type: "custom_message", customType: "cci", details: { record: ask40 } }], (_k, text) => statuses.push(text)),
  );

  const first = await daemon.nextStream();
  await daemon.nextPeersRequest();
  assert.equal(sent.length, 0);
  assert.equal(statuses.at(-1), "cci: 1 ask");
  assert.equal(first.url.searchParams.get("since"), "40");
  assert.equal(first.url.searchParams.get("drive"), null);

  daemon.peers = [{ session: "sess-b", drive: "d1", root: true }];
  controller.onToolResult({ toolName: "bash", isError: false, input: { command: "cci announce --drive d1 --lane root" } });
  await daemon.nextPeersRequest();
  const rebound = await daemon.nextStream();
  assert.equal(rebound.url.searchParams.get("peer"), "sess-b");
  assert.equal(rebound.url.searchParams.get("drive"), "d1");
  assert.equal(rebound.url.searchParams.get("to"), "root");
  assert.equal(rebound.url.searchParams.get("since"), "40");

  controller.onToolResult({ toolName: "bash", isError: false, input: { command: "cci post --kind answer --resolves 40 --text ok" } });
  assert.equal(controller.store.isClosed(40), true);
  assert.equal(statuses.at(-1), undefined);

  controller.onSessionShutdown();
  await rebound.closed;
  assert.equal(statuses.at(-1), undefined);
});
