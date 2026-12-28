import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import * as http from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { TestContext } from "node:test";
import type {
  ExtensionAPI,
  ExtensionCommandContext,
  ExtensionContext,
  KeybindingsManager,
  MessageRenderer,
  RegisteredCommand,
  Theme,
} from "@earendil-works/pi-coding-agent";
import type { Component, TUI } from "@earendil-works/pi-tui";
import cciExtension from "../extensions/cci.ts";
import {
  CciController,
  buildStreamUrl,
  fetchDrives,
  fetchPeerIdentity,
  fetchPeerRecords,
  type CciBranchEntry,
  type CciControllerContext,
} from "../extensions/cci-follow.ts";
import {
  CciInboxStore,
  OPENERS,
  allowedCloseHows,
  buildPostArgs,
  cciKindColor,
  extractPostedClosures,
  formatCciMessageLines,
  formatCciStatus,
  formatRecordForModel,
  isAddressedTo,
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
  branch: ReadonlyArray<CciBranchEntry> = [],
  onStatus?: (key: string, text: string | undefined) => void,
): CciControllerContext {
  return {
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
  down: boolean;
  head: number;
  streamCount: number;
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
    down: false,
    head: 0,
    streamCount: 0,
    peers: [],
    records: [],
    drives: [],
    nextStream: () => {
      const queued = streamQueue.shift();
      return queued
        ? Promise.resolve(queued)
        : new Promise((resolve) => streamWaiters.push(resolve));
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
      if (daemon.down) {
        res.writeHead(503);
        res.end();
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify(daemon.peers));
      return;
    }
    if (daemon.down) {
      res.writeHead(503);
      res.end();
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
      daemon.streamCount += 1;
      res.writeHead(200, {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        "X-CCI-Head": String(daemon.head),
      });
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
  assert.deepEqual(parsed.to, ["root", "peer:s1"]);
  assert.equal(parsed.re, 12);
  assert.deepEqual(parsed.resolves, [10, 11]);
  assert.equal(parsed.topic, "deploy");
  assert.equal(parsed.closed, true);
  assert.equal(parsed.session, "sess-a");
  assert.equal(parsed.hasMore, true);
  assert.deepEqual(parsed.badges, [
    "#123",
    "org/repo#9",
    "stack:app/prod",
    "target:api",
    "build:b-7",
    "ccn:note-1",
    "outcome:passed",
    "env:prod",
  ]);

  const withObjBody = parseJsonRecord({ seq: 43, kind: "note", lane: "a", body: { ok: true } });
  assert.ok(withObjBody);
  assert.equal(withObjBody.hasMore, true);
  assert.equal(withObjBody.body, '{\n  "ok": true\n}');
});

test("closure taxonomy, CLI arg builders, and command extractors enforce cci rules", () => {
  for (const kind of Object.keys(OPENERS)) assert.equal(isOpenerKind(kind), true);
  assert.equal(isOpenerKind("note"), false);
  assert.deepEqual(allowedCloseHows("hold"), ["lift"]);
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

  assert.deepEqual(buildPostArgs(ask, "answer", "yes", { sessionId: "s1" }), [
    "post",
    "--kind",
    "answer",
    "--re",
    "5",
    "--drive",
    "d1",
    "--text",
    "yes",
  ]);
  assert.deepEqual(
    buildPostArgs(ask, "go", "approved", { sessionId: "s1", drive: "d1", lane: "root" }, true),
    [
      "post",
      "--kind",
      "go",
      "--re",
      "5",
      "--resolves",
      "5",
      "--lane",
      "root",
      "--text",
      "approved",
    ],
  );
  assert.deepEqual(
    buildPostArgs(
      report,
      "withdraw",
      "retracted",
      { sessionId: "s1", drive: "d1", lane: "root" },
      true,
    ),
    ["post", "--kind", "withdraw", "--re", "6", "--lane", "root", "--text", "retracted"],
  );

  assert.deepEqual(
    extractPostedClosures("cci post --kind answer --resolves #12 --also-resolves=13 --resolves 12"),
    [12, 13],
  );
  assert.deepEqual(extractPostedClosures("echo --resolves 12"), []);
  assert.equal(isCciBindingCommand("cci drive use release"), true);
  assert.equal(isCciBindingCommand("cci announce --lane worker"), true);
  assert.equal(isCciBindingCommand("cci subscribe --reader root"), true);
  assert.equal(isCciBindingCommand("cci post --kind note --text hi"), false);

  assert.equal(
    isSelfAuthored(makeRecord({ seq: 1, kind: "note", sender: "other", session: "s1" }), {
      sessionId: "s1",
      lane: "root",
    }),
    true,
  );
  assert.equal(
    isSelfAuthored(makeRecord({ seq: 1, kind: "note", sender: "root", session: "s2" }), {
      sessionId: "s1",
      lane: "root",
    }),
    false,
  );
  assert.equal(
    isSelfAuthored(makeRecord({ seq: 1, kind: "note", sender: "root", drive: "d1" }), {
      sessionId: "s1",
      drive: "d1",
      lane: "root",
    }),
    true,
  );
  assert.equal(
    isSelfAuthored(makeRecord({ seq: 1, kind: "note", sender: "root", drive: "d2" }), {
      sessionId: "s1",
      drive: "d1",
      lane: "root",
    }),
    false,
  );
});

test("CciInboxStore pins open asks, tracks bidirectional closures, preserves bodies, and scopes footer counts", () => {
  const store = new CciInboxStore({ sessionId: "me", drive: "d1", lane: "root" });

  store.upsert(
    makeRecord({ seq: 1, kind: "blocker", drive: "d1", to: ["root"], text: "blocked" }),
    {
      markUnread: true,
      delivered: true,
    },
  );
  store.upsert(
    makeRecord({
      seq: 2,
      kind: "ask",
      drive: "d1",
      to: ["root"],
      text: "question",
      body: "details",
    }),
    { markUnread: true, delivered: true },
  );
  store.upsert(makeRecord({ seq: 3, kind: "note", drive: "d1", re: 2, text: "comment" }), {
    markUnread: true,
    delivered: true,
  });
  store.upsert(makeRecord({ seq: 4, kind: "note", drive: "d2", text: "other drive" }), {
    markUnread: true,
    delivered: true,
  });
  store.upsert(makeRecord({ seq: 5, kind: "note", drive: "d1", session: "me", text: "mine" }), {
    markUnread: true,
  });

  assert.deepEqual(store.counts(), { openAsks: 1, unread: 4 });
  const listed = store.list("d1");
  assert.deepEqual(
    listed.openAsks.map((r) => r.seq),
    [2, 1],
  );
  assert.deepEqual(
    listed.recent.map((r) => r.seq),
    [5, 3],
  );

  store.upsert(makeRecord({ seq: 2, kind: "ask", drive: "d1", to: ["root"], text: "question" }));
  assert.equal(store.list("d1").openAsks[0].body, "details");

  store.upsert(makeRecord({ seq: 6, kind: "answer", drive: "d1", re: 2, text: "yes" }), {
    markUnread: true,
    delivered: true,
  });
  assert.equal(store.closed.has(2), true);
  assert.equal(store.unread.has(2), false);
  assert.deepEqual(store.counts(), { openAsks: 0, unread: 4 });

  store.upsert(makeRecord({ seq: 9, kind: "answer", drive: "d1", resolves: [8], text: "early" }));
  store.upsert(makeRecord({ seq: 8, kind: "ask", drive: "d1", to: ["root"], text: "late" }), {
    markUnread: true,
    delivered: true,
  });
  assert.equal(store.closed.has(8), true);
  assert.equal(store.unread.has(8), false);

  store.upsert(makeRecord({ seq: 12, kind: "lift", drive: "d1", re: 11, text: "early lift" }));
  store.upsert(makeRecord({ seq: 11, kind: "hold", drive: "d1", text: "held" }), {
    markUnread: true,
    delivered: true,
  });
  assert.equal(store.closed.has(11), true);
  assert.equal(store.unread.has(11), false);

  store.unread.clear();
  assert.deepEqual(store.counts(), { openAsks: 0, unread: 0 });
});

test("footer openAsks counts only asks addressed to this session after drive-wide /inbox load", () => {
  const id = { sessionId: "me", drive: "d1", lane: "worker-a" };
  const store = new CciInboxStore(id);

  const otherLane = makeRecord({ seq: 1, kind: "ask", drive: "d1", to: ["worker-b"] });
  const unaddressed = makeRecord({ seq: 2, kind: "ask", drive: "d1", to: [] });
  const selfAsk = makeRecord({
    seq: 3,
    kind: "ask",
    drive: "d1",
    sender: "worker-a",
    session: "me",
    to: ["worker-a"],
  });
  const toLane = makeRecord({ seq: 4, kind: "ask", drive: "d1", to: ["worker-a"] });
  const toAll = makeRecord({ seq: 5, kind: "decide", drive: "d1", to: ["all"] });
  const toPeer = makeRecord({ seq: 6, kind: "ask", drive: "d2", to: ["peer:me"] });
  const toNodePeer = makeRecord({ seq: 7, kind: "ask", drive: "d2", to: ["peer:node-1/me"] });
  const toQualified = makeRecord({ seq: 8, kind: "ask", drive: "d2", to: ["worker-a@d1"] });

  assert.equal(isAddressedTo(otherLane, id), false);
  assert.equal(isAddressedTo(unaddressed, id), false);
  assert.equal(isAddressedTo(selfAsk, id), false);
  assert.equal(isAddressedTo(toLane, id), true);
  assert.equal(isAddressedTo(toAll, id), true);
  assert.equal(isAddressedTo(toPeer, id), true);
  assert.equal(isAddressedTo(toNodePeer, id), true);
  assert.equal(isAddressedTo(toQualified, id), true);

  for (const r of [
    otherLane,
    unaddressed,
    selfAsk,
    toLane,
    toAll,
    toPeer,
    toNodePeer,
    toQualified,
  ]) {
    store.upsert(r);
  }

  assert.equal(store.list("d1").openAsks.length, 5);
  assert.deepEqual(store.counts(), { openAsks: 5, unread: 0 });
});

test("formatting helpers render model prompts, footer counts, stream URLs, and TUI lines", () => {
  assert.equal(formatCciStatus({ openAsks: 0, unread: 0 }, PLAIN_THEME), undefined);
  assert.equal(formatCciStatus({ openAsks: 1, unread: 0 }, PLAIN_THEME), "cci: 1 ask");
  assert.equal(formatCciStatus({ openAsks: 2, unread: 3 }, PLAIN_THEME), "cci: 2 asks · 3 unread");

  const shortRec = makeRecord({
    seq: 7,
    kind: "ask",
    sender: "a",
    to: ["root"],
    drive: "d1",
    topic: "ci",
    badges: ["#9"],
    text: "ok?",
    body: "line1\nline2\nline3",
  });
  assert.equal(
    formatRecordForModel(shortRec),
    "[cci #7 ASK a -> root @d1 [ci] #9] ok?\nline1\nline2\nline3",
  );

  const hugeRec = makeRecord({ seq: 8, kind: "report", body: "x".repeat(2100), hasMore: true });
  assert.ok(formatRecordForModel(hugeRec).includes("(+ run cci show 8 for full body)"));

  const blobRec = makeRecord({ seq: 9, kind: "report", hasMore: true });
  assert.ok(formatRecordForModel(blobRec).endsWith("(+ run cci show 9 for full body)"));

  const collapsed = formatCciMessageLines(
    { record: shortRec },
    "fallback",
    false,
    "ctrl+o to expand",
    PLAIN_THEME,
  );
  assert.ok(collapsed.some((l) => l.includes("+1 lines (ctrl+o to expand)")));
  const expanded = formatCciMessageLines(
    { record: shortRec },
    "fallback",
    true,
    "ctrl+o to expand",
    PLAIN_THEME,
  );
  assert.ok(expanded.includes("line3"));

  const fallback = formatCciMessageLines(undefined, "raw text", false, "ctrl+o", PLAIN_THEME);
  assert.deepEqual(fallback, ["cci raw text"]);

  assert.equal(
    buildStreamUrl("http://127.0.0.1:7377", { sessionId: "s1" }),
    "http://127.0.0.1:7377/v1/stream?peer=s1",
  );
  assert.equal(
    buildStreamUrl("http://127.0.0.1:7377", { sessionId: "s1" }, 0),
    "http://127.0.0.1:7377/v1/stream?peer=s1&since=0",
  );
  assert.equal(
    buildStreamUrl("http://127.0.0.1:7377", { sessionId: "s1", drive: "d1" }, 0),
    "http://127.0.0.1:7377/v1/stream?peer=s1&since=0",
  );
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

  assert.deepEqual(await fetchPeerIdentity(daemon.url, "s1"), {
    sessionId: "s1",
    drive: "d1",
    lane: "root",
  });
  const recs = await fetchPeerRecords(daemon.url, "s1");
  assert.deepEqual(
    recs.map((r) => r.seq),
    [3],
  );
  assert.deepEqual(await fetchDrives(daemon.url), [{ drive: "d1", records: 12 }]);

  daemon.down = true;
  assert.equal(await fetchPeerIdentity(daemon.url, "s1"), undefined);
});

test("CciController wakes idle session on split SSE frames, updates footer, and suppresses self-authored mail", async (t) => {
  const daemon = await startMockDaemon(t);
  const sent: Array<{
    content: string;
    details: CciMessageDetails;
    options: { deliverAs: "followUp"; triggerTurn: true };
  }> = [];
  const statuses: Array<string | undefined> = [];
  let waitMsg: ((seq: number) => void) | undefined;
  const expectSeq = (target: number) =>
    new Promise<void>((resolve) => {
      if (sent.some((m) => m.details.record?.seq === target)) {
        resolve();
        return;
      }
      waitMsg = (seq) => {
        if (seq === target) {
          waitMsg = undefined;
          resolve();
        }
      };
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
  await daemon.nextPeersRequest();
  const conn = await daemon.nextStream();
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
  conn.res.write(
    `id: 6\nevent: record\ndata: ${JSON.stringify({ seq: 6, kind: "note", lane: "me", session: "sess-1", text: "self" })}\n\n`,
  );
  conn.res.write(
    `id: 7\nevent: record\ndata: ${JSON.stringify({ seq: 7, kind: "note", lane: "other", to: ["peer:sess-1"], text: "follow" })}\n\n`,
  );
  await got7;

  assert.deepEqual(
    sent.map((m) => m.details.record?.seq),
    [5, 7],
  );
  assert.deepEqual(controller.store.counts(), { openAsks: 1, unread: 2 });
});

test("CciController persists initial head cursor so mail posted during a disconnect before any record is delivered", async (t) => {
  const daemon = await startMockDaemon(t);
  daemon.head = 0;
  const entries: Array<{ customType: string; data: unknown }> = [];
  const seqs: number[] = [];
  let waitSeq: ((seq: number) => void) | undefined;
  const expectSeq = (target: number) =>
    new Promise<void>((resolve) => {
      if (seqs.includes(target)) return resolve();
      waitSeq = (seq) => {
        if (seq === target) {
          waitSeq = undefined;
          resolve();
        }
      };
    });

  const controller = new CciController({
    daemonUrl: daemon.url,
    reconnectMs: 20,
    appendEntry: (customType, data) => entries.push({ customType, data }),
    sendMessage: (message) => {
      const seq = message.details.record?.seq;
      if (seq) {
        seqs.push(seq);
        waitSeq?.(seq);
      }
    },
  });
  t.after(() => controller.onSessionShutdown());

  controller.onSessionStart(makeCtx("sess-gap"));
  await daemon.nextPeersRequest();
  const first = await daemon.nextStream();
  assert.equal(first.url.searchParams.get("since"), null);
  first.res.end();

  await daemon.nextPeersRequest();
  const second = await daemon.nextStream();
  assert.equal(second.url.searchParams.get("since"), "0");
  assert.deepEqual(entries, [{ customType: "cci-cursor", data: { seq: 0 } }]);

  const got1 = expectSeq(1);
  second.res.write(
    `id: 1\nevent: record\ndata: ${JSON.stringify({ seq: 1, kind: "ask", lane: "other", to: ["peer:sess-gap"], text: "during disconnect" })}\n\n`,
  );
  await got1;
  assert.deepEqual(seqs, [1]);

  controller.onSessionShutdown();
  await second.closed;

  const resumed = new CciController({
    daemonUrl: daemon.url,
    reconnectMs: 20,
    sendMessage: () => {},
  });
  t.after(() => resumed.onSessionShutdown());
  resumed.onSessionStart(
    makeCtx("sess-gap", [{ type: "custom", customType: "cci-cursor", data: { seq: 25 } }]),
  );
  await daemon.nextPeersRequest();
  const third = await daemon.nextStream();
  assert.equal(third.url.searchParams.get("since"), "25");
});

test("CciController resolves bound lane identity on reconnect when daemon was down at startup", async (t) => {
  const daemon = await startMockDaemon(t);
  daemon.down = true;
  const seqs: number[] = [];
  let waitSeq: ((seq: number) => void) | undefined;
  const expectSeq = (target: number) =>
    new Promise<void>((resolve) => {
      if (seqs.includes(target)) return resolve();
      waitSeq = (seq) => {
        if (seq === target) {
          waitSeq = undefined;
          resolve();
        }
      };
    });

  const controller = new CciController({
    daemonUrl: daemon.url,
    reconnectMs: 20,
    sendMessage: (message) => {
      const seq = message.details.record?.seq;
      if (seq) {
        seqs.push(seq);
        waitSeq?.(seq);
      }
    },
  });
  t.after(() => controller.onSessionShutdown());

  controller.onSessionStart(makeCtx("sess-down"));
  await daemon.nextPeersRequest();
  assert.equal(daemon.streamCount, 0);

  daemon.peers = [{ session: "sess-down", drive: "d1", lane: "worker" }];
  daemon.down = false;

  const conn = await daemon.nextStream();
  assert.equal(conn.url.searchParams.get("peer"), "sess-down");
  assert.equal(conn.url.searchParams.get("drive"), "d1");
  assert.equal(conn.url.searchParams.get("to"), "worker");

  const got15 = expectSeq(15);
  conn.res.write(
    `id: 15\nevent: record\ndata: ${JSON.stringify({ seq: 15, kind: "go", drive: "d1", lane: "root", to: ["worker"], text: "start" })}\n\n`,
  );
  await got15;
  assert.deepEqual(seqs, [15]);
});

test("CciController opens exactly one stream per bound session start", async (t) => {
  const daemon = await startMockDaemon(t);
  daemon.peers = [{ session: "sess-one", drive: "d1", lane: "worker" }];
  let delivered: (() => void) | undefined;
  const got = new Promise<void>((resolve) => {
    delivered = resolve;
  });

  const controller = new CciController({
    daemonUrl: daemon.url,
    reconnectMs: 20,
    sendMessage: () => delivered?.(),
  });
  t.after(() => controller.onSessionShutdown());

  controller.onSessionStart(makeCtx("sess-one"));
  await daemon.nextPeersRequest();
  const conn = await daemon.nextStream();
  assert.equal(conn.url.searchParams.get("peer"), "sess-one");
  assert.equal(conn.url.searchParams.get("drive"), "d1");
  assert.equal(conn.url.searchParams.get("to"), "worker");

  conn.res.write(
    `id: 3\nevent: record\ndata: ${JSON.stringify({ seq: 3, kind: "note", drive: "d1", lane: "root", to: ["worker"], text: "ping" })}\n\n`,
  );
  await got;
  assert.equal(daemon.streamCount, 1);
});

test("CciController reconnects from last seq and deduplicates replayed records", async (t) => {
  const daemon = await startMockDaemon(t);
  const seqs: number[] = [];
  let waitSeq: ((seq: number) => void) | undefined;
  const expectSeq = (target: number) =>
    new Promise<void>((resolve) => {
      if (seqs.includes(target)) {
        resolve();
        return;
      }
      waitSeq = (seq) => {
        if (seq === target) {
          waitSeq = undefined;
          resolve();
        }
      };
    });

  const controller = new CciController({
    daemonUrl: daemon.url,
    reconnectMs: 20,
    sendMessage: (message) => {
      const seq = message.details.record?.seq;
      if (seq) {
        seqs.push(seq);
        waitSeq?.(seq);
      }
    },
  });
  t.after(() => controller.onSessionShutdown());

  controller.onSessionStart(makeCtx("sess-r"));
  await daemon.nextPeersRequest();
  const first = await daemon.nextStream();

  const got10 = expectSeq(10);
  first.res.write(
    `id: 10\nevent: record\ndata: ${JSON.stringify({ seq: 10, kind: "note", lane: "a", text: "first" })}\n\n`,
  );
  await got10;
  first.res.end();

  await daemon.nextPeersRequest();
  const second = await daemon.nextStream();
  assert.equal(second.url.searchParams.get("since"), "10");

  const got11 = expectSeq(11);
  second.res.write(
    `id: 10\nevent: record\ndata: ${JSON.stringify({ seq: 10, kind: "note", lane: "a", text: "first" })}\n\n`,
  );
  second.res.write(
    `id: 11\nevent: record\ndata: ${JSON.stringify({ seq: 11, kind: "note", lane: "a", text: "second" })}\n\n`,
  );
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

  const ask40 = makeRecord({
    seq: 40,
    kind: "ask",
    sender: "other",
    drive: "d1",
    text: "persisted ask",
  });
  controller.onSessionStart(
    makeCtx(
      "sess-b",
      [{ type: "custom_message", customType: "cci", details: { record: ask40 } }],
      (_k, text) => statuses.push(text),
    ),
  );

  await daemon.nextPeersRequest();
  const first = await daemon.nextStream();
  assert.equal(sent.length, 0);
  assert.equal(statuses.at(-1), "cci: 1 ask");
  assert.equal(first.url.searchParams.get("since"), "40");
  assert.equal(first.url.searchParams.get("drive"), null);

  daemon.peers = [{ session: "sess-b", drive: "d1", root: true }];
  controller.onToolResult({
    toolName: "bash",
    isError: false,
    input: { command: "cci announce --drive d1 --lane root" },
  });
  await daemon.nextPeersRequest();
  const rebound = await daemon.nextStream();
  assert.equal(rebound.url.searchParams.get("peer"), "sess-b");
  assert.equal(rebound.url.searchParams.get("drive"), "d1");
  assert.equal(rebound.url.searchParams.get("to"), "root");
  assert.equal(rebound.url.searchParams.get("since"), "40");

  controller.onToolResult({
    toolName: "bash",
    isError: false,
    input: { command: "cci post --kind answer --resolves 40 --text ok" },
  });
  assert.equal(controller.store.closed.has(40), true);
  assert.equal(statuses.at(-1), undefined);

  controller.onSessionShutdown();
  await rebound.closed;
  assert.equal(statuses.at(-1), undefined);
});

test("cciExtension registers renderer, wake handler, /inbox, and /drives against pi API", async (t) => {
  const daemon = await startMockDaemon(t);
  daemon.head = 12;
  daemon.records = [
    {
      seq: 13,
      kind: "ask",
      lane: "other",
      to: ["peer:sess-ext"],
      text: "review PR",
      body: "a\nb\nc",
    },
  ];
  daemon.drives = [{ drive: "release", records: 4 }];

  const prevUrl = process.env.CCI_DAEMON_URL;
  const prevHome = process.env.CCI_HOME;
  const fakeHome = mkdtempSync(join(tmpdir(), "cci-pi-test-"));
  process.env.CCI_DAEMON_URL = daemon.url;
  process.env.CCI_HOME = fakeHome;
  t.after(() => {
    if (prevUrl === undefined) delete process.env.CCI_DAEMON_URL;
    else process.env.CCI_DAEMON_URL = prevUrl;
    if (prevHome === undefined) delete process.env.CCI_HOME;
    else process.env.CCI_HOME = prevHome;
    rmSync(fakeHome, { recursive: true, force: true });
  });

  let renderer: MessageRenderer<CciMessageDetails> | undefined;
  const handlers = new Map<string, (event: unknown, ctx: ExtensionContext) => void>();
  const commands = new Map<string, Omit<RegisteredCommand, "name" | "sourceInfo">>();
  const sent: Array<{ content: string; details: CciMessageDetails }> = [];
  const entries: Array<{ customType: string; data: unknown }> = [];
  let waitSent: (() => void) | undefined;

  const fakePi = {
    registerMessageRenderer<T>(customType: string, fn: MessageRenderer<T>) {
      if (customType === "cci") renderer = fn as unknown as MessageRenderer<CciMessageDetails>;
    },
    on(event: string, fn: (e: unknown, ctx: ExtensionContext) => void) {
      handlers.set(event, fn);
      return () => {};
    },
    registerCommand(name: string, options: Omit<RegisteredCommand, "name" | "sourceInfo">) {
      commands.set(name, options);
    },
    sendMessage(message: { content: string; details: CciMessageDetails }) {
      sent.push(message);
      waitSent?.();
    },
    appendEntry(customType: string, data?: unknown) {
      entries.push({ customType, data });
    },
  } as unknown as ExtensionAPI;

  cciExtension(fakePi);
  assert.ok(renderer);
  assert.ok(commands.has("inbox"));
  assert.ok(commands.has("drives"));

  const fakeTheme = {
    fg: (_c: string, text: string) => text,
    bg: (_c: string, text: string) => text,
    bold: (text: string) => text,
  } as unknown as Theme;

  const rec = makeRecord({
    seq: 13,
    kind: "ask",
    sender: "other",
    to: ["peer:sess-ext"],
    text: "review PR",
    body: "a\nb\nc",
    hasMore: true,
  });
  const renderOpts = (expanded: boolean) => ({
    expanded,
    outputPad: 1,
    keyText: () => "ctrl+o",
    keyHint: (_k: string, d: string) => `ctrl+o ${d}`,
  });
  const collapsedBox = renderer(
    {
      role: "custom",
      customType: "cci",
      content: "raw",
      display: true,
      details: { record: rec },
      timestamp: 0,
    },
    renderOpts(false) as unknown as Parameters<MessageRenderer<CciMessageDetails>>[1],
    fakeTheme,
  );
  assert.ok(collapsedBox);
  assert.ok(collapsedBox.render(80).some((l) => l.includes("+1 lines (ctrl+o to expand)")));
  const expandedBox = renderer(
    {
      role: "custom",
      customType: "cci",
      content: [{ type: "text", text: "fallback" }],
      display: true,
      details: undefined,
      timestamp: 0,
    },
    renderOpts(true) as unknown as Parameters<MessageRenderer<CciMessageDetails>>[1],
    fakeTheme,
  );
  assert.ok(expandedBox);
  assert.ok(expandedBox.render(80).some((l) => l.includes("cci fallback")));

  const renderedOverlays: string[][] = [];
  const selectChoices: string[] = [];
  let inboxPicks = 0;
  let drivePicks = 0;
  const fakeCtx = {
    mode: "tui",
    hasUI: true,
    cwd: process.cwd(),
    sessionManager: {
      getSessionId: () => "sess-ext",
      getBranch: () => [],
    },
    ui: {
      theme: fakeTheme,
      setStatus: () => {},
      notify: () => {},
      select: async (title: string, options: string[]) => {
        selectChoices.push(title);
        if (title.startsWith("cci inbox")) return inboxPicks++ === 0 ? options[0] : undefined;
        return drivePicks++ === 0 ? options[0] : undefined;
      },
      input: async () => undefined,
      custom: async <T>(
        factory: (
          tui: TUI,
          theme: Theme,
          kb: KeybindingsManager,
          done: (result: T) => void,
        ) => Component,
      ) =>
        new Promise<T>((resolve) => {
          const comp = factory(
            { requestRender: () => {} } as unknown as TUI,
            fakeTheme,
            {} as KeybindingsManager,
            resolve,
          );
          renderedOverlays.push([...comp.render(80)]);
          comp.handleInput?.("j");
          comp.handleInput?.("q");
        }),
    },
  } as unknown as ExtensionCommandContext;

  const shutdown = () => handlers.get("session_shutdown")?.({}, fakeCtx);
  t.after(shutdown);

  handlers.get("session_start")?.({}, fakeCtx);
  await daemon.nextPeersRequest();
  const conn = await daemon.nextStream();
  const gotWake = new Promise<void>((resolve) => {
    waitSent = resolve;
  });
  conn.res.write(
    `id: 13\nevent: record\ndata: ${JSON.stringify({ seq: 13, kind: "ask", lane: "other", to: ["peer:sess-ext"], text: "review PR" })}\n\n`,
  );
  await gotWake;
  assert.equal(sent.length, 1);
  assert.deepEqual(entries, [{ customType: "cci-cursor", data: { seq: 12 } }]);

  await commands.get("inbox")!.handler("", fakeCtx);
  await commands.get("drives")!.handler("", fakeCtx);
  assert.ok(selectChoices.some((s) => s.startsWith("cci inbox")));
  assert.ok(selectChoices.includes("cci drives"));
  assert.equal(renderedOverlays.length, 2);
  assert.ok(renderedOverlays[0].some((l) => l.includes("#13")));
  assert.ok(renderedOverlays[1].some((l) => l.includes("cci digest: release")));

  shutdown();
  await conn.closed;
});
