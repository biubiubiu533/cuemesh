// Run headlessly with node --experimental-strip-types --test tests/run-control.mjs
import assert from "node:assert/strict";
import test from "node:test";
import { api, watchRun, watchSession } from "../src/api.ts";
import { applyRunControl } from "../src/run-control.ts";
import { visibleMessages, visibleRefresh } from "../src/visible-refresh.ts";

test("control actions share the run path, send a stable key and never inject an actor", async (t) => {
  const seen = [];
  t.mock.method(globalThis, "fetch", async (url, init) => {
    seen.push({ url, init });
    return Response.json({ outcome: "answered", seq: 2 });
  });
  const signal = { kind: "answer", payload: { request_id: "q", content: { confirmed: false } } };
  const response = await api.control("r/1", signal, "stable");
  assert.equal(response.outcome, "answered");
  assert.equal(seen[0].url, "/api/v1/runs/r%2F1/control");
  assert.equal(seen[0].init.method, "POST");
  assert.deepEqual(JSON.parse(seen[0].init.body), { ...signal, source: "web-chat", idempotency_key: "stable" });
  await api.controls("r/1", 2);
  assert.equal(seen[1].url, "/api/v1/runs/r%2F1/control?after=2");
  assert.equal(seen[1].init.cache, "no-store");
  await api.control("r/1", {kind:"takeover"}, "hold", "desktop");
  assert.equal(JSON.parse(seen[2].init.body).source, "desktop");
});

test("control events never become assistant text or trigger automatic replies", async (t) => {
  const previous = globalThis.EventSource;
  t.after(() => { globalThis.EventSource = previous; });
  let stream;
  globalThis.EventSource = class extends EventTarget {
    constructor() { super(); stream = this; }
    close() {}
  };
  const controls = [];
  const watching = watchRun("r", new AbortController().signal, () => assert.fail("unexpected chat delta"),
    event => controls.push(event));
  for (const type of ["prompt.input.requested", "prompt.input.resolved", "prompt.control", "prompt.steer.delivery"]) {
    stream.dispatchEvent(new MessageEvent(type, { data: '{"run_id":"r"}' }));
  }
  stream.dispatchEvent(new Event("prompt.completed"));
  await watching;
  assert.deepEqual(controls.map(c => c.type), ["prompt.input.requested", "prompt.input.resolved", "prompt.control", "prompt.steer.delivery"]);
  stream.dispatchEvent(new MessageEvent("prompt.control", { data: '{"run_id":"r"}' }));
  assert.equal(controls.length, 4);
});

test("control replay stays scoped to a run and hidden completion coalesces with focus", async (t) => {
  const previous = globalThis.EventSource;
  t.after(() => { globalThis.EventSource = previous; });
  const streams = [];
  globalThis.EventSource = class extends EventTarget {
    constructor(url) { super(); this.url = url; streams.push(this); }
    close() { this.closed = true; }
    emit(type, cursor, data) {
      this.dispatchEvent(new MessageEvent(type, { lastEventId: String(cursor), data: JSON.stringify(data) }));
    }
  };
  t.mock.method(globalThis, "fetch", () => assert.fail("a control notification triggered a network read"));
  const page = Object.assign(new EventTarget(), { visibilityState: "visible" });
  const timers = new Map();
  let timer = 0;
  const clock = Object.assign(new EventTarget(), {
    setTimeout(fn, delay) { timers.set(++timer, { fn, delay }); return timer; },
    clearTimeout(id) { timers.delete(id); },
  });
  async function flushVisible() {
    for (const [id, { fn, delay }] of [...timers]) {
      if (delay <= 50) { timers.delete(id); fn(); }
    }
    for (let n = 0; n < 6; n++) await Promise.resolve();
  }
  const environment = { document: page, window: clock };
  const visibility = (state) => { page.visibilityState = state; page.dispatchEvent(new Event("visibilitychange")); };
  let reads = 0, indexes = 0, busy = false, pending = { runId: "r" };
  const index = visibleRefresh(async () => { indexes++; }, { ...environment, interval: () => 15000 });
  const thread = visibleMessages({
    ...environment,
    busy: () => busy,
    read: async () => ({ messages: [], event_cursor: ++reads * 10 }),
    watch: (cursor, receive) => watchSession("s", cursor, receive),
    replace: () => {},
    append: () => assert.fail("a run event was treated as a message"),
  });
  t.after(() => { thread.dispose(); index.dispose(); });
  await flushVisible();
  const session = streams[0];
  busy = true;
  const watching = watchRun("r", new AbortController().signal, () => assert.fail("unexpected text"),
    event => { pending = applyRunControl(pending, event); });
  const run = streams[1];
  visibility("hidden");
  assert.equal(session.closed, true);
  assert.ok(!run.closed);
  run.emit("prompt.input.requested", 100, { run_id: "foreign", request_id: "wrong" });
  run.emit("prompt.input.requested", 12, { run_id: "r", request_id: "q" });
  run.emit("prompt.approval.requested", 15, { run_id: "r", approval_id: "a" });
  run.emit("prompt.input.resolved", 20, { run_id: "r", request_id: "old" });
  assert.equal(pending.question.request_id, "q");
  for (let i = 1; i <= 100; i++) run.emit("prompt.control", 20 + i, { run_id: "r", seq: i });
  run.emit("prompt.control", 125, { run_id: "r", seq: 3 });
  run.emit("prompt.input.resolved", 130, { run_id: "r", request_id: "q" });
  run.emit("prompt.input.requested", 12, { run_id: "r", request_id: "q" });
  run.emit("prompt.steer.delivery", 134, { run_id: "r", input_id: "i", reason: "next_turn_accepted" });
  assert.equal(pending.question, undefined);
  assert.equal(pending.approval.approval_id, "a");
  assert.equal(pending.lastControl.seq, 100);
  assert.equal(pending.lastDelivery.reason, "next_turn_accepted");
  run.emit("prompt.completed", 135, { run_id: "r" });
  await watching;
  busy = false;
  await thread.finishRun();
  assert.equal(run.closed, true);
  assert.deepEqual([reads, indexes, timers.size], [1, 0, 0]);
  visibility("visible");
  for (let i = 0; i < 10; i++) clock.dispatchEvent(new Event("focus"));
  await flushVisible();
  assert.deepEqual([reads, indexes, streams.length], [2, 1, 3]);
  assert.match(streams[2].url, /after=20&message_deltas=true$/);
  thread.dispose();
  index.dispose();
  assert.equal(timers.size, 0);
});
