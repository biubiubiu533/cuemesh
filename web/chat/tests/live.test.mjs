import test from "node:test";
import assert from "node:assert/strict";
import { visibleRefresh, visibleMessages, whenVisible } from "../src/visible-refresh.ts";
import { watchSession } from "../src/api.ts";

class Page extends EventTarget {
  visibilityState = "visible";
  show(state) { this.visibilityState = state; this.dispatchEvent(new Event("visibilitychange")); }
}
class Clock extends EventTarget {
  now = 0; next = 0; timers = new Map();
  setTimeout(fn, delay) { const id = ++this.next; this.timers.set(id, { fn, at: this.now + delay }); return id; }
  clearTimeout(id) { this.timers.delete(id); }
  async tick(delay) {
    this.now += delay;
    for (const [id, task] of [...this.timers]) {
      if (task.at <= this.now) { this.timers.delete(id); task.fn(); }
    }
    for (let i = 0; i < 8; i++) await Promise.resolve();
  }
}

test("hidden invalidations, focus and visibility changes merge into one refresh", async () => {
  const document = new Page(), window = new Clock();
  document.show("hidden");
  let reads = 0;
  const refresh = visibleRefresh(async () => { reads++; }, { document, window });
  for (let i = 0; i < 100; i++) refresh.invalidate();
  await window.tick(60000);
  assert.equal(reads, 0);
  assert.equal(window.timers.size, 0);
  document.show("visible");
  window.dispatchEvent(new Event("focus"));
  await window.tick(50);
  assert.equal(reads, 1);
  refresh.dispose();
});

test("periodic reads stop while hidden and resume once; focus bypasses a slow poll", async () => {
  const document = new Page(), window = new Clock();
  let reads = 0;
  const refresh = visibleRefresh(async () => { reads++; }, { document, window, interval: () => 15000 });
  refresh.invalidate(); await window.tick(50);
  window.dispatchEvent(new Event("focus")); await window.tick(50);
  assert.equal(reads, 2);
  document.show("hidden"); await window.tick(90000);
  assert.equal(reads, 2);
  assert.equal(window.timers.size, 0);
  document.show("visible"); await window.tick(50);
  assert.equal(reads, 3);
  refresh.dispose(); await window.tick(90000);
  assert.equal(reads, 3);
});

test("invalidations during an in-flight read wait for visibility without overlap", async () => {
  const document = new Page(), window = new Clock();
  let finish, reads = 0;
  const refresh = visibleRefresh(async () => { reads++; await new Promise((resolve) => { finish = resolve; }); }, { document, window });
  refresh.invalidate(); await window.tick(50);
  for (let i = 0; i < 100; i++) refresh.invalidate();
  document.show("hidden"); finish(); await window.tick(10000);
  assert.equal(reads, 1);
  document.show("visible"); await window.tick(50);
  assert.equal(reads, 2);
  refresh.dispose(); finish(); await window.tick(50000);
  assert.equal(window.timers.size, 0);
});

test("failed refreshes back off and disposal cancels retry", async () => {
  const document = new Page(), window = new Clock();
  let reads = 0;
  const refresh = visibleRefresh(async () => { reads++; throw Error("offline"); }, { document, window });
  refresh.invalidate(); await window.tick(50);
  for (let i = 0; i < 100; i++) refresh.invalidate();
  await window.tick(1999); assert.equal(reads, 1);
  await window.tick(1); assert.equal(reads, 2);
  await window.tick(3999); assert.equal(reads, 2);
  refresh.dispose(); await window.tick(10000); assert.equal(reads, 2);
});

test("session event payloads become message deltas; malformed data requests a snapshot", (t) => {
  let stream;
  const previous = globalThis.EventSource;
  t.after(() => {
    if (previous === undefined) delete globalThis.EventSource;
    else globalThis.EventSource = previous;
  });
  globalThis.EventSource = class extends EventTarget {
    constructor(url) { super(); this.url = url; stream = this; }
    close() { this.closed = true; }
  };
  const changes = [], pacing = [];
  const close = watchSession("session", 12, (message) => changes.push(message), (ms) => pacing.push(ms));
  const emit = (type, data) => stream.dispatchEvent(new MessageEvent(type, { data }));
  const message = { id: "message", session_id: "session", role: "user", content: "hello", created_at: "now", seq: 0 };
  emit("message.created", JSON.stringify({ message }));
  emit("message.created", "invalid");
  emit("message.created", JSON.stringify({ message: { ...message, session_id: "other" } }));
  emit("message.created", JSON.stringify({ message: { ...message, seq: -1 } }));
  emit("message.created", JSON.stringify({ message_id: "other", message }));
  emit("session.imported", "{}");
  emit("live.config", JSON.stringify({ keepalive_ms: 30000 }));
  emit("live.config", JSON.stringify({ keepalive_ms: -1 }));
  emit("live.config", "bad");
  assert.equal(stream.url, "/api/v1/sessions/session/events?after=12&message_deltas=true");
  assert.deepEqual(changes, [message, undefined, undefined, undefined, undefined, undefined]);
  assert.deepEqual(pacing, [30000]);
  close(); assert.equal(stream.closed, true);
  emit("message.created", JSON.stringify({ message }));
  emit("live.config", JSON.stringify({ keepalive_ms: 15000 }));
  assert.equal(changes.length, 6);
  assert.deepEqual(pacing, [30000]);
  assert.equal(stream.onerror, null);
});

test("a hidden launch waits for visibility, then the initial snapshot counts as the first poll", async () => {
  const document = new Page(), window = new Clock();
  document.show("hidden");
  let reads = 0;
  const stop = new AbortController(), cancelled = new AbortController();
  whenVisible(() => { reads++; }, stop.signal, document);
  whenVisible(() => { reads += 100; }, cancelled.signal, document);
  cancelled.abort();
  assert.equal(reads, 0);
  document.show("visible");
  assert.equal(reads, 1);
  const refresh = visibleRefresh(async () => { reads++; }, { document, window, interval: () => 15000 });
  await window.tick(14999);
  assert.equal(reads, 1);
  await window.tick(1);
  assert.equal(reads, 2);
  document.show("hidden");
  document.show("visible");
  await window.tick(50);
  assert.equal(reads, 3);
  refresh.dispose();
});

function watchedThread() {
  const document = new Page(), window = new Clock();
  const message = (seq) => ({ id: String(seq), seq, content: String(seq) });
  const data = { reads: 0, watching: [], closes: 0, history: [], busy: false, next: [message(0)] };
  const thread = visibleMessages({
    document, window,
    busy: () => data.busy,
    read: async () => {
      data.reads++;
      return { messages: data.next, event_cursor: data.reads * 10 };
    },
    watch: (cursor, receive) => {
      data.watching.push(cursor);
      data.receive = receive;
      return () => { data.closes++; };
    },
    replace: (messages) => { data.history = messages; },
    append: (message) => { data.history = [...data.history, message]; },
  });
  return { thread, document, window, message, data };
}

test("contiguous message sequences append, replays deduplicate, gaps require a single snapshot", async () => {
  const { thread, window, message, data } = watchedThread();
  await window.tick(50);
  assert.deepEqual(data.watching, [10]);
  data.receive(message(0));
  data.receive(message(1));
  data.receive(message(1));
  await window.tick(500);
  assert.equal(data.reads, 1);
  assert.deepEqual(data.history.map((m) => m.seq), [0, 1]);
  data.receive(message(3));
  data.receive(message(4));
  assert.deepEqual(data.history.map((m) => m.seq), [0, 1]);
  data.next = [0, 1, 2, 3, 4].map(message);
  await window.tick(50);
  assert.equal(data.reads, 2);
  assert.deepEqual(data.history, data.next);
  assert.deepEqual(data.watching, [10]);
  thread.dispose();
  data.receive(message(5));
  assert.equal(data.history.length, 5);
  assert.equal(data.closes, 1);
});

test("hidden run completion and queued events merge with focus on return", async () => {
  const { thread, document, window, message, data } = watchedThread();
  await window.tick(50);
  data.busy = true;
  data.receive(message(1));
  document.show("hidden");
  assert.equal(data.closes, 1);
  data.next = [0, 1, 2].map(message);
  data.busy = false;
  await thread.finishRun();
  for (let i = 0; i < 100; i++) data.receive();
  await window.tick(60000);
  assert.equal(data.reads, 1);
  assert.equal(data.history.length, 1);
  document.show("visible");
  window.dispatchEvent(new Event("focus"));
  await window.tick(50);
  assert.equal(data.reads, 2);
  assert.equal(data.history.length, 3);
  assert.deepEqual(data.watching, [10, 20]);
  thread.dispose();
});

test("a terminal stream disconnect reopens from a fresh cursor only when visible", async () => {
  const { thread, document, window, data } = watchedThread();
  await window.tick(50);
  data.receive(undefined, true);
  await window.tick(1999);
  assert.equal(data.reads, 1);
  document.show("hidden");
  await window.tick(60000);
  assert.equal(data.closes, 1);
  assert.equal(data.reads, 1);
  document.show("visible");
  await window.tick(50);
  assert.deepEqual(data.watching, [10, 20]);
  thread.dispose();
});

test("visible run completion flushes pending invalidations once", async () => {
  const { thread, window, data, message } = watchedThread();
  await window.tick(50);
  data.busy = true;
  data.receive(message(1));
  data.receive(message(2));
  data.next = [0, 1, 2].map(message);
  data.busy = false;
  await thread.finishRun();
  await window.tick(500);
  assert.equal(data.reads, 2);
  assert.deepEqual(data.history, data.next);
  thread.dispose();
});

test("message events racing a snapshot only refetch if the snapshot missed them", async () => {
  const { thread, window, data, message } = watchedThread();
  await window.tick(50);
  data.next = [0, 1].map(message);
  const completed = thread.finishRun();
  data.receive(message(1));
  await completed;
  await window.tick(500);
  assert.equal(data.reads, 2);
  const second = thread.finishRun();
  data.receive(message(2));
  await second;
  data.next = [0, 1, 2].map(message);
  await window.tick(50);
  assert.equal(data.reads, 4);
  assert.deepEqual(data.history, data.next);
  thread.dispose();
});

test("a read completing in the background cannot open a hidden subscription", async () => {
  const document = new Page(), window = new Clock();
  let resolve, watches = 0;
  const thread = visibleMessages({
    document, window, busy: () => false,
    read: () => new Promise((done) => { resolve = done; }),
    watch: () => { watches++; return () => {}; },
    replace() {}, append() {},
  });
  await window.tick(50);
  document.show("hidden");
  resolve({ messages: [], event_cursor: -1 });
  await window.tick(5000);
  assert.equal(watches, 0);
  document.show("visible");
  await window.tick(50);
  resolve({ messages: [], event_cursor: -1 });
  await window.tick(1);
  assert.equal(watches, 1);
  thread.dispose();
});
