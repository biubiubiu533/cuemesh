import type { Message } from "./api";

interface Environment {
  document?: Document;
  window?: Window;
}

/** Defer the initial session list too, without re-running bootstrap on every focus. */
export function whenVisible(start: () => void, signal: AbortSignal, page = document) {
  if (signal.aborted) return;
  function check() {
    if (page.visibilityState !== "visible") return;
    page.removeEventListener("visibilitychange", check);
    start();
  }
  page.addEventListener("visibilitychange", check, { signal });
  check();
}

/** Merge invalidations and serialize snapshot reads while the document is visible. */
export function visibleRefresh(
  refresh: () => Promise<void>,
  options: Environment & { interval?: () => number } = {},
) {
  const page = options.document ?? document;
  const clock = options.window ?? window;
  let dirty = false;
  let reading = false;
  let disposed = false;
  let failures = 0;
  let timer: number | undefined;
  let polling = false;

  function cancel() {
    clock.clearTimeout(timer);
    timer = undefined;
    polling = false;
  }

  function schedule(delay = 50, poll = false) {
    if (disposed || reading || timer !== undefined || page.visibilityState !== "visible") return;
    polling = poll;
    timer = clock.setTimeout(() => {
      timer = undefined;
      polling = false;
      void flush();
    }, delay);
  }

  function poll() {
    if (!options.interval) return;
    dirty = true;
    schedule(options.interval(), true);
  }

  async function flush() {
    if (disposed || reading || page.visibilityState !== "visible" || !dirty) return;
    dirty = false;
    reading = true;
    try {
      await refresh();
      failures = 0;
    } catch {
      failures = Math.min(failures + 1, 5);
      dirty = true;
    } finally {
      reading = false;
      if (failures) schedule(2000 * 2 ** (failures - 1));
      else if (dirty) schedule();
      else poll();
    }
  }

  function invalidate() {
    dirty = true;
    // Events can bypass a scheduled poll, but cannot defeat failure backoff.
    if (polling) cancel();
    schedule();
  }
  function visibility() {
    cancel();
    invalidate();
  }
  page.addEventListener("visibilitychange", visibility);
  clock.addEventListener("focus", invalidate);
  // The caller already loaded the initial session index during bootstrap.
  poll();
  return {
    invalidate,
    pending: () => dirty || reading,
    retry() {
      dirty = true;
      schedule(2000);
    },
    flushNow() {
      cancel();
      dirty = true;
      return flush();
    },
    dispose() {
      disposed = true;
      cancel();
      page.removeEventListener("visibilitychange", visibility);
      clock.removeEventListener("focus", invalidate);
    },
  };
}

interface MessageSource extends Environment {
  read: () => Promise<{ messages: Message[]; event_cursor: number }>;
  watch: (after: number, receive: (message?: Message, closed?: boolean) => void) => () => void;
  busy: () => boolean;
  replace: (messages: Message[]) => void;
  append: (message: Message) => void;
  failed?: (error: unknown) => void;
}

/** A message sequence is independent of the event cursor, which also counts tool and run events. */
export function visibleMessages(source: MessageSource) {
  const page = source.document ?? document;
  let lastSeq: number | undefined;
  let pendingSeq: number | undefined;
  let close: (() => void) | undefined;
  let generation = 0;
  let disposed = false;

  function disconnect() {
    close?.();
    close = undefined;
  }
  function visibility() {
    if (page.visibilityState !== "visible") disconnect();
  }

  const refresh = visibleRefresh(async () => {
    if (source.busy()) return;
    const started = generation;
    try {
      const snapshot = await source.read();
      if (disposed || started !== generation || source.busy() || page.visibilityState !== "visible") return;
      close ??= source.watch(snapshot.event_cursor ?? -1, receive);
      lastSeq = snapshot.messages.length === 0 ? -1 : snapshot.messages.at(-1)?.seq;
      source.replace(snapshot.messages);
      // A snapshot racing a commit often already includes that message.
      if (pendingSeq !== undefined && lastSeq !== undefined && pendingSeq > lastSeq) refresh.invalidate();
      pendingSeq = undefined;
    } catch (error) {
      if (disposed || started !== generation || source.busy()) return;
      source.failed?.(error);
      throw error;
    }
  }, source);

  function receive(message?: Message, closed?: boolean) {
    if (disposed || !close) return;
    if (closed) {
      disconnect();
      refresh.retry();
      return;
    }
    if (source.busy()) return; // finishRun reconciles the durable result.
    if (!message || message.seq === undefined || lastSeq === undefined || page.visibilityState !== "visible") {
      refresh.invalidate();
      return;
    }
    if (message.seq <= lastSeq) return; // replay of rows already included in the snapshot
    if (refresh.pending()) {
      pendingSeq = Math.max(pendingSeq ?? -1, message.seq);
      return;
    }
    if (message.seq !== lastSeq + 1) {
      refresh.invalidate();
      return;
    }
    lastSeq = message.seq;
    source.append(message);
  }

  page.addEventListener("visibilitychange", visibility);
  refresh.invalidate();
  return {
    finishRun() {
      generation++;
      return refresh.flushNow();
    },
    dispose() {
      disposed = true;
      page.removeEventListener("visibilitychange", visibility);
      refresh.dispose();
      disconnect();
    },
  };
}
