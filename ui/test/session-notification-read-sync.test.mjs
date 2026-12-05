import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { runInNewContext } from "node:vm";

const root = new URL("../", import.meta.url);

function workerHarness(notifications, supported = true) {
  const listeners = new Map();
  const registration = {
    scope: "https://example.test/",
    ...(supported ? { getNotifications: async () => notifications } : {}),
    showNotification: async () => {},
  };
  const self = {
    location: { href: "https://example.test/sw.js" },
    registration,
    addEventListener(type, listener) { listeners.set(type, listener); },
  };
  runInNewContext(readFileSync(new URL("public/sw.js", root), "utf8"), {
    self, URL, URLSearchParams, Date, Promise, Response,
  });
  return async (data, sourceUrl = "https://example.test/chat/claire/one") => {
    let pending;
    listeners.get("message")({
      data,
      source: { url: sourceUrl },
      waitUntil(value) { pending = value; },
    });
    if (pending) await pending;
  };
}

function notification(tag, url, deliveredAt = 10) {
  return {
    tag, data: { url, deliveredAt }, closed: false,
    close() { this.closed = true; },
  };
}

const viewed = {
  type: "openclaw-session-viewed",
  sessionKey: "agent:claire:one",
  gatewayUrl: "wss://example.test",
  pathname: "/chat/claire/one",
  viewedAt: 20,
};

test("closes only previously delivered notifications for the viewed session and Gateway", async () => {
  const own = notification("openclaw-agent-finished-1", "chat/claire/one#gatewayUrl=wss%3A%2F%2Fexample.test");
  const mention = notification("openclaw-mention-1", "chat/claire/one#gatewayUrl=wss%3A%2F%2Fexample.test");
  const sibling = notification("openclaw-agent-finished-2", "chat/claire/two#gatewayUrl=wss%3A%2F%2Fexample.test");
  const remote = notification("openclaw-agent-finished-3", "chat/claire/one#gatewayUrl=wss%3A%2F%2Fremote.test");
  const newer = notification("openclaw-agent-finished-4", "chat/claire/one#gatewayUrl=wss%3A%2F%2Fexample.test", 30);
  const approval = notification("openclaw-approval-1", "chat/claire/one#gatewayUrl=wss%3A%2F%2Fexample.test");
  await workerHarness([own, mention, sibling, remote, newer, approval])(viewed);
  assert.deepEqual([own.closed, mention.closed, sibling.closed, remote.closed, newer.closed, approval.closed],
    [true, true, false, false, false, false]);
});

test("does nothing for an out-of-scope sender or unsupported notification API", async () => {
  const own = notification("openclaw-agent-finished-1", "chat/claire/one#gatewayUrl=wss%3A%2F%2Fexample.test");
  await workerHarness([own])(viewed, "https://other.test/chat/claire/one");
  assert.equal(own.closed, false);
  await workerHarness([own], false)(viewed);
  assert.equal(own.closed, false);
});

test("client announces only a visible committed, connected session and retries on focus", () => {
  const posted = [];
  const listeners = new Map();
  const swListeners = new Map();
  let tick;
  const shell = {
    routeState: {
      committedRouteId: "chat",
      committedSessionKey: "agent:claire:one",
      committedLocation: { pathname: "/chat/claire/one" },
    },
    context: { gateway: {
      connection: { gatewayUrl: "wss://example.test" },
      snapshot: { phase: "connected" },
    } },
  };
  const document = {
    visibilityState: "visible",
    querySelector() { return shell; },
    addEventListener(type, listener) { listeners.set(type, listener); },
  };
  const navigator = { serviceWorker: {
    controller: { postMessage(value) { posted.push(value); } },
    addEventListener(type, listener) { swListeners.set(type, listener); },
  } };
  runInNewContext(readFileSync(new URL("public/session-notification-read-sync.js", root), "utf8"), {
    navigator, document, window: { addEventListener(type, listener) { listeners.set(type, listener); } },
    setInterval(listener) { tick = listener; }, Date, JSON,
  });
  assert.equal(posted.length, 1);
  tick();
  assert.equal(posted.length, 1);
  shell.routeState.committedSessionKey = "agent:claire:two";
  shell.routeState.committedLocation.pathname = "/chat/claire/two";
  tick();
  assert.equal(posted.length, 2);
  document.visibilityState = "hidden";
  listeners.get("visibilitychange")();
  document.visibilityState = "visible";
  listeners.get("focus")();
  assert.equal(posted.length, 3);
  shell.context.gateway.snapshot.phase = "stopped";
  shell.routeState.committedSessionKey = "agent:claire:three";
  tick();
  assert.equal(posted.length, 3);
  assert.equal(typeof swListeners.get("controllerchange"), "function");
});
