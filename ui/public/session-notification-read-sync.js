// Browser notifications are cleared only after a connected, committed session is visible.
(() => {
  if (!navigator.serviceWorker) return;
  let lastSent = "";
  function syncViewedSession() {
    if (document.visibilityState !== "visible") {
      lastSent = "";
      return;
    }
    const shell = document.querySelector("openclaw-app-shell");
    const state = shell?.routeState;
    const gateway = shell?.context?.gateway;
    const sessionKey = state?.committedSessionKey;
    const gatewayUrl = gateway?.connection?.gatewayUrl;
    const pathname = state?.committedLocation?.pathname;
    if (
      !["chat", "dashboard"].includes(state?.committedRouteId) ||
      !sessionKey ||
      gateway?.snapshot?.phase !== "connected" ||
      !gatewayUrl ||
      !pathname ||
      !navigator.serviceWorker.controller
    ) return;
    const signature = JSON.stringify([sessionKey, gatewayUrl, pathname]);
    if (signature === lastSent) return;
    lastSent = signature;
    navigator.serviceWorker.controller.postMessage({
      type: "openclaw-session-viewed",
      sessionKey,
      gatewayUrl,
      pathname,
      viewedAt: Date.now(),
    });
  }
  document.addEventListener("visibilitychange", syncViewedSession);
  window.addEventListener("focus", () => {
    lastSent = "";
    syncViewedSession();
  });
  navigator.serviceWorker.addEventListener("controllerchange", () => {
    lastSent = "";
    syncViewedSession();
  });
  setInterval(syncViewedSession, 1000);
  syncViewedSession();
})();
