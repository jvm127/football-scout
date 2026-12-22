// Relays messages between the wischeatcode.com/autopilot page and the
// extension's background worker. Only that page can start a run.
(function () {
  const VERSION = chrome.runtime.getManifest().version;
  const toPage = (msg) => window.postMessage(Object.assign({ source: 'wcc-ext' }, msg), window.location.origin);

  let port = null;
  function getPort() {
    if (port) return port;
    port = chrome.runtime.connect({ name: 'autopilot' });
    port.onMessage.addListener((msg) => toPage(msg));
    port.onDisconnect.addListener(() => { port = null; toPage({ type: 'disconnected' }); });
    return port;
  }

  window.addEventListener('message', (ev) => {
    if (ev.source !== window || ev.origin !== window.location.origin) return;
    const d = ev.data;
    if (!d || d.source !== 'wcc-page') return;
    if (d.type === 'ping') { toPage({ type: 'ready', version: VERSION }); return; }
    try {
      getPort().postMessage(d);
    } catch (e) {
      port = null;
      getPort().postMessage(d);
    }
  });

  const announce = () => toPage({ type: 'ready', version: VERSION });
  announce();
  document.addEventListener('DOMContentLoaded', announce);
})();
