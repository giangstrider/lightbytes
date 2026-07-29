// Opens the dashboard in a REAL browser, against a REAL `serve`.
//
// `check_dashboard.js` runs the page's script under node against live payloads,
// which proves the render functions survive the shapes the API produces. It
// cannot see any of this:
//
//   - whether the CSS applies at all, or whether a panel is laid out on top of
//     another one, or sized to zero;
//   - whether the dark-mode block ever matches — a media query that never fires
//     leaves black text on a black background and nothing throws;
//   - whether a button is reachable and whether clicking it does what its label
//     says;
//   - whether the page tries to fetch anything off this host. The rig's grep
//     for `src="https://` catches a literal tag; it does not catch a fetch()
//     composed at runtime, and "no external resources" is a claim about the
//     network, so it is checked at the network.
//
// Driven over the DevTools protocol with no npm dependency: node's global
// WebSocket is enough, and adding puppeteer to a project whose whole point is
// having no build-time dependencies would be an odd place to start.
//
// Screenshots are written for a human to look at. They are evidence, not an
// assertion — the assertions are below, and each one is a specific way the page
// has to be wrong-but-parsing.
//
// Usage: node browser_check.js <base-url> <out-dir>
//   env: CHROME=/path/to/chrome to override discovery

const { spawn } = require("child_process");
const fs = require("fs");
const os = require("os");
const path = require("path");

const [baseUrl, outDir] = process.argv.slice(2);
if (!baseUrl || !outDir) {
  console.error("usage: browser_check.js <base-url> <out-dir>");
  process.exit(2);
}

const CANDIDATES = [
  process.env.CHROME,
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  "/Applications/Chromium.app/Contents/MacOS/Chromium",
  "/usr/bin/google-chrome",
  "/usr/bin/google-chrome-stable",
  "/usr/bin/chromium",
  "/usr/bin/chromium-browser",
  "/snap/bin/chromium",
].filter(Boolean);

const chrome = CANDIDATES.find((p) => { try { fs.accessSync(p, fs.constants.X_OK); return true; }
                                        catch { return false; } });
if (!chrome) {
  // Skipped, not passed. Same rule as the verification venv: a check that
  // quietly does nothing is worse than one that is absent, because the absence
  // is at least visible.
  console.log("SKIP: no Chrome or Chromium found (set CHROME=/path/to/chrome)");
  process.exit(0);
}

const failures = [];
const check = (ok, what) => { if (!ok) failures.push(what); return ok; };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ------------------------------------------------------------------ CDP glue

let nextId = 1;
function connect(url) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const pending = new Map();
    const listeners = [];
    ws.addEventListener("message", (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.id && pending.has(msg.id)) {
        const { resolve: res, reject: rej } = pending.get(msg.id);
        pending.delete(msg.id);
        msg.error ? rej(new Error(msg.error.message)) : res(msg.result);
      } else if (msg.method) {
        for (const fn of listeners) fn(msg);
      }
    });
    ws.addEventListener("error", (e) => reject(e));
    ws.addEventListener("open", () => resolve({
      send(method, params, sessionId) {
        const id = nextId++;
        const frame = { id, method, params: params || {} };
        if (sessionId) frame.sessionId = sessionId;
        ws.send(JSON.stringify(frame));
        return new Promise((res, rej) => pending.set(id, { resolve: res, reject: rej }));
      },
      on(fn) { listeners.push(fn); },
      close() { ws.close(); },
    }));
  });
}

// Chrome writes the port it actually bound; asking for 0 and reading it back is
// the only way two concurrent rigs do not fight over a fixed one.
async function launch() {
  const profile = fs.mkdtempSync(path.join(os.tmpdir(), "lb-chrome-"));
  const proc = spawn(chrome, [
    "--headless=new",
    "--remote-debugging-port=0",
    `--user-data-dir=${profile}`,
    "--no-sandbox",              // required in CI containers; this is a throwaway profile
    "--disable-gpu",
    "--disable-dev-shm-usage",
    "--hide-scrollbars",
    "--no-first-run",
    "--disable-extensions",
    "--force-device-scale-factor=1",
    "about:blank",
  ], { stdio: ["ignore", "ignore", "pipe"] });

  // Chrome's stderr MUST be drained. A piped fd nobody reads fills its 64 KiB buffer and then
  // blocks the writer — and headless Chrome is chatty on stderr (GPU, vulkan, fontconfig), so
  // it could block *before* writing DevToolsActivePort and then never report a port at all.
  // That is what "chrome never reported a debugging port" was in CI: not a slow start, a
  // deadlock against this process. Kept rather than switched to "ignore" because what Chrome
  // said is the only evidence available when the launch does fail.
  let stderr = "";
  proc.stderr.on("data", (chunk) => {
    stderr += chunk;
    if (stderr.length > 64 * 1024) stderr = stderr.slice(-64 * 1024);  // bounded, still drained
  });
  proc.stderr.on("error", () => {});

  // 60s, not 10. A cold headless Chrome on a loaded CI runner genuinely takes longer than ten
  // seconds, and this wait is not the thing under test — a timeout here is a false failure.
  const portFile = path.join(profile, "DevToolsActivePort");
  for (let i = 0; i < 1200; i++) {
    if (fs.existsSync(portFile)) {
      const text = fs.readFileSync(portFile, "utf8").split("\n");
      if (text.length >= 2 && text[0].trim()) {
        return { proc, profile, port: Number(text[0].trim()) };
      }
    }
    if (proc.exitCode !== null) {
      throw new Error(`chrome exited (${proc.exitCode}); its stderr:\n${stderr.trim()}`);
    }
    await sleep(50);
  }
  throw new Error(`chrome never reported a debugging port in 60s; its stderr:\n${stderr.trim()}`);
}

// ------------------------------------------------------------------- the run

(async () => {
  const { proc, profile, port } = await launch();
  const version = await (await fetch(`http://127.0.0.1:${port}/json/version`)).json();
  const browser = await connect(version.webSocketDebuggerUrl);

  const { targetId } = await browser.send("Target.createTarget", { url: "about:blank" });
  const { sessionId } = await browser.send("Target.attachToTarget", { targetId, flatten: true });
  const cmd = (method, params) => browser.send(method, params, sessionId);

  // What the page did wrong, collected as it happens rather than asked for
  // afterwards — an exception that fires during load is gone by the time you
  // could query for it.
  const consoleErrors = [];
  const exceptions = [];
  const offHostRequests = [];
  const failedRequests = [];
  const badResponses = [];
  browser.on((msg) => {
    if (msg.sessionId !== sessionId) return;
    if (msg.method === "Runtime.exceptionThrown") {
      const d = msg.params.exceptionDetails;
      exceptions.push(d.exception?.description || d.text);
    }
    if (msg.method === "Runtime.consoleAPICalled" && msg.params.type === "error") {
      consoleErrors.push(msg.params.args.map((a) => a.description || a.value).join(" "));
    }
    if (msg.method === "Log.entryAdded" && msg.params.entry.level === "error") {
      consoleErrors.push(msg.params.entry.text);
    }
    if (msg.method === "Network.requestWillBeSent") {
      const u = msg.params.request.url;
      if (!/^(https?:\/\/(127\.0\.0\.1|localhost)(:|\/)|data:|about:|blob:)/.test(u)) {
        offHostRequests.push(u);
      }
    }
    if (msg.method === "Network.loadingFailed" && !msg.params.canceled) {
      failedRequests.push(`${msg.params.errorText}`);
    }
    // The console says only "Failed to load resource: 500". Which resource is
    // the entire question, so it is recorded here rather than left to be
    // guessed at from a server log.
    if (msg.method === "Network.responseReceived" && msg.params.response.status >= 400) {
      badResponses.push(`${msg.params.response.status} ${msg.params.response.url}`);
    }
  });

  await cmd("Page.enable");
  await cmd("Runtime.enable");
  await cmd("Log.enable");
  await cmd("Network.enable");
  await cmd("Emulation.setDeviceMetricsOverride",
            { width: 1280, height: 900, deviceScaleFactor: 1, mobile: false });
  // Headless Chrome reports `prefers-color-scheme: dark` by default, so a run
  // that does not say which scheme it wants measures dark twice and concludes
  // the two are identical. Both schemes are emulated explicitly for that reason.
  await cmd("Emulation.setEmulatedMedia",
            { features: [{ name: "prefers-color-scheme", value: "light" }] });

  const evaluate = async (expr) => {
    const r = await cmd("Runtime.evaluate",
                        { expression: expr, returnByValue: true, awaitPromise: true });
    if (r.exceptionDetails) {
      throw new Error(r.exceptionDetails.exception?.description || r.exceptionDetails.text);
    }
    return r.result.value;
  };

  const shoot = async (name) => {
    const { data } = await cmd("Page.captureScreenshot", { format: "png", captureBeyondViewport: true });
    fs.mkdirSync(outDir, { recursive: true });
    const file = path.join(outDir, name);
    fs.writeFileSync(file, Buffer.from(data, "base64"));
    return file;
  };

  const loaded = new Promise((res) => {
    const off = (msg) => { if (msg.method === "Page.loadEventFired") res(); };
    browser.on(off);
  });
  await cmd("Page.navigate", { url: baseUrl });
  await loaded;

  // The page fetches on load and every 2s. Wait for the tables to actually
  // contain something rather than sleeping a fixed amount — a fixed sleep is
  // how this check would start passing on a fast machine and failing on CI.
  let ready = false;
  for (let i = 0; i < 60; i++) {
    ready = await evaluate(
      `!!document.querySelector("#pipelines table") && !!document.querySelector("#jobs table")`);
    if (ready) break;
    await sleep(250);
  }
  check(ready, "the pipelines and jobs panels never rendered a table (still 'loading…')");

  // ---------------------------------------------------------------- 1. layout
  //
  // Nonzero boxes. A stylesheet that fails to apply, a section collapsed to
  // height 0, or a panel pushed off-screen all leave the DOM exactly as
  // check_dashboard.js sees it and are invisible to it.
  const boxes = await evaluate(`(() => {
    const want = ["header", "nav", "#pipelines table", "#jobs table", "main"];
    const out = {};
    for (const sel of want) {
      const el = document.querySelector(sel);
      if (!el) { out[sel] = null; continue; }
      const r = el.getBoundingClientRect();
      out[sel] = { w: Math.round(r.width), h: Math.round(r.height), top: Math.round(r.top) };
    }
    return out;
  })()`);
  for (const [sel, box] of Object.entries(boxes)) {
    check(box !== null, `'${sel}' is not in the document`);
    if (box) check(box.w > 100 && box.h > 10, `'${sel}' has no size: ${JSON.stringify(box)}`);
  }

  const overflow = await evaluate(
    `document.documentElement.scrollWidth - document.documentElement.clientWidth`);
  check(overflow <= 0, `the page scrolls horizontally at 1280px (overflow ${overflow}px)`);

  // ------------------------------------------------------ 2. colours resolve
  //
  // Every colour on this page comes from a custom property. If the :root block
  // did not apply, `var(--ink)` resolves to nothing and the browser falls back
  // to its own defaults — which still *look* like a page, so nothing throws and
  // a DOM check cannot tell.
  const light = await evaluate(`(() => {
    const cs = getComputedStyle(document.body);
    const pill = document.querySelector(".pill");
    return { bg: cs.backgroundColor, ink: cs.color,
             accent: getComputedStyle(document.documentElement).getPropertyValue("--accent").trim(),
             pill: pill ? getComputedStyle(pill).color : null };
  })()`);
  check(light.accent !== "", "--accent did not resolve: the :root custom properties never applied");
  check(light.bg !== light.ink, `body text and background are the same colour (${light.bg})`);
  const lightShot = await shoot("dashboard-light.png");

  // ------------------------------------------------------------ 3. dark mode
  const darkFile = await (async () => {
    await cmd("Emulation.setEmulatedMedia",
              { features: [{ name: "prefers-color-scheme", value: "dark" }] });
    await sleep(150);
    const dark = await evaluate(`(() => {
      const cs = getComputedStyle(document.body);
      return { bg: cs.backgroundColor, ink: cs.color };
    })()`);
    const lum = (rgb) => {
      const m = rgb.match(/\d+/g) || [255, 255, 255];
      return (0.2126 * m[0] + 0.7152 * m[1] + 0.0722 * m[2]) / 255;
    };
    // The failure this exists for: a dark block that never matches leaves the
    // light background in place, and nobody notices until a user with a dark OS
    // opens it.
    check(lum(dark.bg) < 0.3, `prefers-color-scheme: dark left a light background (${dark.bg})`);
    check(lum(dark.ink) > 0.6, `dark mode left dark text (${dark.ink})`);
    check(dark.bg !== light.bg, "dark and light modes render identically");
    const file = await shoot("dashboard-dark.png");
    await cmd("Emulation.setEmulatedMedia", { features: [] });
    await sleep(150);
    return file;
  })();

  // -------------------------------------------------- 4. the tabs really work
  //
  // "Whether clicking it does what its label says" — the click handler being
  // parseable is not the claim.
  const tabbed = await evaluate(`(() => {
    document.getElementById("tab-recon").click();
    const rec = document.getElementById("view-recon");
    const ing = document.getElementById("view-ingestion");
    const vis = (el) => el.getBoundingClientRect().height > 0;
    return { reconVisible: vis(rec), ingestionHidden: !vis(ing),
             selected: document.getElementById("tab-recon").getAttribute("aria-selected") };
  })()`);
  check(tabbed.reconVisible, "clicking 'Reconciliation' did not show the reconciliation view");
  check(tabbed.ingestionHidden, "clicking 'Reconciliation' left the ingestion view visible");
  check(tabbed.selected === "true", "the reconciliation tab did not mark itself selected");

  // The recon form must be usable, not merely present: a control with no size
  // cannot be typed into.
  const form = await evaluate(`(() => {
    const out = {};
    for (const id of ["recon-mode", "recon-table", "recon-go", "recon-inspect"]) {
      const r = document.getElementById(id).getBoundingClientRect();
      out[id] = { w: Math.round(r.width), h: Math.round(r.height) };
    }
    out.modes = [...document.getElementById("recon-mode").options].map((o) => o.value);
    return out;
  })()`);
  for (const id of ["recon-mode", "recon-table", "recon-go", "recon-inspect"]) {
    check(form[id].w > 20 && form[id].h > 10, `'${id}' is not clickable: ${JSON.stringify(form[id])}`);
  }
  check(form.modes.length > 1,
        `the recon mode select was not populated from /api/capabilities: ${JSON.stringify(form.modes)}`);

  // The `.hidden` toggles must actually hide. They are the one place a CSS
  // specificity accident is completely silent: the class is added, the DOM says
  // "hidden", and a rule elsewhere with one more component keeps the element on
  // screen. The operator then sees Left/Right URI boxes while "a pipeline" is
  // selected and cannot tell which side the comparison will use.
  const toggles = await evaluate(`(async () => {
    const h = (id) => Math.round(document.getElementById(id).getBoundingClientRect().height);
    const scope = document.getElementById("recon-scope");
    const shown = {};
    scope.value = "pipeline"; scope.dispatchEvent(new Event("change"));
    await new Promise((r) => setTimeout(r, 100));
    shown.pipelineMode = { left: h("wrap-left"), right: h("wrap-right"), pipe: h("wrap-pipeline") };
    scope.value = "uris"; scope.dispatchEvent(new Event("change"));
    await new Promise((r) => setTimeout(r, 100));
    shown.uriMode = { left: h("wrap-left"), right: h("wrap-right"), pipe: h("wrap-pipeline") };
    scope.value = "pipeline"; scope.dispatchEvent(new Event("change"));
    return shown;
  })()`);
  check(toggles.pipelineMode.left === 0 && toggles.pipelineMode.right === 0,
        `"against a pipeline" still shows the Left/Right URI fields: ${JSON.stringify(toggles.pipelineMode)}`);
  check(toggles.pipelineMode.pipe > 0,
        `"against a pipeline" hid the pipeline picker: ${JSON.stringify(toggles.pipelineMode)}`);
  check(toggles.uriMode.left > 0 && toggles.uriMode.right > 0,
        `"two endpoints I name" did not show the URI fields: ${JSON.stringify(toggles.uriMode)}`);
  check(toggles.uriMode.pipe === 0,
        `"two endpoints I name" still shows the pipeline picker: ${JSON.stringify(toggles.uriMode)}`);

  const reconShot = await shoot("dashboard-recon.png");

  await evaluate(`document.getElementById("tab-ingestion").click()`);

  // ------------------------------------------------- 5. an action button acts
  //
  // The Output button is the safe one to press: it opens a log panel and starts
  // no job, so the rig's state is untouched.
  const logOpened = await evaluate(`(async () => {
    const btn = document.querySelector('#jobs button[data-act="log"]');
    if (!btn) return { found: false };
    const r = btn.getBoundingClientRect();
    btn.click();
    for (let i = 0; i < 40; i++) {
      await new Promise((s) => setTimeout(s, 250));
      const sec = document.getElementById("log-section");
      if (!sec.hidden && document.getElementById("log").textContent.length > 0) {
        return { found: true, w: Math.round(r.width), h: Math.round(r.height),
                 chars: document.getElementById("log").textContent.length,
                 title: document.getElementById("log-title").textContent };
      }
    }
    return { found: true, opened: false, hidden: document.getElementById("log-section").hidden };
  })()`);
  check(logOpened.found, "no job row offered an Output button");
  check(logOpened.chars > 0,
        `clicking Output did not fill the log panel: ${JSON.stringify(logOpened)}`);
  if (logOpened.found && logOpened.w !== undefined) {
    check(logOpened.w > 20 && logOpened.h > 10, "the Output button has no clickable area");
  }
  const logShot = await shoot("dashboard-log.png");

  // ------------------------------------------------- 6. narrow viewport works
  //
  // The header, nav and grid all wrap; whether they do is a CSS claim.
  await cmd("Emulation.setDeviceMetricsOverride",
            { width: 420, height: 900, deviceScaleFactor: 1, mobile: true });
  await sleep(300);
  const narrow = await evaluate(
    `document.documentElement.scrollWidth - document.documentElement.clientWidth`);
  check(narrow <= 1, `the page scrolls horizontally at 420px (overflow ${narrow}px)`);
  const narrowShot = await shoot("dashboard-narrow.png");
  await cmd("Emulation.setDeviceMetricsOverride",
            { width: 1280, height: 900, deviceScaleFactor: 1, mobile: false });

  // ---------------------------------------------------- 7. what it fetched
  await sleep(2500);  // let at least one more poll cycle run
  check(exceptions.length === 0, `uncaught exceptions: ${exceptions.join(" | ")}`);
  check(badResponses.length === 0, `requests the server refused: ${badResponses.join(", ")}`);
  // Reported after the list above, so the useless "Failed to load resource" is
  // never the only thing on screen.
  check(consoleErrors.length === 0, `console errors: ${consoleErrors.join(" | ")}`);
  check(offHostRequests.length === 0,
        `the page requested something off this host: ${offHostRequests.join(", ")}`);
  check(failedRequests.length === 0, `requests failed: ${failedRequests.join(", ")}`);

  browser.close();
  proc.kill("SIGKILL");
  try { fs.rmSync(profile, { recursive: true, force: true }); } catch { /* best effort */ }

  console.log(`   screenshots: ${[lightShot, darkFile, reconShot, logShot, narrowShot]
    .map((f) => path.basename(f)).join(", ")} in ${outDir}`);
  if (failures.length) {
    console.error("browser check FAILED:");
    for (const f of failures) console.error(`  - ${f}`);
    process.exit(1);
  }
  console.log("   browser check passed: layout, dark mode, tabs, a click path, and the network");
})().catch((e) => {
  console.error(`browser check errored: ${e.stack || e}`);
  process.exit(1);
});
