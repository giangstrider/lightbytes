// Exercises the dashboard's render path against REAL API payloads.
//
// This is not a substitute for opening it in a browser, and it does not claim to
// be: it cannot see layout, CSS or whether a click target is reachable. What it
// does cover is the part most likely to be silently wrong and least likely to be
// noticed — a render function that throws on a payload shape the server actually
// produces, leaving a panel permanently stuck on "loading…".
//
// The payloads are dumped from a live `serve` by run_control_rig.sh rather than
// written here, for the same reason the Parquet writer is checked by pyarrow
// reading it back: a fixture I author can only confirm what I already believed.
//
// Usage: node check_dashboard.js <dashboard.html> <payload-dir>
//   payload-dir must contain pipelines.json, jobs.json, status.json,
//   capabilities.json

const fs = require("fs");
const path = require("path");

const [htmlPath, payloadDir] = process.argv.slice(2);
if (!htmlPath || !payloadDir) {
  console.error("usage: check_dashboard.js <dashboard.html> <payload-dir>");
  process.exit(2);
}

const html = fs.readFileSync(htmlPath, "utf8");
const scripts = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map((m) => m[1]);
if (scripts.length !== 1) {
  console.error(`expected exactly 1 inline script, found ${scripts.length}`);
  process.exit(1);
}

const payload = (name) =>
  JSON.parse(fs.readFileSync(path.join(payloadDir, name), "utf8"));
const pipelines = payload("pipelines.json");
const jobs = payload("jobs.json");
const status = payload("status.json");
const capabilities = payload("capabilities.json");

// The element ids the page addresses. Kept explicit so a renamed id fails here
// rather than silently rendering into nothing: assigning innerHTML to undefined
// throws, but a stub that invents elements on demand would swallow it.
const ids = [
  "subtitle", "clock", "caps", "banner", "jobs", "log", "log-section", "log-title",
  "tab-ingestion", "tab-recon", "view-ingestion", "view-recon",
  "pipelines",
  "recon-scope", "recon-pipeline", "recon-mode", "recon-table", "recon-left",
  "recon-right", "recon-right-table", "recon-where", "recon-go", "recon-inspect",
  "recon-endpoints", "recon-results",
  "wrap-pipeline", "wrap-left", "wrap-right",
  "opt-explain", "opt-keyless", "opt-all", "opt-repair",
];

const elements = {};
const makeElement = (id) => ({
  id,
  innerHTML: "",
  textContent: "",
  value: "",
  hidden: false,
  scrollTop: 0,
  scrollHeight: 0,
  clientHeight: 0,
  dataset: {},
  addEventListener() {},
  insertAdjacentHTML(_where, text) { this.innerHTML += text; },
  closest() { return null; },
  // The page toggles sections and tab state through these.
  classList: { toggle() {}, add() {}, remove() {}, contains: () => false },
  setAttribute() {},
  options: [],
});
for (const id of ids) elements[id] = makeElement(id);

const missing = new Set();
global.document = {
  hidden: false,
  getElementById(id) {
    if (!elements[id]) { missing.add(id); return makeElement(id); }
    return elements[id];
  },
  addEventListener() {},
};

// Serves the real payloads, and 404s anything the page asks for that the rig did
// not capture — so a request to an endpoint that does not exist is visible.
const requested = [];
global.fetch = async (url) => {
  requested.push(url);
  const body =
    url === "/api/pipelines" ? pipelines :
    url.startsWith("/api/jobs?") || url === "/api/jobs" ? jobs :
    /^\/api\/pipelines\/\d+\/status$/.test(url) ? status :
    url === "/api/capabilities" ? capabilities :
    null;
  return {
    ok: body !== null,
    status: body === null ? 404 : 200,
    text: async () => (body === null ? '{"error":"not captured"}' : JSON.stringify(body)),
  };
};

// The page arms a poll on load. Neutralised: this checks one render, not a loop.
global.setInterval = () => 0;
global.window = global;

const failures = [];
const check = (ok, what) => { if (!ok) failures.push(what); };

try {
  // Indirect eval so the script runs in global scope, as it would in a page.
  new Function(scripts[0])();
} catch (e) {
  console.error(`the dashboard script threw on load: ${e.stack}`);
  process.exit(1);
}

// refresh() is async and fired at load; give its promises a chance to settle,
// including the per-pipeline status fetches chained after the first two.
setTimeout(() => {
  const pipeHtml = elements["pipelines"].innerHTML;
  const jobHtml = elements["jobs"].innerHTML;

  check(missing.size === 0, `page addressed unknown element ids: ${[...missing]}`);
  check(!pipeHtml.includes("loading"), "the pipelines panel never left its loading state");
  check(!jobHtml.includes("loading"), "the jobs panel never left its loading state");
  check(elements["banner"].innerHTML === "",
        `an error banner was rendered: ${elements["banner"].innerHTML}`);

  // Every pipeline the API returned must appear by name, and its live status
  // must have reached the row — that second part is the chained fetch, which is
  // exactly the sequencing a stub could get wrong.
  for (const p of pipelines.pipelines) {
    check(pipeHtml.includes(p.name), `pipeline '${p.name}' is not rendered`);
  }
  if (pipelines.pipelines.length) {
    check(pipeHtml.includes(status.lag_human),
          `live lag '${status.lag_human}' did not reach the pipeline row`);
    // Start and Stop are mutually exclusive — a pipeline with a live `run` job
    // offers Stop — so assert the always-present actions plus exactly one of the
    // pair, rather than pinning whichever state the rig happened to leave.
    check(pipeHtml.includes("Snapshot") && pipeHtml.includes("Check") &&
          pipeHtml.includes("Reconcile"), "the pipeline actions are missing");
    check(pipeHtml.includes("Start") !== pipeHtml.includes("Stop"),
          "a pipeline row offers both Start and Stop, or neither");
  }

  // Jobs, including the states that only a real run produces.
  for (const j of jobs.jobs.slice(0, 40)) {
    check(jobHtml.includes(`#${j.id}`), `job ${j.id} is not rendered`);
  }
  const states = new Set(jobs.jobs.map((j) => j.state));
  if (states.has("signalled")) {
    check(jobHtml.includes("signal"), "a signalled job did not render as a signal");
  }
  if (states.has("exited")) {
    check(jobHtml.includes("exit "), "an exited job did not render its exit code");
  }
  // A recon verdict must survive as itself. Collapsing mismatch and
  // incomparable into "failed" is the mistake DESIGN §17.9 names, and the
  // dashboard is the last place it could happen.
  for (const j of jobs.jobs) {
    if (j.recon) {
      check(jobHtml.includes(j.recon.verdict),
            `recon verdict '${j.recon.verdict}' was not rendered as itself`);
    }
  }

  // Both axes have to be rendered, not just ingestion.
  const reconHtml = elements["recon-results"].innerHTML;
  const reconRuns = jobs.jobs.filter((j) => j.verb === "recon" || j.verb === "inspect");
  for (const j of reconRuns.slice(0, 10)) {
    check(reconHtml.includes(`#${j.id}`),
          `reconciliation run ${j.id} is not in the results panel`);
    if (j.recon) {
      check(reconHtml.includes(j.recon.verdict),
            `recon verdict '${j.recon.verdict}' missing from the results panel`);
    }
  }
  if (!reconRuns.length) {
    check(reconHtml.includes("No comparison"), "the results panel has no empty state");
  }

  // What is offered must match what this build can do. Offering an endpoint the
  // machine cannot load is a lie the page tells confidently.
  const modeCount = elements["recon-mode"].innerHTML.match(/<option/g)?.length || 0;
  check(modeCount === capabilities.recon_modes.length,
        `recon offers ${modeCount} modes, capabilities report ${capabilities.recon_modes.length}`);
  const endpointText = elements["recon-endpoints"].textContent || "";
  for (const e of capabilities.recon_endpoints) {
    check(endpointText.includes(e), `endpoint '${e}' is not shown as available`);
  }
  // Parquet has a BUILT-IN reader, so it is offered unconditionally — that is the
  // point of it existing, since the static binary can dlopen nothing. The
  // formats with no built-in reader are the ones that must not be offered when
  // libduckdb did not load: presenting an operator a comparison this binary can
  // never run is the lie /api/capabilities exists to prevent.
  //
  // This assertion used to name parquet, and it is what CI caught when the
  // capability changed — a developer machine with libduckdb installed satisfies
  // `duckdb || !offered` either way, so it can only fail where DuckDB is absent.
  for (const gated of ["iceberg", "xlsx", "json"]) {
    check(capabilities.duckdb || !endpointText.includes(gated),
          `${gated} is offered although libduckdb is not loadable here`);
  }
  check(endpointText.includes("parquet"),
        "parquet is not offered, although its reader is built in");

  // The pipeline row must say what it connects, or the operator has to open the
  // TOML to find out.
  for (const p of pipelines.pipelines) {
    if (p.source) check(pipeHtml.includes(p.source), `source '${p.source}' not shown`);
    if (p.sink) check(pipeHtml.includes(p.sink), `sink '${p.sink}' not shown`);
  }

  check(requested.includes("/api/capabilities"), "the page never asked what this build supports");
  check(requested.includes("/api/pipelines"), "the page never asked for pipelines");
  check(requested.some((u) => u.startsWith("/api/jobs")), "the page never asked for jobs");
  check(requested.some((u) => /status$/.test(u)), "the page never asked for live status");

  if (failures.length) {
    console.error("dashboard render check FAILED:");
    for (const f of failures) console.error(`  - ${f}`);
    process.exit(1);
  }
  console.log(`dashboard render check passed ` +
              `(${pipelines.pipelines.length} pipeline(s), ${jobs.jobs.length} job(s), ` +
              `${reconRuns.length} recon run(s), ${requested.length} request(s))`);
}, 200);
