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
//   payload-dir must contain pipelines.json, jobs.json, status.json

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

// The element ids the page addresses. Kept explicit so a renamed id fails here
// rather than silently rendering into nothing: assigning innerHTML to undefined
// throws, but a stub that invents elements on demand would swallow it.
const ids = [
  "subtitle", "clock", "banner", "pipelines", "jobs", "log", "log-section",
  "log-title", "recon-pipeline", "recon-mode", "recon-table", "recon-go",
  "recon-note",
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
    check(pipeHtml.includes("Start") && pipeHtml.includes("Snapshot"),
          "the pipeline actions are missing");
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
              `${requested.length} request(s))`);
}, 200);
