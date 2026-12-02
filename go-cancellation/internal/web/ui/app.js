// Presentation only: the server classifies every event, this file just renders them.
"use strict";

const $ = (id) => document.getElementById(id);
let scenarios = [];
let controller = null; // AbortController for the run in progress

async function loadScenarios() {
  const resp = await fetch("/api/scenarios");
  scenarios = await resp.json();
  $("scenario").replaceChildren(...scenarios.map((s) => new Option(s.name, s.name)));
  showDescription();
}

function selectedScenario() {
  return scenarios.find((s) => s.name === $("scenario").value);
}

function showDescription() {
  const s = selectedScenario();
  $("description").textContent = s ? s.description : "";
  const notes = [];
  if (s && s.knobs.clientCancelAfter) notes.push(`The client will cancel automatically after ${s.knobs.clientCancelAfter}.`);
  if (s && s.knobs.clientTimeout) {
    notes.push(`The client gives up after ${s.knobs.clientTimeout}` +
      (s.knobs.propagateDeadline ? `, and sends that deadline to the server in ${DEADLINE_HEADER}.` : ", without telling the server."));
  }
  if (s && s.knobs.shutdownServerAfter) {
    notes.push(`The client asks the server to shut down after ${s.knobs.shutdownServerAfter} (start it with --allow-shutdown).`);
  }
  $("auto-cancel").textContent = notes.join(" ");
  showCode(s);
}

// showCode shows the lines of the demo's code that make the scenario what it is, next to its pair's.
function showCode(s) {
  const pair = s && scenarios.find((p) => p.name === s.pairedWith);
  const figures = [s, pair].filter((x) => x && x.code).map((x) => {
    const fig = document.createElement("figure");
    const caption = document.createElement("figcaption");
    caption.textContent = x === s ? x.code.file : `compare with ${x.name}: ${x.code.file}`;
    const pre = document.createElement("pre");
    const code = document.createElement("code");
    code.textContent = x.code.lines;
    pre.append(code);
    fig.append(caption, pre);
    return fig;
  });
  $("code").replaceChildren(...figures);
  $("code-panel").hidden = figures.length === 0;
}

let lastRun = null; // the scenario and run ID of the last run, for pinning

// pin copies the last run's timeline next to the live one, so the next run can be read against it.
function pin() {
  $("pinned-events").replaceChildren(...[...$("events").children].map((row) => row.cloneNode(true)));
  $("pinned-result").textContent = $("result").textContent;
  $("pinned-name").textContent = lastRun.scenario;
  $("pinned-run-id").textContent = lastRun.runId || "";
  const pair = scenarios.find((s) => s.name === lastRun.scenario)?.pairedWith;
  $("run-pair").hidden = !pair;
  $("run-pair").textContent = pair ? `Run ${pair}` : "";
  $("run-pair").dataset.scenario = pair || "";
  $("pinned").hidden = false;
  $("timelines").classList.add("comparing");
}

function unpin() {
  $("pinned").hidden = true;
  $("timelines").classList.remove("comparing");
}

function runPair() {
  $("scenario").value = $("run-pair").dataset.scenario;
  showDescription();
  startRun();
}

const DEADLINE_HEADER = "X-Request-Deadline";
// How much earlier than its own deadline the client asks the server to stop, so the answer can travel back.
// Matches the CLI's client.DeadlineMargin.
const DEADLINE_MARGIN_MS = 500;

// parseDuration understands the Go duration strings the server uses for knobs ("1.5s", "250ms", "1m30s").
function parseDuration(s) {
  if (!s) return 0;
  const units = { h: 3600e3, m: 60e3, s: 1e3, ms: 1, us: 1e-3, "µs": 1e-3, ns: 1e-6 };
  let ms = 0;
  for (const [, n, unit] of s.matchAll(/([\d.]+)(h|ms|m|s|us|µs|ns)/g)) ms += parseFloat(n) * units[unit];
  return ms;
}

function addEvent(e) {
  const row = document.createElement("tr");
  row.className = `kind-${e.kind}` + (e.orphaned ? " orphaned" : "") + (e.detached ? " detached" : "");
  const detail = [
    e.err,
    e.cause && `cause: ${e.cause}`,
    e.message,
    e.orphaned && "(orphaned: nobody is waiting)",
    e.detached && "(detached: outlives the caller on purpose)",
  ].filter(Boolean).join(" · ");
  const cells = [(e.elapsed / 1e6).toFixed(0), e.layer, e.step || "", e.kind, detail];
  cells.forEach((text, i) => {
    const td = document.createElement("td");
    td.textContent = text;
    if (i === 0) td.className = "num";
    if (i === 1) td.className = `layer layer-${e.layer}`;
    row.append(td);
  });
  $("events").append(row);
}

function addSeparator(text) {
  const row = document.createElement("tr");
  row.className = "after-hangup";
  const td = document.createElement("td");
  td.colSpan = 5;
  td.textContent = text;
  row.append(td);
  $("events").append(row);
}

function clientEvent(kind, message) {
  addEvent({ elapsed: (performance.now() - startedAt) * 1e6, layer: "client", kind, message });
}

function setRunning(running) {
  $("start").disabled = running;
  $("cancel").disabled = !running;
  $("run-pair").disabled = running;
  $("pin").disabled = running || !$("events").children.length;
}

let startedAt = 0;

async function startRun() {
  let knobs;
  try {
    knobs = $("knobs").value.trim() ? JSON.parse($("knobs").value) : undefined;
  } catch (err) {
    $("result").textContent = `Knob overrides are not valid JSON: ${err.message}`;
    return;
  }

  $("events").replaceChildren();
  $("result").textContent = "";
  $("run-id").textContent = "";
  controller = new AbortController();
  lastRun = { scenario: $("scenario").value, runId: null };
  startedAt = performance.now();
  setRunning(true);
  clientEvent("start", "fetch POST /api/runs");

  // The client-side knobs: the scenario's, with any override from the knobs box applied.
  const knob = (name) => (knobs && name in knobs ? knobs[name] : selectedScenario().knobs[name]);
  let abortReason = "AbortController.abort(): connection closed";
  const cancelAfter = parseDuration(knob("clientCancelAfter"));
  const autoCancel = cancelAfter ? setTimeout(() => controller.abort(), cancelAfter) : null;
  const timeout = parseDuration(knob("clientTimeout"));
  const timer = timeout
    ? setTimeout(() => {
        abortReason = `the client's own ${knob("clientTimeout")} timeout: connection closed`;
        controller.abort();
      }, timeout)
    : null;
  const shutdownAfter = parseDuration(knob("shutdownServerAfter"));
  const shutdownTimer = shutdownAfter
    ? setTimeout(async () => {
        // Not tied to this run's AbortController: asking the server to shut down is not part of the run.
        try {
          const resp = await fetch("/api/admin/shutdown", { method: "POST" });
          clientEvent("info", resp.ok ? "asked the server to shut down"
            : `shutdown refused: ${resp.status} (is the server running with --allow-shutdown?)`);
        } catch (err) {
          clientEvent("info", `shutdown request failed: ${err.message}`);
        }
      }, shutdownAfter)
    : null;
  const headers = { "Content-Type": "application/json" };
  if (timeout && knob("propagateDeadline")) {
    headers[DEADLINE_HEADER] = new Date(Date.now() + timeout - DEADLINE_MARGIN_MS).toISOString();
  }
  let runId = null;
  seen = 0;
  streamed = [];

  try {
    const resp = await fetch("/api/runs", {
      method: "POST",
      headers,
      body: JSON.stringify({ scenario: $("scenario").value, knobs }),
      signal: controller.signal,
    });
    if (!resp.ok) {
      $("result").textContent = `${resp.status}: ${await resp.text()}`;
      return;
    }
    runId = resp.headers.get("X-Run-Id");
    lastRun.runId = runId;
    $("run-id").textContent = runId;
    await readStream(resp.body);
    if (backgroundPending(streamed)) await showBackground(runId);
  } catch (err) {
    if (err.name === "AbortError") {
      clientEvent("cancelled", abortReason);
      $("result").textContent = "Cancelled by the client.";
      if (runId) await showAfterHangUp(runId);
    } else {
      $("result").textContent = `Request failed: ${err.message}`;
    }
  } finally {
    clearTimeout(autoCancel);
    clearTimeout(timer);
    clearTimeout(shutdownTimer);
    setRunning(false);
    controller = null;
  }
}

let seen = 0; // server events received on the stream for the current run
let streamed = []; // those events

// backgroundPending reports whether the stream showed detached work that started but had not ended when the
// run answered: work it left going in the background. Matches the CLI's client.BackgroundPending.
function backgroundPending(events) {
  const running = {};
  for (const e of events) {
    if (e.layer !== "app" || !e.detached || !e.step) continue;
    if (e.kind === "start") running[e.step] = true;
    if (["done", "cancelled", "error"].includes(e.kind)) running[e.step] = false;
  }
  return Object.values(running).some(Boolean);
}

// showBackground waits for the run's background work to finish and shows what it did after the response.
async function showBackground(runId) {
  for (let i = 0; i < 150; i++) {
    const resp = await fetch(`/api/runs/${encodeURIComponent(runId)}/events`);
    if (!resp.ok) return;
    const events = await resp.json();
    if (events.some((e) => e.layer === "app" && e.kind === "finished")) {
      addSeparator(`In the background, after the response (from GET /api/runs/${runId}/events):`);
      events.slice(seen).forEach(addEvent);
      return;
    }
    await new Promise((r) => setTimeout(r, 200));
  }
}

// showAfterHangUp fetches what the server recorded after the client stopped listening: the cancellation
// landing in each layer, and any work that carried on regardless.
async function showAfterHangUp(runId) {
  for (let i = 0; i < 150; i++) {
    const resp = await fetch(`/api/runs/${encodeURIComponent(runId)}/events`);
    if (!resp.ok) return;
    const events = await resp.json();
    if (events.some((e) => e.layer === "http" && e.kind === "finished")) {
      addSeparator(`After the client hung up (from GET /api/runs/${runId}/events):`);
      events.slice(seen).forEach(addEvent);
      return;
    }
    await new Promise((r) => setTimeout(r, 200));
  }
}

async function pollRuntime() {
  try {
    const resp = await fetch("/api/runtime");
    if (!resp.ok) return;
    const r = await resp.json();
    $("goroutines").textContent = r.goroutines;
    $("busy-scorers").textContent = r.scoring.busy;
    $("scoring-goroutines").textContent = r.scoring.goroutines;
    $("pool-in-use").textContent = `${r.pool.inUse} of ${r.pool.open} open`;
    $("pool-waits").textContent = `${r.pool.waitCount} times, ${(r.pool.waitDuration / 1e9).toFixed(1)}s in all`;
  } catch {
    // The server may be restarting; try again on the next tick.
  }
}

async function pollActivity() {
  try {
    const resp = await fetch("/api/db/activity");
    const queries = resp.ok ? await resp.json() : [];
    const items = queries.map((q) => {
      const li = document.createElement("li");
      li.className = "running";
      li.textContent = `${q.step || "pid " + q.pid} · ${(q.running / 1e9).toFixed(1)}s · ${q.query.replace(/\s+/g, " ")}`;
      return li;
    });
    if (!items.length) {
      const li = document.createElement("li");
      li.className = "none";
      li.textContent = resp.ok ? "nothing running" : "activity unavailable";
      items.push(li);
    }
    $("activity").replaceChildren(...items);
  } catch {
    // The server may be restarting; try again on the next tick.
  }
}

// readStream parses newline-delimited JSON as it arrives.
async function readStream(body) {
  const reader = body.pipeThrough(new TextDecoderStream()).getReader();
  let buffered = "";
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    buffered += value;
    const lines = buffered.split("\n");
    buffered = lines.pop();
    lines.filter(Boolean).forEach((l) => handleLine(JSON.parse(l)));
  }
}

function handleLine(line) {
  if (line.type === "event") {
    seen++;
    streamed.push(line.event);
    addEvent(line.event);
    return;
  }
  if (line.error) {
    $("result").textContent = `Failed: ${line.error}` + (line.cause ? ` (cause: ${line.cause})` : "");
  } else {
    const r = line.report;
    const counts = `${r.orders.length} orders, ${r.payments.length} payments, ${(r.recommendations || []).length} recommendations`;
    const skipped = r.skipped ? ` Left out, timed out: ${r.skipped.join(", ")}.` : "";
    $("result").textContent = `Report for ${r.customer.name}: ${counts}.${skipped}`;
  }
}

$("scenario").addEventListener("change", showDescription);
$("start").addEventListener("click", startRun);
$("cancel").addEventListener("click", () => controller && controller.abort());
$("pin").addEventListener("click", pin);
$("unpin").addEventListener("click", unpin);
$("run-pair").addEventListener("click", runPair);
loadScenarios();
setInterval(pollActivity, 250);
setInterval(pollRuntime, 250);
