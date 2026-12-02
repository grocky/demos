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

function showDescription() {
  const s = scenarios.find((s) => s.name === $("scenario").value);
  $("description").textContent = s ? s.description : "";
}

function addEvent(e) {
  const row = document.createElement("tr");
  row.className = `kind-${e.kind}` + (e.orphaned ? " orphaned" : "");
  const detail = [e.err, e.cause && `cause: ${e.cause}`, e.message].filter(Boolean).join(" · ");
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

function clientEvent(kind, message) {
  addEvent({ elapsed: (performance.now() - startedAt) * 1e6, layer: "client", kind, message });
}

function setRunning(running) {
  $("start").disabled = running;
  $("cancel").disabled = !running;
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
  startedAt = performance.now();
  setRunning(true);
  clientEvent("start", "fetch POST /api/runs");

  try {
    const resp = await fetch("/api/runs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ scenario: $("scenario").value, knobs }),
      signal: controller.signal,
    });
    if (!resp.ok) {
      $("result").textContent = `${resp.status}: ${await resp.text()}`;
      return;
    }
    $("run-id").textContent = resp.headers.get("X-Run-Id");
    await readStream(resp.body);
  } catch (err) {
    if (err.name === "AbortError") {
      clientEvent("cancelled", "AbortController.abort(): connection closed");
      $("result").textContent = "Cancelled by the client.";
    } else {
      $("result").textContent = `Request failed: ${err.message}`;
    }
  } finally {
    setRunning(false);
    controller = null;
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
    addEvent(line.event);
    return;
  }
  if (line.error) {
    $("result").textContent = `Failed: ${line.error}` + (line.cause ? ` (cause: ${line.cause})` : "");
  } else {
    $("result").textContent = `Report for ${line.report.customer.name}.`;
  }
}

$("scenario").addEventListener("change", showDescription);
$("start").addEventListener("click", startRun);
$("cancel").addEventListener("click", () => controller && controller.abort());
loadScenarios();
