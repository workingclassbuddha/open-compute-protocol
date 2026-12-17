"""Adaptive compute panel for the unified OCP app (`/app`), backed by /mesh/offload/*."""

from __future__ import annotations

ADAPTIVE_PANEL = r"""
<section class="panel adaptive" aria-labelledby="adaptive-heading" data-adaptive>
  <style>
    .adaptive h2 { margin: 0 0 .3rem; }
    .adaptive .row { display: flex; flex-wrap: wrap; gap: 8px; margin: .6rem 0; }
    .adaptive .stat { flex: 1 1 8.5rem; padding: .55rem .7rem; border: 1px solid rgba(255,255,255,.12); border-radius: .7rem; }
    .adaptive .stat span { display: block; font-size: .75rem; opacity: .75; }
    .adaptive .stat strong { font-variant-numeric: tabular-nums; }
    .adaptive [data-state="pressured"] { color: #ffb86b; }
    .adaptive [data-state="nominal"] { color: #68f2a7; }
    .adaptive .modes button[aria-pressed="true"] { outline: 2px solid currentColor; }
    .adaptive ol { margin: .4rem 0 0; padding-left: 1.2rem; font-size: .85rem; }
    .adaptive li { margin-bottom: .25rem; }
    .adaptive .danger { background: #ff6b6b; color: #170707; }
    .adaptive output { display: block; white-space: pre-wrap; font-size: .85rem; margin-top: .4rem; }
  </style>
  <h2 id="adaptive-heading">Adaptive compute</h2>
  <p>OCP watches this computer and sends eligible jobs to your other devices when it is under sustained pressure.</p>
  <div class="row" aria-label="This computer">
    <div class="stat"><span>This computer</span><strong data-ad-host data-state="nominal">checking…</strong></div>
    <div class="stat"><span>Memory pressure</span><strong data-ad-mem>–</strong></div>
    <div class="stat"><span>Swap used</span><strong data-ad-swap>–</strong></div>
    <div class="stat"><span>CPU load</span><strong data-ad-load>–</strong></div>
    <div class="stat"><span>Power</span><strong data-ad-power>–</strong></div>
  </div>
  <p class="eyebrow">Mode</p>
  <div class="row modes" role="group" aria-label="Operating mode">
    <button type="button" class="secondary-action" data-ad-mode="independent" title="Devices work on their own">Independent</button>
    <button type="button" class="secondary-action" data-ad-mode="standby" title="Other devices only for jobs this computer cannot run">Standby</button>
    <button type="button" class="secondary-action" data-ad-mode="adaptive" title="Offload when this computer is under sustained pressure">Adaptive Assist</button>
    <button type="button" class="secondary-action" data-ad-mode="maximum" title="Send every eligible job to a ready device">Maximum Compute</button>
  </div>
  <p class="eyebrow">Devices</p>
  <ol data-ad-devices><li>Looking for receiving devices…</li></ol>
  <div class="row">
    <button type="button" class="primary-action" data-ad-test-compute>Test computation</button>
    <button type="button" class="primary-action" data-ad-test-ai>Run inference test</button>
    <a class="secondary-action" href="/device/dispatch">Open receiver page</a>
    <button type="button" class="secondary-action danger" data-ad-stop>Stop all jobs</button>
  </div>
  <output data-ad-output role="status"></output>
  <details>
    <summary>Recent routing decisions</summary>
    <ol data-ad-decisions></ol>
  </details>
</section>
<script>
window.addEventListener("DOMContentLoaded", () => {
  const root = document.querySelector("[data-adaptive]");
  if (!root) return;
  const $ = (selector) => root.querySelector(selector);
  const out = $("[data-ad-output]");
  const show = (text) => { out.textContent = text; };
  const post = (path, body) => fetchJson(path, {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body || {}),
  });
  const list = (node, items, empty) => {
    node.replaceChildren(...(items.length ? items : [empty]).map((line) => {
      const li = document.createElement("li");
      li.textContent = line;
      return li;
    }));
  };

  function render(status) {
    const host = status.host || {};
    const sample = host.sample || {};
    const hostNode = $("[data-ad-host]");
    hostNode.dataset.state = host.state || "nominal";
    hostNode.textContent = host.state === "pressured" ? "Under pressure" : "Coping";
    $("[data-ad-mem]").textContent = (sample.memory_pressure || "–") +
      (sample.memory_free_percent != null ? " · " + sample.memory_free_percent + "% free" : "");
    $("[data-ad-swap]").textContent = sample.swap_used_mb != null
      ? (sample.swap_used_mb / 1024).toFixed(1) + " / " + (sample.swap_total_mb / 1024).toFixed(1) + " GB" : "–";
    $("[data-ad-load]").textContent = sample.load_per_cpu != null ? Math.round(sample.load_per_cpu * 100) + "% of cores" : "–";
    $("[data-ad-power]").textContent = sample.battery_percent != null
      ? sample.battery_percent + "% " + (sample.on_battery ? "on battery" : "plugged in") : "–";
    root.querySelectorAll("[data-ad-mode]").forEach((button) =>
      button.setAttribute("aria-pressed", String(button.dataset.adMode === status.mode)));
    const deskMode = document.getElementById("desk-mode");
    const deskStop = document.getElementById("desk-stop");
    const names = {independent:"Independent",standby:"Standby",adaptive:"Adaptive Assist",maximum:"Maximum Compute"};
    if (deskMode) deskMode.textContent = "Compute mode: " + (names[status.mode] || "Unknown");
    if (deskStop) deskStop.hidden = !["adaptive","maximum","standby"].includes(status.mode);

    const devices = (status.devices && status.devices["ai.vector_rank"]) || [];
    const ai = new Set(((status.devices && status.devices["ai.generate"]) || []).map((d) => d.worker_id));
    list($("[data-ad-devices]"), devices.map((d) =>
      d.device_kind + " · " + d.worker_id.slice(0, 16) + " · " + (d.busy ? "busy" : "ready") +
      (ai.has(d.worker_id) ? " · on-device AI" : "")), "No device is receiving. Open the receiver page on your iPad.");
    list($("[data-ad-decisions]"), (status.recent_decisions || []).slice().reverse().map((d) =>
      d.at.slice(11, 19) + " " + d.kind + " → " + d.target + ": " + d.reasons.join("; ")), "No decisions yet.");
  }

  async function refresh() {
    try { render(await fetchJson("/mesh/offload/status")); } catch (error) { show("Offload status unavailable: " + error.message); }
  }

  root.querySelectorAll("[data-ad-mode]").forEach((button) => button.addEventListener("click", async () => {
    try { render(await post("/mesh/offload/mode", { mode: button.dataset.adMode, by: "app" })); show("Mode set to " + button.textContent + "."); }
    catch (error) { show(error.message); }
  }));
  $("[data-ad-test-compute]").addEventListener("click", async () => {
    show("Ranking 32 vectors on a receiving device…");
    const rand = () => Array.from({ length: 64 }, () => Math.random() * 2 - 1);
    try {
      const result = await post("/mesh/offload/run", {
        kind: "ai.vector_rank", prefer: "remote", wait_seconds: 30, query: rand(),
        candidates: Array.from({ length: 32 }, rand),
      });
      show(result.placement + " · " + result.status + " in " + (result.elapsed_s || 0).toFixed(2) + " s — " + result.decision.reasons.join("; "));
    } catch (error) { show(error.message); }
    refresh();
  });
  $("[data-ad-test-ai]").addEventListener("click", async () => {
    show("Asking an on-device model… (the first run loads the model)");
    try {
      const result = await post("/mesh/offload/run", {
        kind: "ai.generate", model: "Qwen3.5-0.8B-q4f16_1-MLC", max_tokens: 64, wait_seconds: 300,
        messages: [{ role: "user", content: "Say hello from the iPad in one short sentence." }],
      });
      const t = result.timings || {};
      show(result.placement + " · " + result.status + (result.text ? " — “" + result.text.trim() + "”" : "") +
        (t.decode_tokens_per_s ? " · " + t.decode_tokens_per_s.toFixed(1) + " tok/s" : ""));
    } catch (error) { show(error.message); }
    refresh();
  });
  $("[data-ad-stop]").addEventListener("click", async () => {
    try { const result = await post("/mesh/offload/stop-all", { reason: "app_stop_button" }); show("Stopped " + result.count + " job(s)."); }
    catch (error) { show(error.message); }
    refresh();
  });
  document.getElementById("desk-stop")?.addEventListener("click", () => {
    document.getElementById("desk-controls").open = true;
    $("[data-ad-stop]").click();
  });
  refresh();
  setInterval(() => { if (document.visibilityState === "visible") refresh(); }, 5000);
});
</script>
"""
