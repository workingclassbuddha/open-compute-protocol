# OCP Adaptive Personal Mesh — MacBook Air (M1) + iPad Air (M3)

Status as of 2026-12-01. Branch `ipad-adaptive-mesh`. Evidence JSON in `docs/evidence/`.

## 1. What runs where

| Piece | Where | Notes |
|---|---|---|
| OCP node | Mac, launchd `com.ocp.private-mobile`, `127.0.0.1:18442` | State in `~/Library/Application Support/OCP/Private Mobile/` |
| Owner gateway | Mac, `127.0.0.1:18443`, published by Tailscale Serve at `https://<mac>.<tailnet>.ts.net:8443` | Only the owner's Tailscale login passes; POSTs need matching Origin; injects the operator token |
| Operator token | `.../Private Mobile/operator_token` (mode 0600) | Persisted across restarts (was random per start). Backup of the old gateway: `serve_ocp.py.bak-20261201` |
| iPad worker | Browser tab on the iPad: `https://<mac>.<tailnet>.ts.net:8443/device/dispatch` | Checksum, vector ranking, and on-device LLM (WebGPU) jobs |
| Local LLM on Mac | Ollama `qwen3:0.6b` (522 MB, added 2026-12-01) | Used by the router when a job stays local. Remove with `ollama rm qwen3:0.6b` |

## 2. Connectivity (measured)

* **USB-C**: the cable creates a real IP link (`en7`, link-local). iPad = a `169.254.x.x` address (`ipad-N.local`). RTT 1.8 ms avg, very stable.
* **Wi-Fi LAN**: iPad on the home LAN, RTT 29 ms avg, spikes to 117 ms.
* **Tailscale**: iPad on the same tailnet, direct path over LAN. Works across networks.
* OCP traffic uses Tailscale Serve (HTTPS + identity). USB link-local has no TLS identity, so browsers can't treat it as a secure context; it is not used for OCP yet.

## 3. Using it

1. Mac: nothing to start — the launchd service runs OCP at login.
2. iPad: open the receiver link above (bookmark it / Add to Home Screen). It remembers itself and resumes receiving; it keeps the screen awake while open and **reloads itself when OCP is updated**.
3. Open `/app` (Mac or iPad) → **Adaptive compute** panel: host pressure, mode buttons, devices, *Test computation*, *Run inference test*, *Stop all jobs*, recent routing decisions with reasons.

Scripts (run on the Mac from `~/Desktop/ocp`):

* `python3 scripts/ocp_ipad_proof.py` — checksum + vector jobs on the iPad, verified on the Mac.
* `python3 scripts/ocp_ipad_infer.py` — on-device inference on the iPad with timings.
* `python3 scripts/ocp_offload_benchmark.py` — offloading off vs on under real load.
* `python3 scripts/fetch_webllm.py` — (re)fetch the pinned WebLLM bundle (integrity-checked).

### Adapter API for apps and scripts

`POST /mesh/offload/run` (operator token) with one of:

```json
{"kind": "ai.generate", "model": "Qwen3-0.6B-q4f16_1-MLC", "messages": [{"role": "user", "content": "…"}],
 "max_tokens": 128, "prefer": "auto", "wait_seconds": 120}
{"kind": "ai.vector_rank", "query": [...], "candidates": [[...]], "prefer": "auto"}
```

`prefer`: `auto` (router decides), `local`, `remote`. `private: true` always stays local. Responses include
`decision.reasons`. Other routes: `GET /mesh/offload/status`, `POST /mesh/offload/mode {"mode": …}`,
`POST /mesh/offload/stop-all`.

## 4. Modes

| Mode | Behaviour |
|---|---|
| Independent | Never routes work to another device. |
| Standby | Local unless this Mac has no runtime for the job. |
| Adaptive Assist (default) | Offload eligible, worthwhile jobs while the Mac is under **sustained** pressure. |
| Maximum Compute | Offload every eligible job when a capable device is receiving. |

Emergency stop: *Stop all jobs* (cancels queued/running browser jobs). iPad-side pause: *Stop Receiving* on the receiver page.

Host pressure (`mesh_helpers/host_pressure.py`) samples every 10 s: kernel memory-pressure level, swap use, memory free %, load per core,
thermal speed limit, battery. Hysteresis: 3 pressured samples to enter, 4 calm samples **and** 120 s held to leave.
Jobs estimated under the ~2 s browser round-trip overhead are never offloaded.

## 5. Measurements (2026-12-01)

**Browser compute proof** (7 jobs, all independently verified on the Mac): ~1.7–2.3 s round trip per job, dominated by the then-2 s
receiver poll; now replaced by long-polling. Mac computes the same jobs in 13 µs–3.5 ms → tiny jobs must stay local.

**Inference** (same prompt, temperature 0):

| Model | Mac M1, Ollama/Metal | iPad M3, WebLLM/WebGPU (browser) |
|---|---|---|
| Qwen3 0.6B | 25–48 tok/s decode, prefill up to 444 tok/s | 6–9 tok/s decode, ~20 tok/s prefill |
| Qwen 3.5 0.8B | not installed | 3.0–3.2 tok/s decode |
| Gemma 4 E2B | not installed (too big for free disk) | 1.3 tok/s, then crashed the browser GPU process — **disabled** |

**Offloading off vs on** (3 requests, Mac at memory-pressure WARN, swap ~95% full; single run):

| | Wall | Mac swap growth | Min free mem |
|---|---|---|---|
| Off (local Ollama) | 9.4 s | +439 MB | 20% |
| On (iPad) | 40.3 s | +42 MB | 23% |

Interpretation: through the browser, the iPad relieves the Mac's memory but is ~4–6× slower at LLM decode than the M1's native
runtime. The router states this trade-off in its reasons.

## 6. PocketPal

* App Store PocketPal gates its local API server (OpenAI-compatible, `/v1/chat/completions`, optional API key, `Allow other devices`
  toggle) behind the one-time **PocketPal Plus** purchase. Not purchased.
* Source builds include Plus features (MIT), but building needs Xcode (~10 GB; Mac has ~4 GB free) and a free-signing re-sign every 7 days.
* Expected benefit of Plus: native llama.cpp/Metal on the M3 should be several times faster than the browser path and would reuse the
  Gemma 4 / Qwen 3.5 models already downloaded. OCP integration would be a small adapter (host worker calling the iPad's `/v1` endpoint);
  not built yet.

## 7. Security

* No new listeners. Everything reaches the Mac only via the existing Tailscale-identity gateway; all POST routes require the operator token.
* Receiver credentials: per-browser random token, stored hashed (SHA-256) on the Mac.
* Jobs are bounded: text ≤16 KB, vectors ≤256×32, prompts ≤16 KB, ≤1024 output tokens; only allowlisted models can be requested; results
  are validated (model must match, numeric fields sanitized). Device self-descriptions are whitelisted and truncated.
* Receiver page CSP permits scripts from the Mac only (plus WASM), and network access only to the Mac, `huggingface.co`/`*.hf.co`
  (model weights, fetched once and cached on the iPad) and `raw.githubusercontent.com` (WebLLM model libraries). Prompts never leave the iPad.
* WebLLM bundle pinned to 0.2.89 with npm sha512 integrity, served locally.
* Audit: routing decisions, mode changes and stops are appended to `<workspace>/offload/offload_decisions.jsonl`.

## 8. Recovery

* OCP down: `launchctl kickstart -k gui/$(id -u)/com.ocp.private-mobile`; log in `.../Private Mobile/service.log`.
* Revert gateway token change: `cp serve_ocp.py.bak-20261201 serve_ocp.py` in `.../Private Mobile/`, then kickstart.
* Revert code: `git checkout main` in `~/Desktop/ocp`, then kickstart.
* iPad says "no WebGPU" after a GPU crash: close the tab and reopen the receiver link.
* Receiver offline: the iPad tab must be visible; iPadOS suspends background tabs.

## 9. Remote access (Phase 10 — not changed)

Existing: Tailscale on both devices. Not enabled: macOS Remote Login (SSH) and Screen Sharing — both are System Settings changes left to the
owner (System Settings → General → Sharing). With them on, Tailscale gives cross-network terminal (`ssh`) and screen access without new software.

## 10. Remaining limitations

* iPad worker is a foreground browser tab: no background execution (iPadOS policy).
* Browser WebGPU inference is slow; native (PocketPal Plus or a native app) is the path to real speed.
* Native iPadOS OCP worker needs Xcode (blocked by disk space).
* Battery/thermal state of the iPad is not observable from the browser.
* Benchmarks are single runs.
* Golem untouched.
