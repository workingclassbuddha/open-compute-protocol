"""Operator-authorized delivery of a bounded job to a foreground browser."""

from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import re
import secrets
from threading import Lock
from weakref import WeakKeyDictionary
import time

from mesh_protocol import MeshPolicyError
from mesh_execution.text_generate import (
    MODELS, TEXT_GENERATE, describe_device_kind, device_can_generate, sanitize_device,
    validate_request as validate_generate_request, validate_result as validate_generate_result,
)
from mesh_execution.vector_rank import VECTOR_RANK, validate_ranking, validate_vectors
from server_browser_client import build_browser_client_script
from server_device_jobs import LOCAL_CHECKSUM_SCRIPT, SHA256_WORKER_SCRIPT
from server_app_adaptive import ADAPTIVE_PANEL


JOB_KIND = "browser.sha256"
BROWSER_KINDS = {JOB_KIND, VECTOR_RANK, TEXT_GENERATE}
MAX_TEXT_BYTES = 16384
READY_FOR = timedelta(seconds=20)
MAX_WAIT_SECONDS = 12
CLAIM_INTERVAL_SECONDS = 0.2
GENERATE_LEASE_SECONDS = 180
FINISH_LOCK = Lock()
PRESENCE_LOCK = Lock()
PRESENCE = WeakKeyDictionary()


def _receiver_snapshot(mesh, ready_worker_id=None, *, remove=False):
    """Only authenticated polling gives a browser a short, nonpersistent presence lease."""
    now = time.monotonic()
    with PRESENCE_LOCK:
        recent = PRESENCE.setdefault(mesh, {})
        for worker_id, deadline in tuple(recent.items()):
            if deadline <= now:
                del recent[worker_id]
        if ready_worker_id is not None:
            if remove:
                recent.pop(ready_worker_id, None)
            else:
                recent[ready_worker_id] = now + READY_FOR.total_seconds()
        return set(recent)


def _discover_receivers(mesh):
    labels = {"ipad": "iPad", "iphone": "iPhone", "android": "Android",
              "mac": "Mac", "browser": "Browser"}
    live = _receiver_snapshot(mesh)
    receivers = []
    for worker in mesh.list_workers(limit=100)["workers"] if live else ():
        worker_id = worker["id"]
        if (worker_id in live and JOB_KIND in worker.get("capabilities", [])
            and _is_receiving(worker) and worker.get("metadata", {}).get("receiver_token_sha256")):
            receivers.append({"worker_id": worker_id,
                              "label": labels.get(worker["metadata"].get("device_kind"), "Browser")})
    return {"receivers": receivers}



def _browser_worker(mesh, worker_id):
    worker = mesh._row_to_worker(mesh._get_worker_row(str(worker_id or "")))
    if not worker or JOB_KIND not in worker.get("capabilities", []):
        raise MeshPolicyError("Browser receiver not found.")
    return worker


def _is_receiving(worker):
    heartbeat = datetime.fromisoformat(worker["last_heartbeat_at"])
    return worker["status"] == "active" and datetime.now(timezone.utc) - heartbeat <= READY_FOR


def _receiver(mesh, data):
    worker = _browser_worker(mesh, data.get("worker_id"))
    expected = worker["metadata"].get("receiver_token_sha256")
    token = data.get("receiver_token")
    if not expected or not isinstance(token, str) or not hmac.compare_digest(
        expected, hashlib.sha256(token.encode()).hexdigest()
    ):
        raise MeshPolicyError("Invalid browser receiver credentials.")
    return worker


def _browser_job(mesh, job_id):
    job = mesh.get_job(str(job_id or ""))
    if job.get("kind") not in BROWSER_KINDS:
        raise MeshPolicyError("Browser job not found.")
    return job


def _capabilities(device):
    capabilities = [JOB_KIND, VECTOR_RANK]
    if device_can_generate(device):
        capabilities.append(TEXT_GENERATE)
    return capabilities


def _resources(device, cpu=None):
    cpu = device.get("logical_cpus", cpu)
    resources = {"cpu": int(cpu)} if type(cpu) in (int, float) and 1 <= cpu <= 128 else {}
    if type(device.get("device_memory_gb")) in (int, float):
        resources["memory_mib"] = int(device["device_memory_gb"] * 1024)
    return resources


def _describe(mesh, worker, device):
    metadata = dict(worker["metadata"])
    metadata["device"] = device
    metadata["loaded_model"] = ""  # a (re)described page starts without a loaded engine
    metadata["device_kind"] = describe_device_kind(device)
    return mesh.register_worker(
        worker_id=worker["id"],
        capabilities=_capabilities(device),
        resources=_resources(device, worker["resources"].get("cpu")),
        labels=sorted({"browser", metadata["device_kind"]}),
        metadata=metadata,
        status="active",
    )


def _submit_vector(mesh, data):
    vectors = validate_vectors(data.get("query"), data.get("candidates"))
    preference = data.get("prefer", "auto")
    if preference not in ("auto", "browser", "host"):
        raise MeshPolicyError("prefer must be auto, browser, or host.")

    required_worker = data.get("worker_id")
    if required_worker is not None and (not isinstance(required_worker, str) or not required_worker):
        raise MeshPolicyError("worker_id must identify a worker.")

    minimum = {}
    for key, request_key in (("cpu", "min_logical_cpus"), ("memory_mib", "min_memory_mib")):
        value = data.get(request_key)
        if value is not None:
            if type(value) is not int or value < 1:
                raise MeshPolicyError(f"{request_key} must be a positive integer.")
            minimum[key] = value

    candidates = []
    for worker in mesh.list_workers(limit=100)["workers"]:
        if required_worker and worker["id"] != required_worker:
            continue
        if VECTOR_RANK not in worker["capabilities"] or not _is_receiving(worker):
            continue
        browser = JOB_KIND in worker["capabilities"]
        runtime = "browser" if browser else "host"
        if preference != "auto" and preference != runtime:
            continue
        resources = worker["resources"]
        if any(type(resources.get(key)) is not int or resources[key] < value for key, value in minimum.items()):
            continue
        busy = mesh._worker_active_attempts(worker["id"]) >= worker["max_concurrent_jobs"]
        candidates.append((busy, not browser, -int(resources.get("cpu") or 0), worker["id"], runtime, resources))
    if not candidates:
        raise MeshPolicyError("No online worker meets the runtime and resource requirements.")

    _, _, _, worker_id, runtime, resources = min(candidates)
    placement = {"worker_id": worker_id, "runtime": runtime, "resources": resources}
    result = mesh.submit_local_job({
        "kind": VECTOR_RANK,
        "requirements": {"worker_id": worker_id},
        "metadata": {"vector_placement": placement},
        "policy": {"classification": "trusted", "mode": "batch"},
        "queue_policy": {"ack_deadline_seconds": 60, "max_attempts": 1},
        "payload": vectors,
    })
    return {"job_id": result["job"]["id"], "status": result["status"], **placement}


def _submit_generate(mesh, data):
    request = validate_generate_request(data)
    required_worker = data.get("worker_id")
    candidates = []
    for worker in mesh.list_workers(limit=100)["workers"]:
        if required_worker and worker["id"] != required_worker:
            continue
        if TEXT_GENERATE not in worker["capabilities"] or not _is_receiving(worker):
            continue
        busy = mesh._worker_active_attempts(worker["id"]) >= worker["max_concurrent_jobs"]
        warm = worker["metadata"].get("loaded_model") == request["model"]
        candidates.append((busy, not warm, worker["last_heartbeat_at"] and -datetime.fromisoformat(
            worker["last_heartbeat_at"]).timestamp(), worker["id"], worker))
    if not candidates:
        raise MeshPolicyError("No online browser worker can run on-device generation. Open /device/dispatch on a WebGPU device.")
    worker = min(candidates)[-1]
    placement = {
        "worker_id": worker["id"], "runtime": "browser-webgpu",
        "device_kind": worker["metadata"].get("device_kind", "browser"),
        "warm": worker["metadata"].get("loaded_model") == request["model"],
    }
    result = mesh.submit_local_job({
        "kind": TEXT_GENERATE,
        "requirements": {"worker_id": worker["id"]},
        "metadata": {"generate_placement": placement},
        "policy": {"classification": "trusted", "mode": "batch"},
        "queue_policy": {"ack_deadline_seconds": GENERATE_LEASE_SECONDS, "max_attempts": 1},
        "payload": request,
    })
    return {"job_id": result["job"]["id"], "status": result["status"], **placement}


def _job_status(mesh, data):
    job = _browser_job(mesh, data.get("job_id"))
    worker_id = job["requirements"]["worker_id"]
    placement = job["metadata"].get("vector_placement") or job["metadata"].get("generate_placement") or {}
    browser = job["kind"] in (JOB_KIND, TEXT_GENERATE) or placement.get("runtime") == "browser"
    if browser and job["status"] == "queued" and not _is_receiving(_browser_worker(mesh, worker_id)):
        # An abandoned foreground session cannot accept its queued work.
        job = mesh.cancel_job(job["id"], reason="browser_receiver_offline")
    result = {"status": job["status"], "worker_id": worker_id, **placement}
    if job["kind"] == TEXT_GENERATE and job["status"] in ("running", "resuming"):
        attempt = next((a for a in job["attempts"] if a["id"] == job["metadata"].get("current_attempt_id")), None)
        if attempt:
            result["progress"] = attempt["metadata"].get("progress", {})
    if job["status"] == "completed":
        artifact = mesh.get_artifact(job["result_ref"]["id"])
        payload = json.loads(base64.b64decode(artifact["content_base64"]))
        if job["kind"] == TEXT_GENERATE:
            result.update({key: payload[key] for key in ("text", "model", "usage", "timings") if key in payload})
        else:
            field = "ranking" if job["kind"] == VECTOR_RANK else "fingerprint"
            result[field] = payload[field]
    return result


def _receive(mesh, worker, data):
    wait = data.get("wait_seconds", 0)
    wait = min(MAX_WAIT_SECONDS, wait) if type(wait) in (int, float) and wait > 0 else 0
    deadline = time.monotonic() + wait
    with FINISH_LOCK:
        fresh = _browser_worker(mesh, worker["id"])
        if fresh["status"] != "active":
            return {"status": "idle", "page_version": PAGE_VERSION}
        _receiver_snapshot(mesh, worker["id"])
    while True:
        with FINISH_LOCK:
            claim = mesh.claim_next_job(worker["id"], ttl_seconds=60)
        if claim["status"] == "claimed" or time.monotonic() >= deadline:
            break
        time.sleep(CLAIM_INTERVAL_SECONDS)
    if claim["status"] != "claimed":
        return {"status": "idle", "page_version": PAGE_VERSION}
    job = claim["job"]
    payload = job["payload_inline"]
    if job["kind"] == VECTOR_RANK:
        fields = ("query", "candidates")
    elif job["kind"] == TEXT_GENERATE:
        fields = tuple(key for key in ("model", "messages", "max_tokens", "temperature", "seed") if key in payload)
        mesh.heartbeat_job_attempt(claim["attempt"]["id"], ttl_seconds=GENERATE_LEASE_SECONDS)
    else:
        fields = ("text",)
    return {
        "status": "claimed", "job_id": job["id"], "attempt_id": claim["attempt"]["id"],
        "kind": job["kind"], "page_version": PAGE_VERSION, **{key: payload[key] for key in fields},
    }


def _owned_attempt(mesh, worker, data):
    job = _browser_job(mesh, data.get("job_id"))
    attempt_id = str(data.get("attempt_id") or "")
    if job["requirements"]["worker_id"] != worker["id"]:
        raise MeshPolicyError("This browser does not own that job.")
    attempt = next((item for item in job["attempts"] if item["id"] == attempt_id), None)
    if attempt is None or attempt["worker_id"] != worker["id"]:
        raise MeshPolicyError("Invalid browser job attempt.")
    return job, attempt


def _progress(mesh, worker, data):
    job, attempt = _owned_attempt(mesh, worker, data)
    if attempt["status"] not in ("claimed", "running"):
        raise MeshPolicyError("The browser job attempt has expired.")
    stage = data.get("stage") if data.get("stage") in ("loading", "generating") else "loading"
    fraction = data.get("fraction")
    progress = {"stage": stage, "at": datetime.now(timezone.utc).isoformat()}
    if type(fraction) in (int, float) and 0 <= fraction <= 1:
        progress["fraction"] = round(float(fraction), 4)
    if isinstance(data.get("text"), str):
        progress["text"] = data["text"][:200]
    mesh.heartbeat_job_attempt(attempt["id"], ttl_seconds=GENERATE_LEASE_SECONDS, metadata={"progress": progress})
    mesh.heartbeat_worker(worker["id"])
    return {"status": "running"}


def _desk_history(mesh):
    """Recent outcome metadata only; never return inputs, filenames, or results."""
    kinds = {"browser.sha256": "iPad connection / text checksum",
             "automation.inbox_sha256": "Inbox file check", "file.sha256": "File check",
             "ai.vector_rank": "AI ranking", "ai.generate": "On-device AI",
             "shell.command": "Worker job"}
    with mesh._conn() as conn:
        rows = conn.execute(
            "SELECT kind, status, updated_at FROM mesh_jobs "
            "WHERE origin_peer_id = ? ORDER BY created_at DESC, id DESC LIMIT 6",
            (mesh.node_id,),
        ).fetchall()
    return {"jobs": [{"label": kinds.get(row["kind"], "Compute job"),
                       "status": row["status"], "updated_at": row["updated_at"]}
                      for row in rows]}


def dispatch_browser_job(mesh, data):
    action = data.get("action")
    if action == "register":
        token = secrets.token_urlsafe(32)
        device = sanitize_device(data.get("device"))
        worker = mesh.register_worker(
            worker_id="browser-" + secrets.token_urlsafe(18),
            capabilities=_capabilities(device),
            resources=_resources(device, data.get("logical_cpus")),
            labels=sorted({"browser", describe_device_kind(device)}) if device else ["browser"],
            metadata={
                "receiver_token_sha256": hashlib.sha256(token.encode()).hexdigest(),
                **({"device": device, "device_kind": describe_device_kind(device)} if device else {}),
            },
        )
        return {"worker_id": worker["id"], "receiver_token": token}

    if action == "discover":
        return _discover_receivers(mesh)
    if action == "desk_history":
        return _desk_history(mesh)

    if action == "submit_vector":
        return _submit_vector(mesh, data)

    if action == "submit_generate":
        return _submit_generate(mesh, data)

    if action == "models":
        return {"models": [{"id": key, **value} for key, value in MODELS.items()]}

    if action == "send":
        worker = _browser_worker(mesh, data.get("worker_id"))
        if not _is_receiving(worker):
            raise MeshPolicyError("The receiver is offline. Open its page and start receiving.")
        text = data.get("text")
        if not isinstance(text, str) or not text or len(text.encode("utf-8")) > MAX_TEXT_BYTES:
            raise MeshPolicyError("Send between 1 and 16,384 bytes of UTF-8 text.")
        result = mesh.submit_local_job({
            "kind": JOB_KIND,
            "requirements": {"worker_id": worker["id"]},
            "policy": {"classification": "trusted", "mode": "batch"},
            "queue_policy": {"ack_deadline_seconds": 60, "max_attempts": 1},
            "payload": {"text": text},
        })
        return {"job_id": result["job"]["id"], "status": result["status"]}

    if action == "status":
        return _job_status(mesh, data)

    if action not in ("receive", "finish", "stop", "resume", "describe", "progress"):
        raise MeshPolicyError("Unknown browser dispatch action.")
    worker = _receiver(mesh, data)
    if action in ("stop", "resume"):
        status = "inactive" if action == "stop" else "active"
        with FINISH_LOCK:
            mesh.heartbeat_worker(worker["id"], status=status)
            if action == "stop":
                _receiver_snapshot(mesh, worker["id"], remove=True)
        return {"status": status}
    if action == "describe":
        with FINISH_LOCK:
            fresh = _describe(mesh, worker, sanitize_device(data.get("device")))
        return {"status": "described", "capabilities": fresh["capabilities"], "page_version": PAGE_VERSION}
    if action == "receive":
        return _receive(mesh, worker, data)
    if action == "progress":
        with FINISH_LOCK:
            return _progress(mesh, worker, data)

    with FINISH_LOCK:
        return _finish_job(mesh, worker, data)


def _finish_job(mesh, worker, data):
    job, attempt = _owned_attempt(mesh, worker, data)
    attempt_id = attempt["id"]
    if attempt["status"] == "completed":
        return {"status": "completed"}
    if attempt["status"] not in ("claimed", "running") or job["metadata"].get("current_attempt_id") != attempt_id:
        raise MeshPolicyError("The browser job attempt has expired.")
    if data.get("failed") is True:
        reason = data.get("error") if isinstance(data.get("error"), str) else "Browser execution failed"
        attempt_result = mesh.fail_job_attempt(attempt_id, error=reason[:300], retryable=False)
        if job["kind"] == TEXT_GENERATE:
            mesh.heartbeat_worker(worker["id"], metadata={"loaded_model": ""})
        return {"status": attempt_result["status"]}
    if job["kind"] == VECTOR_RANK:
        result = {"ranking": validate_ranking(data.get("ranking"), len(job["payload_inline"]["candidates"]))}
    elif job["kind"] == TEXT_GENERATE:
        result = validate_generate_result(data, job["payload_inline"]["model"])
        mesh.heartbeat_worker(worker["id"], metadata={"loaded_model": result["model"]})
    else:
        fingerprint = data.get("fingerprint")
        if not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
            raise MeshPolicyError("Invalid SHA-256 fingerprint.")
        result = {"fingerprint": fingerprint}
    attempt_result = mesh.complete_job_attempt(attempt_id, result, executor=worker["id"])
    return {"status": attempt_result["status"]}


def render_browser_dispatch_page(*, receiver_only: bool = False) -> str:
    title = "OCP Receiver" if receiver_only else "OCP Desk"
    control = ADAPTIVE_PANEL.replace(
        '<a class="secondary-action" href="/device/dispatch">Open receiver page</a>', ''
    )
    # Keep low-level routing IDs in the original controls, not in the daily desk.
    control = control.replace(' + " · " + d.worker_id.slice(0, 16)', '')
    control = control.replace('Say hello from the iPad in one short sentence.',
                              'Identify yourself as a local model in one short sentence.')
    metadata = RECEIVER_APP_METADATA if receiver_only else ""
    return (
        BROWSER_DISPATCH_PAGE.replace("{{BROWSER_CLIENT}}", build_browser_client_script())
        .replace("{{DOCUMENT_TITLE}}", title)
        .replace("{{RECEIVER_APP_METADATA}}", metadata)
        .replace("{{BODY_MODE}}", ' class="receiver-app"' if receiver_only else "")
        .replace("{{DESK_CONTROLS}}", "" if receiver_only else control)
        .replace("{{LOCAL_CHECKSUM}}", LOCAL_CHECKSUM_SCRIPT)
        .replace("{{SHA256_WORKER}}", SHA256_WORKER_SCRIPT)
        .replace("{{VECTOR_WORKER}}", VECTOR_WORKER_SCRIPT)
        .replace("{{PAGE_VERSION}}", PAGE_VERSION)
    )


VECTOR_WORKER_SCRIPT = """
  self.onmessage = ({ data: { query, candidates } }) => {
    const norm = (vector) => Math.sqrt(vector.reduce((total, n) => total + n * n, 0));
    const queryNorm = norm(query);
    const ranking = candidates.map((vector, index) => {
      const denominator = queryNorm * norm(vector);
      const dot = query.reduce((total, n, dimension) => total + n * vector[dimension], 0);
      const score = denominator ? Math.max(-1, Math.min(1, dot / denominator)) : 0;
      return { index, score };
    });
    ranking.sort((a, b) => b.score - a.score || a.index - b.index);
    self.postMessage({ ranking });
  };
""".strip()


RECEIVER_APP_METADATA = """
  <meta name="theme-color" content="#071217">
  <meta name="apple-mobile-web-app-capable" content="yes">
  <meta name="apple-mobile-web-app-title" content="OCP Receiver">
  <link rel="manifest" href="/device/receiver.webmanifest">
  <link rel="apple-touch-icon" href="/device/receiver-icon.png">
"""
BROWSER_DISPATCH_PAGE = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta http-equiv="Content-Security-Policy"
        content="default-src 'none'; script-src 'self' 'unsafe-inline' 'wasm-unsafe-eval'; style-src 'unsafe-inline'; img-src 'self'; manifest-src 'self'; worker-src 'self' blob:; child-src blob:; connect-src 'self' https://huggingface.co https://*.huggingface.co https://*.hf.co https://raw.githubusercontent.com; form-action 'none'; base-uri 'none'">
  <title>{{DOCUMENT_TITLE}}</title>{{RECEIVER_APP_METADATA}}
  <style>
    :root {
      color-scheme:dark; --field:#101316; --panel:#191e22; --ink:#f3f2ed; --muted:#adb7bc;
      --line:#37424a; --border:#59656b; --mint:#b1ecc6; --cyan:#c1d8f1; --waiting:#e3be8a;
      --mono:ui-monospace,"SFMono-Regular",Consolas,monospace;
      background:var(--field); color:var(--ink); font:100%/1.5 system-ui,sans-serif;
    }
    *{box-sizing:border-box}
    body{margin:0;min-height:100dvh;background:radial-gradient(ellipse at 82% 0%,#2b3841 0,transparent 34rem),var(--field)}
    main{max-width:70rem;margin:auto;padding:clamp(.9rem,3vw,2.45rem) clamp(1rem,4.5vw,3.2rem) max(2rem,env(safe-area-inset-bottom))}
    [hidden]{display:none!important}
    a{color:var(--cyan);text-underline-offset:.2em}
    .mast,.wordmark{display:flex;align-items:center}
    .mast{justify-content:space-between;gap:.75rem;min-height:3.5rem;border-bottom:1px solid var(--line)}
    .wordmark{gap:.63rem;font-size:1rem;font-weight:740;white-space:nowrap}
    .wordmark svg{width:2rem;height:2rem;padding:.26rem;border:1px solid var(--border);border-radius:.5rem;background:#20292f;color:#cad9e0}
    .wordmark small{font-weight:490;font-size:.86rem;color:var(--muted)}
    .mast nav{display:flex;align-items:center}
    .mast nav a{display:grid;align-items:center;min-height:44px;padding:0 .15rem;font-size:.89rem}
    .eyebrow{font:600 .73rem/1.4 var(--mono);letter-spacing:.105em;text-transform:uppercase}
    h1,h2,p{margin:0}
    h1{font-size:clamp(2.12rem,5.6vw,4.13rem);font-weight:640;line-height:1.05;letter-spacing:-.059em}
    h2{font-size:1rem;font-weight:670}
    p,.caption,.hint,.connection footer,summary{color:var(--muted)}
    .intro{padding:clamp(1.5rem,4vw,3rem) 0 clamp(1rem,2.4vw,1.65rem)}
    .intro p{margin-top:.56rem;max-width:52ch}
    .intro .eyebrow{margin:0 0 .45rem;color:var(--cyan)}
    .connection{display:grid;grid-template-columns:minmax(0,1fr);gap:clamp(1rem,3vw,2.4rem);padding:clamp(1.2rem,3vw,2rem);border:1px solid var(--border);border-radius:1rem;background:var(--panel);box-shadow:0 12px 32px #0004}
    .connection[data-state="ready"]{border-color:#527961}
    .connection-copy{min-width:0;align-self:center}
    .connection-copy .eyebrow{margin-bottom:.6rem}
    .indicator{display:flex;align-items:baseline;gap:.65rem;color:var(--ink);font-size:clamp(1.5rem,3.4vw,2.58rem);font-weight:680;line-height:1.1;letter-spacing:-.05em;overflow-wrap:anywhere}
    .indicator::before{content:"";flex:0 0 .59rem;height:.59rem;align-self:flex-start;margin-top:.49em;border-radius:50%;background:var(--waiting)}
    .connection[data-state="ready"] .indicator::before{background:var(--mint);box-shadow:0 0 0 4px #b1ecc620}
    .hint,.caption,.receiver-hint{margin-top:.65rem;max-width:43ch}
    .test-row{display:flex;flex-wrap:wrap;align-items:center;gap:.65rem 1rem;margin-top:1rem}
    .test-row p{max-width:44ch}
    .test-row p:empty{display:none}
    .device-map{display:grid;align-content:center;align-self:center;min-width:0;padding:.65rem clamp(.65rem,2vw,1.25rem);border:1px solid var(--line);border-radius:.75rem;background:radial-gradient(circle,#50616c77 1px,transparent 1.5px) 0 0 / 15px 15px,#141a1e;color:#b7c4cc}
    .signal{display:block;height:auto;width:100%;max-width:25rem;margin-inline:auto}
    .signal .wire{stroke:#90a2ae;stroke-dasharray:2 10}
    .signal .flare{fill:#9badb8}
    .connection[data-state="ready"] .wire{stroke:var(--mint);stroke-dasharray:none}
    .connection[data-state="ready"] .flare{fill:var(--mint)}
    .connection[data-state="ready"] .node{stroke:var(--mint)}
    .device-labels{display:grid;grid-template-columns:1fr 1fr;width:100%;max-width:25rem;margin:.25rem auto 0;text-align:center;font:600 .73rem/1.4 var(--mono);letter-spacing:.08em}
    .last-receipt{grid-column:1/-1;border-top:1px solid var(--line);padding-top:.85rem;font-size:.87rem;overflow-wrap:anywhere}
    .statusline{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:.5rem;padding:.7rem 0}
    #desk-mode{padding:.35rem .65rem;border:1px solid var(--line);border-radius:999px;background:var(--panel)}
    .statusline button,.adaptive button.danger{border-color:#93636a;color:#ffdee1;background:#3b2327}
    .quicktools{display:grid;grid-template-columns:1fr 1fr;gap:.9rem}
    .quicktools>section{min-width:0;padding:1.05rem clamp(1rem,2.5vw,1.5rem);background:var(--panel);border:1px solid var(--line);border-radius:.75rem}
    .quicktools h2{margin-bottom:.3rem}
    .quicktools button{margin-top:.65rem}
    .quicktools details{margin-top:.25rem}
    details.tools{border-top:1px solid var(--line);padding:.18rem 0}
    #job-tools{margin-top:1.15rem}
    summary{min-height:44px;cursor:pointer;padding:.7rem 0;font-weight:630}
    summary:hover{color:var(--ink)}
    .tools section{padding:1rem 0;border-top:1px solid var(--line)}
    .tools p{margin:.35rem 0}
    .activity-list{list-style:none;margin:.35rem 0 0;padding:0}
    .activity-list li{display:flex;justify-content:space-between;gap:.75rem;padding:.53rem 0;border-bottom:1px solid var(--line)}
    .activity-list li:last-child{border-bottom:0}
    .activity-list time{font-size:.77rem;color:var(--muted)}
    .activity-list strong,.quiet{font-size:.86rem}
    .activity-list span{min-width:0}
    .activity-list .success{color:var(--mint)}
    .quiet{color:var(--muted)}
    label{display:block;margin:.65rem 0 .25rem;font-weight:600}
    button,input,textarea,select{max-width:100%;font:inherit;border-radius:.55rem}
    button{min-height:44px;padding:.63rem .9rem;border:1px solid transparent;font-weight:670;cursor:pointer}
    button.primary{background:#e2edf3;color:#172428}
    .connection[data-state="ready"] button.primary{background:var(--mint);color:#14261a}
    button.primary:hover:not(:disabled){filter:brightness(1.08)}
    button.subtle,.adaptive button{background:#283239;color:var(--ink);border-color:var(--border)}
    button.subtle:hover:not(:disabled){background:#34414a}
    button:disabled{opacity:.56;cursor:default}
    :focus-visible{outline:3px solid #d1e9ff;outline-offset:3px}
    input,textarea,select{width:100%;padding:.63rem .72rem;background:#13181c;color:var(--ink);border:1px solid var(--border)}
    output{display:block;white-space:pre-wrap;overflow-wrap:anywhere}
    output:not(:empty){margin:.45rem 0}
    .receiver-brand,.receiver-hint,.receiver-only{display:none}
    .receiver-app .desktop-only,.receiver-app #link-box,.receiver-app #device-summary,.receiver-app #ai-status{display:none}
    .receiver-app .receiver-brand,.receiver-app .receiver-hint{display:block}
    .receiver-app .receiver-only{display:grid}
    .receiver-app main{max-width:56rem}
    .receiver-app #start.receiving,.receiver-app #stop:disabled{display:none}
    .receiver-app .receiver-hint{max-width:37ch}
    @media(min-width:680px){.connection{grid-template-columns:minmax(0,1fr) minmax(15rem,41%)}}
    @media(max-width:679px){.device-map{padding-block:.45rem}.signal{max-height:5.75rem}.quicktools{grid-template-columns:minmax(0,1fr)}}
    @media(max-width:400px){.wordmark small{display:none}.test-row button{width:100%}}
    @media(forced-colors:active){.indicator::before{border:1px solid CanvasText}button{border-color:ButtonText}}
  </style>
</head>
<body{{BODY_MODE}}>
<main>
  <header class="mast">
    <span class="wordmark">
      <svg aria-hidden="true" viewBox="0 0 28 28" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round">
        <rect x="7" y="7" width="14" height="14" rx="3"/>
        <path d="M10 4v3m8-3v3m-8 14v3m8-3v3M4 10h3m-3 8h3m14-8h3m-3 8h3m-12-4h4m-2-2v4"/>
      </svg>
      OCP <small>Open Compute Protocol</small>
    </span>
    <nav class="desktop-only" aria-label="Job navigation"><a href="/device/receiver">Receiver</a></nav>
  </header>
  <div class="intro receiver-brand"><p class="eyebrow">Private workspace</p><h1>OCP Receiver</h1><p>This iPad receives work from your Mac when the app is open.</p></div>
  <div class="intro desktop-only"><p class="eyebrow">Private workspace</p><h1>Compute Desk</h1><p>Check a file on this Mac, or send work to your iPad.</p></div>
  <section id="receiver-card" class="connection receiver-only" aria-label="Receiver connection">
    <div class="connection-copy">
      <p class="eyebrow">Device link</p>
      <p class="indicator" role="status" id="receiver-status">Not receiving yet.</p>
      <p class="receiver-hint">Keep this app on screen to receive jobs. It reconnects when you open it again.</p>
      <div class="test-row">
        <button type="button" class="primary" id="start">Enable this iPad</button>
        <button type="button" class="subtle" id="stop" disabled>Pause receiving</button>
      </div>
      <details id="link-box" hidden><summary>Receiver link</summary>
        <label for="receiver-link">Receiver link</label><input id="receiver-link" readonly>
        <button type="button" class="subtle" id="copy">Copy Link</button><button type="button" class="subtle" id="share" hidden>Share Link</button>
      </details>
      <p id="ai-status" hidden></p><output id="device-summary" aria-label="What this device offers OCP"></output>
    </div>
    <div class="device-map" aria-hidden="true">
      <svg class="signal" aria-hidden="true" viewBox="0 0 408 125" fill="none">
        <path d="M17 25h122v76H17zM8 105h140M39 44h77M39 55h53" class="node" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
        <rect x="275" y="11" width="89" height="103" rx="10" class="node" stroke="currentColor" stroke-width="2"/>
        <path d="M289 27h61v68h-61zm24 77h13" class="node" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
        <path d="M154 63h108" class="wire" stroke-width="2" stroke-linecap="round"/>
        <circle cx="207" cy="63" r="5" class="flare"/>
      </svg>
      <div class="device-labels"><span>MAC</span><span>iPAD</span></div>
    </div>
  </section>
  <section id="sender-card" class="connection desktop-only" aria-label="iPad connection">
    <div class="connection-copy">
      <p class="eyebrow">Device link</p>
      <p id="ready-status" class="indicator" role="status">Looking for your iPad…</p>
      <p id="ready-hint" class="hint">Open OCP Receiver and leave it visible.</p>
      <div class="test-row">
        <button type="button" class="primary" id="test-ipad" hidden>Test iPad connection</button>
        <p role="status" id="send-status"></p>
      </div>
    </div>
    <div class="device-map" aria-hidden="true">
      <svg class="signal" aria-hidden="true" viewBox="0 0 408 125" fill="none">
        <path d="M17 25h122v76H17zM8 105h140M39 44h77M39 55h53" class="node" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
        <rect x="275" y="11" width="89" height="103" rx="10" class="node" stroke="currentColor" stroke-width="2"/>
        <path d="M289 27h61v68h-61zm24 77h13" class="node" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
        <path d="M154 63h108" class="wire" stroke-width="2" stroke-linecap="round"/>
        <circle cx="207" cy="63" r="5" class="flare"/>
      </svg>
      <div class="device-labels"><span>MAC</span><span>iPAD</span></div>
    </div>
    <footer id="last-receipt" class="last-receipt" hidden></footer>
  </section>
  <div class="statusline desktop-only" aria-label="Adaptive routing state">
    <span id="desk-mode" class="quiet" role="status">Checking compute mode…</span>
    <button id="desk-stop" type="button" hidden>Stop current jobs</button>
  </div>
  <div class="quicktools desktop-only">
    <section aria-labelledby="local-title">
      <h2 id="local-title">On this Mac</h2>
      <p class="quiet">A file checksum never leaves this browser.</p>
      <button type="button" class="subtle" id="desk-local-sample">Run a local sample</button>
      <details><summary>Check a file</summary>
        <label for="desk-file">File, up to 64 MiB</label><input type="file" id="desk-file">
        <button type="button" class="subtle" id="desk-local-run" disabled>Calculate checksum</button>
      </details>
      <p id="desk-local-status" role="status"></p><output id="desk-local-result" aria-label="Local SHA-256 fingerprint"></output>
    </section>
    <section aria-labelledby="history-title">
      <h2 id="history-title">Recent jobs</h2>
      <p id="desk-history-status" class="quiet" role="status">Checking recent jobs…</p>
      <ul class="activity-list" id="desk-history"></ul>
    </section>
  </div>
  <details class="tools desktop-only" id="job-tools">
    <summary>More compute tools</summary>
    <section aria-labelledby="sender-title"><h2 id="sender-title">Send text for a checksum</h2>
      <label for="ready-receivers">Ready devices</label>
      <select id="ready-receivers" aria-describedby="ready-status"><option value="">Choose a device</option></select>
      <details id="manual-target"><summary>Use a receiver link instead</summary>
        <label for="target">Receiver link or ID</label><input id="target" autocapitalize="off" spellcheck="false">
      </details>
      <label for="text">Text to checksum</label><textarea id="text" maxlength="16384" rows="3">OCP cross-device proof</textarea>
      <button type="button" class="subtle" id="send">Send Checksum Job</button>
      <output id="fingerprint" aria-label="SHA-256 fingerprint"></output>
      <button type="button" class="subtle" id="copy-result" hidden>Copy Checksum</button>
    </section>
    <section aria-labelledby="vector-title"><h2 id="vector-title">AI ranking sample</h2>
      <p>Rank three sample vectors. Your current compute mode picks the device automatically.</p>
      <button type="button" class="subtle" id="rank">Run AI Ranking Sample</button>
      <p role="status" id="rank-status"></p><output id="ranking" aria-label="Ranking result"></output>
    </section>
  </details>
  <details class="tools desktop-only" id="desk-controls">
    <summary>Adaptive settings</summary>
    {{DESK_CONTROLS}}
  </details>
  <details class="tools desktop-only">
    <summary>Developer details</summary>
    <p><a href="/desktop/advanced">Classic dashboard</a> · <a href="/live">Inbox and live activity</a> · <a href="/control">Full control</a> · <a href="/mesh/manifest">Protocol manifest</a></p>
  </details>
</main>
<script>
{{BROWSER_CLIENT}}
  const workerCode = `{{SHA256_WORKER}}`;
  const vectorCode = `{{VECTOR_WORKER}}`;
  const receiverKey = "ocp_browser_receiver_v1";
  const PAGE_VERSION = "{{PAGE_VERSION}}";
  const WEBLLM_URL = "/device/vendor/web-llm.js";
  const lookup = (id) => document.getElementById(id);
  const start = lookup("start");
  const stop = lookup("stop");
  const send = lookup("send");
  const testIpad = lookup("test-ipad");
  let singleIpad = "";
  let sending = false;
  const receiverStatus = lookup("receiver-status");
  const sendStatus = lookup("send-status");
  const target = lookup("target");
  const receiverOnly = document.body.classList.contains("receiver-app");
  const query = new URLSearchParams(location.search);
  const isIPad = /iPad/i.test(navigator.userAgent) ||
    (/Macintosh/i.test(navigator.userAgent) && navigator.maxTouchPoints > 1);
  const movingToReceiver = !receiverOnly && location.pathname === "/device/dispatch" &&
    isIPad && !query.has("worker") && !query.has("send");
  if (movingToReceiver) {
    // The browser client has already consumed any approved operator fragment.
    // Same-origin navigation retains the existing receiver opt-in and keeps the
    // receiver manifest consistent for people installing from an old bookmark.
    location.replace("/device/receiver");
  }
  if (receiverOnly) lookup("receiver-status").textContent = "Not receiving yet.";
  const picker = lookup("ready-receivers");
  const readyStatus = lookup("ready-status");
  const manualTarget = lookup("manual-target");
  const validReceiver = /^browser-[A-Za-z0-9_-]{24}$/;
  const share = lookup("share");
  const fingerprintOutput = lookup("fingerprint");
  const copyResult = lookup("copy-result");
  share.hidden = typeof navigator.share !== "function";
  target.value = new URLSearchParams(location.search).get("worker") || "";
  if (target.value) {
    manualTarget.open = true;
    lookup("job-tools").open = true;
  }
  picker.onchange = () => {
    if (picker.value) {
      target.value = "";
      manualTarget.open = false;
    }
  };
  target.oninput = () => { if (target.value.trim()) picker.value = ""; };
  const call = (action, data = {}) => fetchJson("/device/dispatch", {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ action, ...data })
  });
  const pause = (ms = 2000) => new Promise((resolve) => setTimeout(resolve, ms));
  let receiver;
  let discoveryPending = false;
  const lastReceiptKey = "ocp_last_verified_at_v1";
  function showReceipt(ts) {
    if (!Number.isFinite(ts) || ts <= 0 || ts > Date.now() + 60000) return;
    const receipt = lookup("last-receipt");
    receipt.textContent = "Last verified on this Mac: " + new Intl.DateTimeFormat(undefined,
      { dateStyle: "medium", timeStyle: "short" }).format(ts);
    receipt.hidden = false;
  }
  try { showReceipt(Number(localStorage.getItem(lastReceiptKey))); } catch {}
  function showReadyStatus(message, hint, ready = false) {
    if (readyStatus.textContent !== message) readyStatus.textContent = message;
    lookup("ready-hint").textContent = hint;
    lookup("sender-card").dataset.state = ready ? "ready" : "waiting";
  }
  function receiverState(message, ready = false) {
    receiverStatus.textContent = message;
    lookup("receiver-card").dataset.state = ready ? "ready" : "waiting";
  }
  async function refreshReadyDevices() {
    if (document.visibilityState !== "visible" || discoveryPending) return;
    discoveryPending = true;
    try {
      const response = await call("discover");
      const options = response.receivers
        .filter(row => validReceiver.test(row.worker_id) && row.worker_id !== receiver?.worker_id)
        .sort((a, b) => a.label.localeCompare(b.label) || a.worker_id.localeCompare(b.worker_id));
      const selected = picker.value;
      const entries = [new Option("Choose a device", "")];
      const totals = new Map();
      const seen = new Map();
      for (const row of options) totals.set(row.label, (totals.get(row.label) || 0) + 1);
      for (const row of options) {
        const index = (seen.get(row.label) || 0) + 1;
        seen.set(row.label, index);
        entries.push(new Option(totals.get(row.label) > 1 ? row.label + " " + index : row.label, row.worker_id));
      }
      if (entries.length !== picker.options.length || entries.some((entry, index) =>
        entry.value !== picker.options[index]?.value || entry.text !== picker.options[index]?.text)) {
        picker.replaceChildren(...entries);
        picker.value = options.some(row => row.worker_id === selected) ? selected : "";
      }
      const ipads = options.filter(row => row.label === "iPad");
      singleIpad = ipads.length === 1 ? ipads[0].worker_id : "";
      testIpad.hidden = !singleIpad;
      if (singleIpad) showReadyStatus("iPad ready", "Run a connection test when you need one.", true);
      else if (ipads.length > 1) showReadyStatus("More than one iPad ready", "Choose the intended device under More compute tools.", true);
      else showReadyStatus("Waiting for your iPad", "Open OCP Receiver on the iPad and leave it on screen.");
    } catch (error) {
      singleIpad = "";
      testIpad.hidden = true;
      if (picker.options.length !== 1) picker.replaceChildren(new Option("Choose a device", ""));
      if (/authorization required|401|403/i.test(error.message)) {
        showReadyStatus("Private access required", "Open OCP Private on the Mac to authorize this page.");
      } else showReadyStatus("Connection interrupted", "OCP is trying to reconnect.");
    } finally {
      discoveryPending = false;
    }
  }
  if (!receiverOnly && !movingToReceiver) {
    void refreshReadyDevices();
    setInterval(refreshReadyDevices, 2500);
    document.addEventListener("visibilitychange", refreshReadyDevices);
  }
  {{LOCAL_CHECKSUM}}
  if (!receiverOnly && !movingToReceiver) {
    const labels = {completed:"Complete",failed:"Failed",cancelled:"Cancelled",queued:"Queued",
      running:"Running",claimed:"Running",resuming:"Resuming",retry_wait:"Retrying"};
    let historyBusy = false;
    async function refreshDeskHistory() {
      if (document.visibilityState !== "visible" || historyBusy) return;
      historyBusy = true;
      const status = lookup("desk-history-status"), list = lookup("desk-history");
      try {
        const data = await call("desk_history");
        list.replaceChildren(...data.jobs.map(job => {
          const row = document.createElement("li"), title = document.createElement("span"),
            stamp = document.createElement("time"), state = document.createElement("strong");
          title.textContent = job.label;
          stamp.dateTime = job.updated_at;
          const date = new Date(job.updated_at);
          stamp.textContent = Number.isFinite(date.getTime()) ? " · " + date.toLocaleTimeString([], {hour:"2-digit",minute:"2-digit"}) : "";
          title.append(stamp);
          state.textContent = labels[job.status] || "Other";
          if (job.status === "completed") state.className = "success";
          row.append(title, state);
          return row;
        }));
        status.textContent = data.jobs.length ? "From your private coordinator" : "No jobs yet.";
      } catch {
        status.textContent = "Recent jobs are unavailable.";
        list.replaceChildren();
      } finally { historyBusy = false; }
    }
    void refreshDeskHistory();
    setInterval(refreshDeskHistory, 6000);
    document.addEventListener("visibilitychange", refreshDeskHistory);
    const file = lookup("desk-file"), sample = lookup("desk-local-sample"), run = lookup("desk-local-run"),
      result = lookup("desk-local-result"), info = lookup("desk-local-status");
    let localBusy = false;
    function syncFile() { sample.disabled = !checksumSupported || localBusy; run.disabled = !checksumSupported || localBusy || !file.files[0]; }
    file.addEventListener("change", syncFile);
    function localChecksum(input) {
      if (!input || localBusy || !checksumSupported) return;
      if (input.size > 64 * 1024 * 1024) { result.textContent = ""; info.textContent = "Choose a file under 64 MiB."; return; }
      localBusy = true; syncFile(); result.textContent = ""; info.textContent = "Checking on this Mac…";
      runLocalChecksum(input, (message, fingerprint) => {
        result.textContent = fingerprint || "";
        info.textContent = message;
        localBusy = false; syncFile();
      });
    }
    sample.addEventListener("click", () => localChecksum(checksumSample));
    run.addEventListener("click", () => localChecksum(file.files[0]));
    if (!checksumSupported) info.textContent = checksumHelp;
    syncFile();
  }
  let wakeLock = null;
  let engine = null;
  let engineModel = "";
  let webllm = null;

  async function keepAwake() {
    try {
      if ("wakeLock" in navigator && !wakeLock && document.visibilityState === "visible") {
        wakeLock = await navigator.wakeLock.request("screen");
        wakeLock.addEventListener("release", () => { wakeLock = null; });
      }
    } catch {
      // Without a wake lock the device's own auto-lock setting applies.
    }
  }
  document.addEventListener("visibilitychange", () => { if (receiver) void keepAwake(); });

  async function describeDevice() {
    const device = {
      user_agent: navigator.userAgent, platform: navigator.platform || "",
      logical_cpus: navigator.hardwareConcurrency || 0, max_touch_points: navigator.maxTouchPoints || 0,
      screen_width: screen.width, screen_height: screen.height, page_version: PAGE_VERSION,
      webgpu: false, shader_f16: false,
    };
    if (typeof navigator.deviceMemory === "number") device.device_memory_gb = navigator.deviceMemory;
    try {
      const adapter = navigator.gpu && await navigator.gpu.requestAdapter({ powerPreference: "high-performance" });
      if (adapter) {
        device.webgpu = true;
        device.shader_f16 = adapter.features.has("shader-f16");
        device.max_buffer_mb = Math.round(adapter.limits.maxBufferSize / 1048576);
        const info = adapter.info || {};
        device.gpu_vendor = info.vendor || "";
        device.gpu_architecture = info.architecture || "";
        device.gpu_description = info.description || "";
      }
    } catch {
      // WebGPU is optional; checksum and ranking jobs still work.
    }
    try {
      device.persistent_storage = !!(navigator.storage && await navigator.storage.persist());
    } catch {
      device.persistent_storage = false;
    }
    const summary = [device.webgpu ? "WebGPU" : "no WebGPU", device.shader_f16 ? "f16 shaders" : "no f16",
      device.logical_cpus + " CPU threads"];
    lookup("device-summary").textContent = "This device offers: " + summary.join(" · ") +
      (device.webgpu && device.shader_f16 ? " · on-device AI (Gemma 4, Qwen 3.5)" : "");
    return device;
  }

  function aiStatus(text) {
    const node = lookup("ai-status");
    node.hidden = !text;
    node.textContent = text;
  }

  async function generate(job, delivery) {
    try {
      return await generateOnce(job, delivery);
    } catch (error) {
      // WebLLM can lose GPU objects between requests (seen with Gemma 4); rebuild once and retry.
      if (!/disposed|device.*lost/i.test(String(error && error.message))) throw error;
      const broken = engine;
      engine = null;
      engineModel = "";
      try { await broken?.unload(); } catch { /* already gone */ }
      aiStatus("Rebuilding the model after a GPU error…");
      const retried = await generateOnce(job, delivery);
      retried.timings.retried = true;
      return retried;
    }
  }

  async function generateOnce(job, delivery) {
    let lastReport = 0;
    const report = (stage, fraction, text) => {
      const now = Date.now();
      if (now - lastReport < 3000) return;
      lastReport = now;
      call("progress", { ...delivery, stage, fraction, text }).catch(() => {});
    };
    const loadStarted = performance.now();
    const cached = engine !== null && engineModel === job.model;
    if (!cached) {
      aiStatus("Loading " + job.model + " on this device…");
      webllm = webllm || await import(WEBLLM_URL);
      const progress = ({ progress, text }) => {
        aiStatus(text);
        report("loading", progress, text);
      };
      if (engine) {
        engine.setInitProgressCallback(progress);
        await engine.reload(job.model);
      } else {
        engine = await webllm.CreateMLCEngine(job.model, { initProgressCallback: progress });
      }
      engineModel = job.model;
    }
    const loadMs = performance.now() - loadStarted;
    aiStatus("Generating with " + job.model + "…");
    const heartbeat = setInterval(() => report("generating"), 5000);
    const started = performance.now();
    try {
      const request = { messages: job.messages, max_tokens: job.max_tokens, stream: false };
      if (typeof job.temperature === "number") request.temperature = job.temperature;
      if (typeof job.seed === "number") request.seed = job.seed;
      if (job.model.startsWith("Qwen3")) request.extra_body = { enable_thinking: false };
      const reply = await engine.chat.completions.create(request);
      const usage = reply.usage || {};
      const extra = usage.extra || {};
      aiStatus("Finished a " + job.model + " job on this device. Model stays loaded.");
      return {
        model: job.model,
        text: (reply.choices?.[0]?.message?.content || "").replace(/^\\s*<think>\\s*<\\/think>\\s*/, ""),
        usage: { prompt_tokens: usage.prompt_tokens || 0, completion_tokens: usage.completion_tokens || 0 },
        timings: {
          load_ms: loadMs, generate_ms: performance.now() - started, cached,
          ...(extra.prefill_tokens_per_s ? { prefill_tokens_per_s: extra.prefill_tokens_per_s } : {}),
          ...(extra.decode_tokens_per_s ? { decode_tokens_per_s: extra.decode_tokens_per_s } : {}),
        },
      };
    } finally {
      clearInterval(heartbeat);
    }
  }

  async function runJob(job) {
    if (job.kind === "ai.vector_rank") return compute(vectorCode, { query: job.query, candidates: job.candidates });
    if (job.kind === "browser.sha256") return compute(workerCode, new Blob([job.text]));
    throw new Error("Unsupported job kind " + job.kind);
  }

  function compute(code, payload) {
    return new Promise((resolve, reject) => {
      const url = URL.createObjectURL(new Blob([code], { type: "text/javascript" }));
      let worker;
      function finish() {
        worker?.terminate();
        URL.revokeObjectURL(url);
      }
      try {
        worker = new Worker(url);
        worker.onmessage = ({ data }) => {
          finish();
          if (data.error) reject(new Error(data.error));
          else resolve(data);
        };
        worker.onerror = () => {
          finish();
          reject(new Error("Could not run the browser job."));
        };
        worker.postMessage(payload);
      } catch (error) {
        finish();
        reject(error);
      }
    });
  }

  async function receive(credentials) {
    let waitingForFirstPoll = true;
    let connectionWasLost = false;
    while (receiver === credentials) {
      if (document.visibilityState !== "visible") {
        await pause(1000);
        continue;
      }
      try {
        const job = await call("receive", { ...credentials, wait_seconds: waitingForFirstPoll ? 0 : 10 });
        if (receiver === credentials && (connectionWasLost || waitingForFirstPoll)) {
          receiverState("Ready for jobs from your Mac.", true);
          connectionWasLost = false;
          waitingForFirstPoll = false;
        }
        if (job.page_version && job.page_version !== PAGE_VERSION && job.status !== "claimed") {
          receiverStatus.textContent = "OCP updated this page. Reloading…";
          location.reload();
          return;
        }
        if (job.status === "claimed") {
          const delivery = { ...credentials, job_id: job.job_id, attempt_id: job.attempt_id };
          let result;
          try {
            result = job.kind === "ai.generate" ? await generate(job, delivery) : await runJob(job);
          } catch (error) {
            result = { failed: true, error: String(error && error.message || error).slice(0, 300) };
            if (job.kind === "ai.generate") {
              aiStatus("On-device AI failed: " + result.error + ". The model will be reloaded for the next job.");
              const broken = engine;
              engine = null;
              engineModel = "";
              try { await broken?.unload(); } catch { /* the GPU device may already be gone */ }
              try {
                const device = await describeDevice();
                await call("describe", { ...credentials, device });
              } catch { /* re-advertising is best effort */ }
            }
          }
          const completed = await call("finish", { ...delivery, ...result });
          if (receiver === credentials) receiverState(completed.status === "completed"
            ? "Job complete. Ready for another."
            : "The last job failed. Ready for another.", true);
        }
      } catch (error) {
        if (receiver === credentials) {
          connectionWasLost = true;
          receiverState(/authorization required|401|403/i.test(error.message) ?
            "Private access required. Check Tailscale." : "Can’t reach your Mac. Reconnecting…");
        }
        await pause(2000);
      }
    }
  }

  function remember(credentials) {
    try {
      if (credentials) localStorage.setItem(receiverKey, JSON.stringify(credentials));
      else localStorage.removeItem(receiverKey);
    } catch {
      // Browsers that block storage can still receive for this page visit.
    }
  }

  let resumeTimer;
  let resumeDelay = 1500;
  let starting = false;
  function savedReceiver() {
    try {
      const saved = JSON.parse(localStorage.getItem(receiverKey));
      return saved?.worker_id && saved?.receiver_token ? saved : null;
    } catch { return null; }
  }
  function retryRemembered() {
    clearTimeout(resumeTimer);
    const saved = savedReceiver();
    if (!saved || receiver || document.visibilityState !== "visible") return;
    resumeTimer = setTimeout(() => {
      const current = savedReceiver();
      if (current && document.visibilityState === "visible" && !receiver) void startReceiving(current);
    }, resumeDelay);
  }
  async function startReceiving(saved) {
    if (starting || receiver) return;
    starting = true;
    clearTimeout(resumeTimer);
    start.disabled = true;
    if (receiverOnly) receiverState("Connecting to your Mac…");
    try {
      const device = await describeDevice();
      if (saved) {
        await call("resume", saved);
        await call("describe", { ...saved, device });
      }
      receiver = saved || await call("register", { logical_cpus: navigator.hardwareConcurrency, device });
      void keepAwake();
      remember(receiver);
      const link = new URL(location.pathname, location.origin);
      link.searchParams.set("worker", receiver.worker_id);
      lookup("receiver-link").value = link.href;
      lookup("link-box").hidden = false;
      stop.disabled = false;
      start.classList.add("receiving");
      resumeDelay = 1500;
      receiverState("Connecting to your Mac…");
      void receive(receiver);
    } catch (error) {
      const invalid = /^Browser receiver not found|^Invalid browser receiver credentials/.test(error.message);
      if (invalid) {
        remember(null);
        receiverState("Enable this iPad again to reconnect.");
      } else if (saved) {
        receiverState(/authorization required|401|403/i.test(error.message) ?
          "Private access required. Check Tailscale." : "Can’t reach your Mac. Reconnecting…");
        retryRemembered();
        resumeDelay = Math.min(resumeDelay * 2, 15000);
      } else receiverState(/authorization required|401|403/i.test(error.message) ?
        "Private access required. Check Tailscale." : error.message);
      start.disabled = false;
    } finally {
      starting = false;
    }
  }
  start.onclick = () => startReceiving(savedReceiver());
  if (receiverOnly) {
    window.addEventListener("online", retryRemembered);
    document.addEventListener("visibilitychange", retryRemembered);
  }
  stop.onclick = async () => {
    const credentials = receiver;
    receiver = null;
    clearTimeout(resumeTimer);
    start.classList.remove("receiving");
    remember(null);
    stop.disabled = true;
    lookup("link-box").hidden = true;
    try {
      await call("stop", credentials);
      receiverState("Paused. Enable this iPad to reconnect.");
    } catch (error) {
      receiverStatus.textContent = error.message;
    } finally {
      start.disabled = false;
    }
  };
  lookup("copy").onclick = async () => {
    try {
      await copyText(lookup("receiver-link").value);
      receiverStatus.textContent = "Receiver link copied.";
    } catch {
      lookup("receiver-link").select();
    }
  };

  share.onclick = async () => {
    try {
      await navigator.share({ title: "OCP job receiver", url: lookup("receiver-link").value });
    } catch (error) {
      if (error.name !== "AbortError") receiverStatus.textContent = "Use Copy Link to share the receiver.";
    }
  };
  copyResult.onclick = async () => {
    try {
      await copyText(fingerprintOutput.textContent);
      sendStatus.textContent = "Checksum copied.";
    } catch {
      sendStatus.textContent = "Select the checksum to copy it.";
    }
  };

  const ipadTestText = "OCP private iPad connection test";
  const ipadTestHash = "ff09358fd1a635056bc334322a1006f49b91b725686187e100615e671f4b2661";
  async function sendChecksum(id, text, quickTest = false) {
    if (sending) return;
    sending = true;
    send.disabled = testIpad.disabled = true;
    fingerprintOutput.textContent = "";
    copyResult.hidden = true;
    try {
      if (id.includes("://")) id = new URL(id).searchParams.get("worker") || "";
      if (!validReceiver.test(id)) throw new Error("Choose a ready device first.");
      const job = await call("send", { worker_id: id, text });
      if (job.status !== "queued") throw new Error("OCP could not queue this job.");
      sendStatus.textContent = "Queued for the selected browser…";
      for (let check = 0; check < 45; check++) {
        await pause();
        const result = await call("status", { job_id: job.job_id });
        if (result.status === "completed") {
          if (quickTest && (result.worker_id !== id || result.fingerprint !== ipadTestHash)) {
            throw new Error("The iPad test did not return the expected receipt.");
          }
          sendStatus.textContent = quickTest ? "Verified on iPad." : "Completed on the receiving browser.";
          if (quickTest) {
            const now = Date.now();
            showReceipt(now);
            try { localStorage.setItem(lastReceiptKey, String(now)); } catch {}
          }
          fingerprintOutput.textContent = result.fingerprint;
          copyResult.hidden = false;
          return;
        }
        if (result.status === "cancelled") throw new Error("The receiver went offline before accepting the job.");
        if (!["queued", "running", "retry_wait"].includes(result.status)) {
          throw new Error("The receiving browser could not complete the job.");
        }
      }
      sendStatus.textContent = "The job is still pending. Check that the receiver page is open.";
    } catch (error) {
      sendStatus.textContent = error.message;
    } finally {
      sending = false;
      send.disabled = testIpad.disabled = false;
    }
  }
  send.onclick = () => sendChecksum(picker.value || target.value.trim(), lookup("text").value);
  testIpad.onclick = () => { if (singleIpad) void sendChecksum(singleIpad, ipadTestText, true); };

  lookup("rank").onclick = async (event) => {
    const button = event.currentTarget;
    const status = lookup("rank-status");
    const output = lookup("ranking");
    button.disabled = true;
    output.textContent = "";
    status.textContent = "Choosing a worker…";
    try {
      const placed = await fetchJson("/mesh/offload/run", {
        method:"POST", headers:{"Content-Type":"application/json"},
        body:JSON.stringify({kind:"ai.vector_rank", prefer:"auto", wait_seconds:0,
          query:[1,0,0], candidates:[[0,1,0],[1,0,0],[0.6,0.8,0]]}),
      });
      const device = placed.decision?.worker?.device_kind;
      const location = placed.placement === "local" ? "this Mac" :
        device === "ipad" ? "iPad" : "the receiving device";
      const showResult = (result) => {
        status.textContent = "Completed on " + location + ".";
        output.textContent = result.ranking.map(({ index, score }) =>
          "Candidate " + (index + 1) + " · " + score.toFixed(3)).join("  /  ");
      };
      if (placed.status === "completed") { showResult(placed); return; }
      if (!placed.job_id || placed.status !== "queued") throw new Error("No eligible device could accept this job.");
      status.textContent = "Assigned to " + location + ".";
      for (let check = 0; check < 35; check++) {
        await pause();
        const result = await call("status", { job_id: placed.job_id });
        if (result.status === "completed") {
          if (result.worker_id !== placed.decision?.worker?.worker_id) {
            throw new Error("The receiving device could not be verified.");
          }
          showResult(result);
          return;
        }
        if (!["queued", "running", "retry_wait","resuming"].includes(result.status)) {
          throw new Error("The job ended with status " + result.status + ".");
        }
      }
      status.textContent = "This job is still pending. Check that the receiver is open.";
    } catch (error) {
      status.textContent = error.message;
    } finally {
      button.disabled = false;
    }
  };
  if (!window.isSecureContext || typeof Worker !== "function" || !window.crypto?.subtle) {
    start.disabled = true;
    receiverStatus.textContent = "Open this page over HTTPS in a current browser to receive jobs.";
  } else {
    try {
      const saved = savedReceiver();
      if (saved && !movingToReceiver && document.visibilityState === "visible") void startReceiving(saved);
    } catch {
      // A manual opt-in remains available when storage cannot be read.
    }
  }
</script>
</body>
</html>"""


PAGE_VERSION = hashlib.sha256(
    (BROWSER_DISPATCH_PAGE + SHA256_WORKER_SCRIPT + VECTOR_WORKER_SCRIPT + build_browser_client_script()).encode()
).hexdigest()[:12]
