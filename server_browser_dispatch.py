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

from mesh_protocol import MeshPolicyError
from server_browser_client import build_browser_client_script
from server_device_jobs import SHA256_WORKER_SCRIPT


JOB_KIND = "browser.sha256"
MAX_TEXT_BYTES = 16384
READY_FOR = timedelta(seconds=20)
FINISH_LOCK = Lock()


def _browser_worker(mesh, worker_id):
    worker = mesh._row_to_worker(mesh._get_worker_row(str(worker_id or "")))
    if not worker or worker.get("capabilities") != [JOB_KIND]:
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
    if job.get("kind") != JOB_KIND:
        raise MeshPolicyError("Browser job not found.")
    return job


def dispatch_browser_job(mesh, data):
    action = data.get("action")
    if action == "register":
        token = secrets.token_urlsafe(32)
        worker = mesh.register_worker(
            worker_id="browser-" + secrets.token_urlsafe(18),
            capabilities=[JOB_KIND],
            labels=["browser"],
            metadata={"receiver_token_sha256": hashlib.sha256(token.encode()).hexdigest()},
        )
        return {"worker_id": worker["id"], "receiver_token": token}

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
        job = _browser_job(mesh, data.get("job_id"))
        worker_id = job["requirements"]["worker_id"]
        if job["status"] == "queued" and not _is_receiving(_browser_worker(mesh, worker_id)):
            # An abandoned foreground session cannot accept its queued work.
            job = mesh.cancel_job(job["id"], reason="browser_receiver_offline")
        result = {"status": job["status"], "worker_id": worker_id}
        if job["status"] == "completed":
            artifact = mesh.get_artifact(job["result_ref"]["id"])
            payload = json.loads(base64.b64decode(artifact["content_base64"]))
            result["fingerprint"] = payload["fingerprint"]
        return result

    if action not in ("receive", "finish", "stop"):
        raise MeshPolicyError("Unknown browser dispatch action.")
    worker = _receiver(mesh, data)
    if action == "stop":
        mesh.heartbeat_worker(worker["id"], status="inactive")
        return {"status": "inactive"}
    if action == "receive":
        claim = mesh.claim_next_job(worker["id"], ttl_seconds=60)
        if claim["status"] != "claimed":
            return {"status": "idle"}
        return {
            "status": "claimed",
            "job_id": claim["job"]["id"],
            "attempt_id": claim["attempt"]["id"],
            "text": claim["job"]["payload_inline"]["text"],
        }

    with FINISH_LOCK:
        return _finish_job(mesh, worker, data)


def _finish_job(mesh, worker, data):
    job = _browser_job(mesh, data.get("job_id"))
    attempt_id = str(data.get("attempt_id") or "")
    if job["requirements"]["worker_id"] != worker["id"]:
        raise MeshPolicyError("This browser does not own that job.")
    attempt = next((item for item in job["attempts"] if item["id"] == attempt_id), None)
    if attempt is None or attempt["worker_id"] != worker["id"]:
        raise MeshPolicyError("Invalid browser job attempt.")
    if attempt["status"] == "completed":
        return {"status": "completed"}
    if attempt["status"] not in ("claimed", "running") or job["metadata"].get("current_attempt_id") != attempt_id:
        raise MeshPolicyError("The browser job attempt has expired.")
    if data.get("failed") is True:
        attempt_result = mesh.fail_job_attempt(attempt_id, error="Browser execution failed", retryable=False)
    else:
        fingerprint = data.get("fingerprint")
        if not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
            raise MeshPolicyError("Invalid SHA-256 fingerprint.")
        attempt_result = mesh.complete_job_attempt(attempt_id, {"fingerprint": fingerprint}, executor=worker["id"])
    return {"status": attempt_result["status"]}


def render_browser_dispatch_page() -> str:
    return BROWSER_DISPATCH_PAGE.replace("{{BROWSER_CLIENT}}", build_browser_client_script()).replace(
        "{{SHA256_WORKER}}", SHA256_WORKER_SCRIPT
    )


BROWSER_DISPATCH_PAGE = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta http-equiv="Content-Security-Policy"
        content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; worker-src blob:; child-src blob:; connect-src 'self'; form-action 'none'; base-uri 'none'">
  <title>Send a Job to Another Device · OCP</title>
  <style>
    :root { color-scheme: dark; font: 100%/1.5 system-ui, sans-serif; color: #ecf4f6; background: #071217; }
    main { max-width: 42rem; margin: 0 auto; padding: clamp(1rem, 5vw, 3rem); }
    a { color: #a9e4fb; }
    nav { display: flex; flex-wrap: wrap; gap: .75rem; }
    nav a { display: inline-flex; align-items: center; min-height: 44px; }
    h1, h2 { line-height: 1.15; }
    p { color: #bbced3; }
    section { padding: 1rem 1.2rem; margin: 1rem 0; border: 1px solid #345058; border-radius: 1rem; background: #0d191e; }
    label { display: block; margin: .65rem 0 .2rem; font-weight: 600; }
    input, textarea { box-sizing: border-box; display: block; width: 100%; padding: .5rem; font: inherit; }
    button { min-height: 44px; margin: .55rem .3rem 0 0; padding: .45rem .7rem; font: inherit; font-weight: 650;
             background: #68f2a7; color: #071217; border: none; border-radius: .5rem; cursor: pointer; }
    button:disabled { opacity: .5; cursor: default; }
    output { display: block; font-family: ui-monospace, monospace; overflow-wrap: anywhere; }
    [role=status] { margin-bottom: 0; }
  </style>
</head>
<body>
<main>
  <nav aria-label="Job navigation">
    <a href="/app">← Jobs</a>
    <a href="/device">Run on This Device</a>
  </nav>
  <h1>Send a Job to Another Device</h1>
  <p>Send text for another browser to checksum. OCP carries the text and result between the two devices.</p>
  <section aria-labelledby="receiver-title">
    <h2 id="receiver-title">Receive on this device</h2>
    <p>Start receiving, then share the link with the sender. Keep this page visible while receiving.</p>
    <button type="button" id="start">Start Receiving</button>
    <button type="button" id="stop" disabled>Stop Receiving</button>
    <div id="link-box" hidden>
      <label for="receiver-link">Receiver link</label>
      <input id="receiver-link" readonly>
      <button type="button" id="copy">Copy Link</button>
      <button type="button" id="share" hidden>Share Link</button>
    </div>
    <p role="status" id="receiver-status"></p>
  </section>
  <section aria-labelledby="sender-title">
    <h2 id="sender-title">Send to a receiver</h2>
    <label for="target">Receiver link or ID</label>
    <input id="target" autocapitalize="off" spellcheck="false">
    <label for="text">Text to checksum</label>
    <textarea id="text" maxlength="16384" rows="3">OCP cross-device proof</textarea>
    <button type="button" id="send">Send Checksum Job</button>
    <p role="status" id="send-status"></p>
    <output id="fingerprint" aria-label="SHA-256 fingerprint"></output>
    <button type="button" id="copy-result" hidden>Copy Checksum</button>
  </section>
</main>
<script>
{{BROWSER_CLIENT}}
  const workerCode = `{{SHA256_WORKER}}`;
  const lookup = (id) => document.getElementById(id);
  const start = lookup("start");
  const stop = lookup("stop");
  const send = lookup("send");
  const receiverStatus = lookup("receiver-status");
  const sendStatus = lookup("send-status");
  const target = lookup("target");
  const share = lookup("share");
  const fingerprintOutput = lookup("fingerprint");
  const copyResult = lookup("copy-result");
  share.hidden = typeof navigator.share !== "function";
  target.value = new URLSearchParams(location.search).get("worker") || "";
  const call = (action, data = {}) => fetchJson("/device/dispatch", {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ action, ...data })
  });
  const pause = () => new Promise((resolve) => setTimeout(resolve, 2000));
  let receiver;

  function checksum(text) {
    return new Promise((resolve, reject) => {
      const url = URL.createObjectURL(new Blob([workerCode], { type: "text/javascript" }));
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
          else resolve(data.fingerprint);
        };
        worker.onerror = () => {
          finish();
          reject(new Error("Could not compute checksum."));
        };
        worker.postMessage(new Blob([text]));
      } catch (error) {
        finish();
        reject(error);
      }
    });
  }

  async function receive(credentials) {
    while (receiver === credentials) {
      if (document.visibilityState === "visible") {
        try {
          const job = await call("receive", credentials);
          if (job.status === "claimed") {
            const delivery = { ...credentials, job_id: job.job_id, attempt_id: job.attempt_id };
            let result;
            try {
              result = { fingerprint: await checksum(job.text) };
            } catch {
              result = { failed: true };
            }
            const completed = await call("finish", { ...delivery, ...result });
            if (receiver === credentials) receiverStatus.textContent = completed.status === "completed"
              ? "Completed a job on this device. Ready for another."
              : "The last job failed. Ready for another.";
          }
        } catch (error) {
          if (receiver === credentials) receiverStatus.textContent = error.message;
        }
      }
      await pause();
    }
  }

  start.onclick = async () => {
    start.disabled = true;
    try {
      receiver = await call("register");
      const link = new URL(location.pathname, location.origin);
      link.searchParams.set("worker", receiver.worker_id);
      lookup("receiver-link").value = link.href;
      lookup("link-box").hidden = false;
      stop.disabled = false;
      receiverStatus.textContent = "Ready to receive on this device.";
      void receive(receiver);
    } catch (error) {
      receiverStatus.textContent = error.message;
      start.disabled = false;
    }
  };
  stop.onclick = async () => {
    const credentials = receiver;
    receiver = null;
    stop.disabled = true;
    lookup("link-box").hidden = true;
    try {
      await call("stop", credentials);
      receiverStatus.textContent = "Receiver stopped.";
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

  send.onclick = async () => {
    send.disabled = true;
    fingerprintOutput.textContent = "";
    copyResult.hidden = true;
    try {
      let id = target.value.trim();
      if (id.includes("://")) id = new URL(id).searchParams.get("worker") || "";
      if (!/^browser-[A-Za-z0-9_-]{24}$/.test(id)) throw new Error("Paste a receiver link or ID.");
      const job = await call("send", { worker_id: id, text: lookup("text").value });
      if (job.status !== "queued") throw new Error("OCP could not queue this job.");
      sendStatus.textContent = "Queued for the selected browser…";
      for (let check = 0; check < 45; check++) {
        await pause();
        const result = await call("status", { job_id: job.job_id });
        if (result.status === "completed") {
          sendStatus.textContent = "Completed on the receiving browser.";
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
      send.disabled = false;
    }
  };

  if (!window.isSecureContext || typeof Worker !== "function" || !window.crypto?.subtle) {
    start.disabled = true;
    receiverStatus.textContent = "Open this page over HTTPS in a current browser to receive jobs.";
  }
</script>
</body>
</html>"""
