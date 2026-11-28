"""Read-only live feed for the local automatic inbox."""

from __future__ import annotations

import base64
import json
import time

from mesh_execution.inbox import INBOX_HASH, INBOX_PROGRESS
from server_browser_client import build_browser_client_script


STAGES = {
    "mesh.job.queued": "Queued",
    "mesh.queue.claimed": "Checking",
    INBOX_PROGRESS: "Checking",
    "mesh.job.completed": "Complete",
    "mesh.job.retry_scheduled": "Retrying",
    "mesh.job.failed": "Could not check",
    "mesh.queue.cancelled": "Cancelled",
    "mesh.queue.dead_lettered": "Could not check",
}
PAGE_SIZE = 50


def inbox_updates(mesh, after=None):
    """Read a recent snapshot or the next page after a previously observed sequence."""
    sequence = "AND events.seq > ?" if after is not None else ""
    order = "ASC" if after is not None else "DESC"
    choices = ", ".join("?" for _ in STAGES)
    values = [INBOX_HASH, mesh.node_id, mesh.node_id, *STAGES]
    if after is not None:
        values.append(after)
    values.append(PAGE_SIZE)
    with mesh._conn() as conn:
        rows = conn.execute(
            f"""
            SELECT events.seq, events.event_type, events.payload, events.created_at,
                   jobs.id AS job_id, jobs.payload_inline
            FROM mesh_events AS events
            JOIN mesh_jobs AS jobs ON jobs.request_id = events.request_id
            WHERE jobs.kind = ? AND jobs.origin_peer_id = ? AND events.peer_id = ?
                AND events.event_type IN ({choices}) {sequence}
            ORDER BY events.seq {order} LIMIT ?
            """,
            values,
        ).fetchall()

    updates = []
    for row in rows if after is not None else reversed(rows):
        event_type = row["event_type"]
        details = json.loads(row["payload"])
        update = {
            "seq": row["seq"],
            "job_id": row["job_id"],
            "name": json.loads(row["payload_inline"]).get("name", "Inbox file"),
            "status": STAGES[event_type],
            "time": row["created_at"],
        }
        if event_type == INBOX_PROGRESS:
            update.update(processed=details["processed"], total=details["total"])
        elif event_type == "mesh.job.completed":
            try:
                artifact = mesh.get_artifact(details["result_artifact_id"])
                result = json.loads(base64.b64decode(artifact["content_base64"]))
                update.update(sha256=result["sha256"], total=result["bytes"])
            except (ValueError, KeyError):
                # Old output may have been removed by artifact retention.
                pass
        updates.append(update)
    return updates


def stream_inbox(handler, mesh, params):
    raw_after = params.get("after", [None])[0]
    after = max(0, int(raw_after)) if raw_after is not None else None
    snapshot = params.get("once", ["0"])[0] == "1"
    updates = inbox_updates(mesh, after)
    deadline = time.monotonic() + 20
    handler._begin_sse(close_connection=True)
    try:
        handler._write_sse_event("ready", {
            "enabled": getattr(mesh, "inbox", None) is not None,
            "worker": mesh.display_name,
        })
        while True:
            for update in updates:
                after = update["seq"]
                handler._write_sse_event("inbox", update, event_id=str(after))
            if snapshot or time.monotonic() >= deadline:
                break
            if after is None:
                after = 0
            if len(updates) < PAGE_SIZE:
                time.sleep(1)
            updates = inbox_updates(mesh, after)
    except (BrokenPipeError, ConnectionResetError, TimeoutError):
        pass
    finally:
        handler.close_connection = True


def render_inbox_page():
    return INBOX_PAGE.replace("{{BROWSER_CLIENT}}", build_browser_client_script())


INBOX_PAGE = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="apple-mobile-web-app-capable" content="yes">
  <meta name="theme-color" content="#091618">
  <title>OCP Live</title>
  <style>
    :root { color-scheme: dark; font: 100%/1.5 -apple-system, BlinkMacSystemFont, sans-serif;
            color: #eef8f6; background: #091618; }
    body { margin: 0; min-height: 100vh; background: radial-gradient(ellipse at top, #183830, #091618 44%); }
    main { max-width: 45rem; margin: auto; padding: clamp(1.2rem, 5vw, 3rem); }
    header { display: flex; justify-content: space-between; align-items: center; gap: 1rem; }
    a { color: #a3c5c1; padding-block: .5rem; }
    h1 { font-size: clamp(2.2rem, 8vw, 3.4rem); line-height: 1; margin: 1.3rem 0 .7rem; letter-spacing: -.045em; }
    p { color: #b4cdca; }
    #connection { color: #80e6b0; text-align: end; }
    #connection[data-connected="false"] { color: #f0c989; }
    ul { list-style: none; padding: 0; display: grid; gap: .7rem; }
    li { background: #122522; border: 1px solid #34544d; border-radius: 12px; padding: .9rem 1rem; }
    li strong, code { overflow-wrap: anywhere; }
    li p { margin: .25rem 0 0; }
    code { display: block; color: #b4e7d4; margin-top: .4rem; }
    time { display: block; color: #a0bcb6; font-size: .8rem; margin-top: .4rem; }
  </style>
</head>
<body>
  <main>
    <header><a href="/app">← OCP Jobs</a><span id="connection" role="status" data-connected="false">Connecting…</span></header>
    <h1>Live activity</h1>
    <p id="intro">Checking for automatic jobs…</p>
    <ul id="activity" aria-label="Recent jobs"></ul>
  </main>
  <script>
{{BROWSER_CLIENT}}
    const connection = document.querySelector("#connection");
    const intro = document.querySelector("#intro");
    const activity = document.querySelector("#activity");
    const cards = new Map();
    let lastSequence = null;
    let session = null;

    function showJob(job) {
      if (lastSequence !== null && job.seq <= lastSequence) return;
      let card = cards.get(job.job_id);
      if (!card) {
        card = document.createElement("li");
        cards.set(job.job_id, card);
      }
      const name = document.createElement("strong");
      const status = document.createElement("p");
      const when = document.createElement("time");
      name.textContent = job.name;
      status.textContent = job.total && typeof job.processed === "number"
        ? job.status + " · " + Math.floor(100 * job.processed / job.total) + "%"
        : job.status;
      when.dateTime = job.time;
      when.textContent = new Date(job.time).toLocaleString();
      card.replaceChildren(name, status);
      if (job.sha256) {
        const digest = document.createElement("code");
        digest.textContent = "SHA-256 " + job.sha256;
        card.append(digest);
      }
      card.append(when);
      activity.prepend(card);
      if (cards.size > 40) {
        const oldest = activity.lastElementChild;
        cards.delete(oldest.dataset.jobId);
        oldest.remove();
      }
      card.dataset.jobId = job.job_id;
      lastSequence = job.seq;
    }

    function onEvent(frame) {
      const lines = frame.split("\\n");
      const event = lines.find((line) => line.startsWith("event: "))?.slice(7);
      const body = lines.find((line) => line.startsWith("data: "))?.slice(6);
      if (!body) return;
      const data = JSON.parse(body);
      if (event === "ready") {
        const changedWorker = connection.textContent !== "Live · " + data.worker;
        if (changedWorker) connection.textContent = "Live · " + data.worker;
        connection.dataset.connected = "true";
        intro.textContent = data.enabled
          ? "Files added to the Mac’s OCP Inbox are checked automatically."
          : "Automatic jobs are off on this host.";
      } else if (event === "inbox") {
        showJob(data);
      }
    }

    async function follow(signal) {
      while (!signal.aborted) {
        try {
          const query = lastSequence === null ? "" : "?after=" + lastSequence;
          const response = await fetch("/live/events" + query, withOperatorAuth({
            signal, cache: "no-store", headers: { Accept: "text/event-stream" }
          }));
          if (response.status === 401 || response.status === 403) {
            connection.dataset.connected = "false";
            connection.textContent = "Connection needs sign-in";
            return;
          }
          if (!response.ok || !response.body || !response.headers.get("Content-Type")?.startsWith("text/event-stream")) {
            throw new Error("Host unavailable");
          }
          const reader = response.body.getReader();
          const decoder = new TextDecoder();
          let pending = "";
          try {
            while (!signal.aborted) {
              const part = await reader.read();
              if (part.done) break;
              pending += decoder.decode(part.value, { stream: true });
              let end;
              while ((end = pending.indexOf("\\n\\n")) !== -1) {
                onEvent(pending.slice(0, end));
                pending = pending.slice(end + 2);
              }
            }
          } finally {
            await reader.cancel().catch(() => {});
            reader.releaseLock();
          }
        } catch {
          if (signal.aborted) return;
          connection.dataset.connected = "false";
          connection.textContent = "Reconnecting…";
          await new Promise((resolve) => setTimeout(resolve, 1500));
        }
      }
    }

    function syncVisibility() {
      session?.abort();
      if (document.visibilityState === "visible") {
        session = new AbortController();
        void follow(session.signal);
      }
    }
    document.addEventListener("visibilitychange", syncVisibility);
    window.addEventListener("online", syncVisibility);
    window.addEventListener("offline", () => {
      session?.abort();
      connection.dataset.connected = "false";
      connection.textContent = "Reconnecting…";
    });
    window.addEventListener("pagehide", () => session?.abort());
    window.addEventListener("pageshow", (event) => { if (event.persisted) syncVisibility(); });
    syncVisibility();
  </script>
</body>
</html>
"""
