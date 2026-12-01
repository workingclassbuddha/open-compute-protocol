"""Adaptive offload between this node and foreground browser workers (e.g. an iPad).

Modes (persisted per node):
  independent  never send work to other devices; never accept routed work.
  standby      keep work local; use another device only when this node cannot run the job at all.
  adaptive     offload eligible, worthwhile jobs while the host monitor reports sustained pressure.
  maximum      offload every eligible job whenever a capable device is receiving.

Every decision is explained (`reasons`) and appended to an audit log.
"""

from __future__ import annotations

import json
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Optional

from mesh_execution.text_generate import TEXT_GENERATE, validate_request as validate_generate_request
from mesh_execution.vector_rank import VECTOR_RANK, rank_vectors, validate_vectors

MODES = ("independent", "standby", "adaptive", "maximum")
DEFAULT_MODE = "adaptive"
# Measured on 2026-12-01: a browser round trip costs ~2 s regardless of job size, while vector
# ranking takes microseconds locally. Jobs cheaper than this never benefit from offloading.
OFFLOAD_OVERHEAD_SECONDS = 2.0
# Local runtimes for on-device model families (Ollama tags), used only if installed.
OLLAMA_MODELS = {
    "Qwen3.5-0.8B-q4f16_1-MLC": "qwen3.5:0.8b",
    "Qwen3-0.6B-q4f16_1-MLC": "qwen3:0.6b",
}
OLLAMA_URL = "http://127.0.0.1:11434"


def _now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


class OffloadRouter:
    def __init__(
        self,
        mesh,
        dispatch: Callable[[object, dict], dict],
        monitor,
        state_dir: Path,
        *,
        ollama_url: str = OLLAMA_URL,
    ):
        self.mesh, self.dispatch, self.monitor = mesh, dispatch, monitor
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.mode_path = self.state_dir / "offload_mode.json"
        self.log_path = self.state_dir / "offload_decisions.jsonl"
        self.ollama_url = ollama_url
        self.decisions: list[dict] = []
        self.speeds: dict[str, float] = {}  # "local|<model>" / "remote|<model>" -> recent decode tok/s
        self._lock = threading.Lock()

    # ----- mode -----------------------------------------------------------------
    @property
    def mode(self) -> str:
        try:
            mode = json.loads(self.mode_path.read_text()).get("mode")
        except (OSError, ValueError):
            mode = None
        return mode if mode in MODES else DEFAULT_MODE

    def set_mode(self, mode: str, *, by: str = "operator") -> dict:
        if mode not in MODES:
            raise ValueError("mode must be one of: " + ", ".join(MODES))
        self.mode_path.write_text(json.dumps({"mode": mode, "set_at": _now(), "set_by": by}))
        self._log({"event": "mode", "mode": mode, "by": by})
        return self.status()

    # ----- capability discovery ----------------------------------------------------
    def _remote_workers(self, kind: str, model: str = "") -> list[dict]:
        from server_browser_dispatch import _is_receiving  # local import: avoid cycle at module load

        workers = []
        for worker in self.mesh.list_workers(limit=100)["workers"]:
            if kind not in worker["capabilities"] or "browser.sha256" not in worker["capabilities"]:
                continue
            if not _is_receiving(worker):
                continue
            busy = self.mesh._worker_active_attempts(worker["id"]) >= worker["max_concurrent_jobs"]
            workers.append({
                "worker_id": worker["id"],
                "device_kind": worker["metadata"].get("device_kind", "browser"),
                "busy": busy,
                "warm": bool(model) and worker["metadata"].get("loaded_model") == model,
            })
        return sorted(workers, key=lambda w: (w["busy"], not w["warm"]))

    def _ollama_models(self) -> set[str]:
        try:
            with urllib.request.urlopen(self.ollama_url + "/api/tags", timeout=2) as response:
                return {item["name"] for item in json.load(response).get("models", [])}
        except (OSError, ValueError, urllib.error.URLError):
            return set()

    def local_runtime(self, kind: str, model: str = "") -> Optional[str]:
        if kind == VECTOR_RANK:
            return "python"
        if kind == TEXT_GENERATE:
            tag = OLLAMA_MODELS.get(model)
            if tag and (tag in self._ollama_models() or f"{tag}:latest" in self._ollama_models()):
                return f"ollama:{tag}"
        return None

    # ----- decision ---------------------------------------------------------------
    def decide(self, kind: str, *, model: str = "", estimated_local_seconds: float = 0.0,
               prefer: str = "auto", private: bool = False) -> dict:
        host = self.monitor.observe() if self.monitor else {"state": "nominal", "reasons": []}
        mode = self.mode
        local = self.local_runtime(kind, model)
        remotes = [w for w in self._remote_workers(kind, model) if not w["busy"]]
        reasons: list[str] = [f"mode={mode}", f"host={host['state']}"] + [f"host:{r}" for r in host.get("reasons", [])]
        target = "local"

        def go_remote(reason):
            nonlocal target
            target = "remote"
            reasons.append(reason)

        if private or mode == "independent" or prefer == "local":
            reasons.append("private job" if private else "independent mode" if mode == "independent" else "caller asked for local")
        elif prefer == "remote":
            if remotes:
                go_remote("caller asked for remote")
            else:
                reasons.append("caller asked for remote but no capable device is receiving")
        elif not remotes:
            reasons.append("no capable device is receiving")
        elif local is None:
            go_remote("this node has no local runtime for the job")
        elif mode == "maximum":
            go_remote("maximum compute mode")
        elif mode == "adaptive" and host["state"] == "pressured":
            if estimated_local_seconds and estimated_local_seconds < OFFLOAD_OVERHEAD_SECONDS:
                reasons.append(f"job too small to offload (~{estimated_local_seconds:.3f}s locally vs ~{OFFLOAD_OVERHEAD_SECONDS:.0f}s overhead)")
            else:
                go_remote("sustained host pressure")
        else:
            reasons.append("host is coping; keep local")
        if kind == TEXT_GENERATE and model:
            local_speed, remote_speed = self.speeds.get(f"local|{model}"), self.speeds.get(f"remote|{model}")
            if local_speed and remote_speed:
                reasons.append(f"measured decode: here {local_speed:.1f} tok/s, other device {remote_speed:.1f} tok/s")
                if target == "remote" and remote_speed < local_speed:
                    reasons.append(f"offloading trades ~{local_speed / remote_speed:.1f}x slower generation for relief on this computer")
        if target == "local" and local is None:
            target = "unavailable"
            reasons.append("no local runtime and no permitted remote device")
        decision = {
            "at": _now(), "kind": kind, "model": model, "mode": mode, "target": target,
            "local_runtime": local, "worker": remotes[0] if target == "remote" else None,
            "host_state": host["state"], "reasons": reasons,
        }
        self._remember(decision)
        return decision

    # ----- execution -----------------------------------------------------------------
    def run(self, data: dict) -> dict:
        kind = data.get("kind")
        wait = min(600, max(0, int(data.get("wait_seconds") or 0)))
        prefer = data.get("prefer", "auto")
        if prefer not in ("auto", "local", "remote"):
            raise ValueError("prefer must be auto, local or remote.")
        if kind == VECTOR_RANK:
            vectors = validate_vectors(data.get("query"), data.get("candidates"))
            estimate = 2e-7 * len(vectors["query"]) * len(vectors["candidates"])
            decision = self.decide(kind, estimated_local_seconds=estimate, prefer=prefer, private=bool(data.get("private")))
            if decision["target"] == "local":
                started = time.perf_counter()
                ranking = rank_vectors(**vectors)
                return {"decision": decision, "placement": "local", "status": "completed", "ranking": ranking,
                        "elapsed_s": time.perf_counter() - started}
            submit = {"action": "submit_vector", "prefer": "browser", "worker_id": decision["worker"]["worker_id"], **vectors}
        elif kind == TEXT_GENERATE:
            request = validate_generate_request(data)
            decision = self.decide(kind, model=request["model"], prefer=prefer, private=bool(data.get("private")))
            if decision["target"] == "local":
                result = self._generate_locally(request, decision["local_runtime"])
                self._record_speed("local", request["model"], result.get("timings", {}))
                return {"decision": decision, "placement": "local", **result}
            submit = {"action": "submit_generate", "worker_id": (decision["worker"] or {}).get("worker_id"), **request}
        else:
            raise ValueError("kind must be ai.vector_rank or ai.generate.")
        if decision["target"] == "unavailable":
            return {"decision": decision, "placement": "none", "status": "unavailable"}
        started = time.perf_counter()
        placed = self.dispatch(self.mesh, submit)
        result = {"decision": decision, "placement": "remote", "job_id": placed["job_id"], "status": placed["status"]}
        deadline = time.monotonic() + wait
        while wait and time.monotonic() < deadline:
            status = self.dispatch(self.mesh, {"action": "status", "job_id": placed["job_id"]})
            if status["status"] not in ("queued", "running", "resuming", "retry_wait"):
                result.update(status)
                break
            time.sleep(0.25)
        result["elapsed_s"] = time.perf_counter() - started
        if kind == TEXT_GENERATE and result.get("status") == "completed":
            self._record_speed("remote", request["model"], result.get("timings", {}))
        return result

    def _record_speed(self, where: str, model: str, timings: dict) -> None:
        speed = timings.get("decode_tokens_per_s")
        if speed:
            key = f"{where}|{model}"
            previous = self.speeds.get(key)
            self.speeds[key] = speed if previous is None else 0.7 * previous + 0.3 * speed

    def _generate_locally(self, request: dict, runtime: str) -> dict:
        tag = runtime.split(":", 1)[1]
        body = {"model": tag, "messages": request["messages"], "stream": False,
                "options": {"num_predict": request["max_tokens"], **({"temperature": request["temperature"]} if "temperature" in request else {}),
                            **({"seed": request["seed"]} if "seed" in request else {})}, "think": False}
        started = time.perf_counter()
        req = urllib.request.Request(self.ollama_url + "/api/chat", data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=600) as response:
            reply = json.load(response)
        decode_s = (reply.get("eval_duration") or 0) / 1e9
        prefill_s = (reply.get("prompt_eval_duration") or 0) / 1e9
        return {
            "status": "completed", "model": request["model"], "text": reply.get("message", {}).get("content", ""),
            "usage": {"prompt_tokens": reply.get("prompt_eval_count", 0), "completion_tokens": reply.get("eval_count", 0)},
            "timings": {
                "load_ms": (reply.get("load_duration") or 0) / 1e6,
                "decode_tokens_per_s": (reply.get("eval_count", 0) / decode_s) if decode_s else 0.0,
                "prefill_tokens_per_s": (reply.get("prompt_eval_count", 0) / prefill_s) if prefill_s else 0.0,
                "generate_ms": (time.perf_counter() - started) * 1000,
            },
            "runtime": runtime,
        }

    # ----- control -------------------------------------------------------------------------
    def stop_all(self, *, reason: str = "operator_emergency_stop") -> dict:
        cancelled = []
        with self.mesh._conn() as conn:
            rows = conn.execute(
                "SELECT id FROM mesh_jobs WHERE status IN ('queued', 'retry_wait', 'running', 'resuming') "
                "AND kind IN ('browser.sha256', 'ai.vector_rank', 'ai.generate') LIMIT 500"
            ).fetchall()
        for row in rows:
            try:
                self.mesh.cancel_job(row["id"], reason=reason)
                cancelled.append(row["id"])
            except Exception:  # noqa: BLE001 - keep stopping the rest
                pass
        self._log({"event": "stop_all", "cancelled": cancelled, "reason": reason})
        return {"cancelled": cancelled, "count": len(cancelled)}

    def status(self) -> dict:
        host = self.monitor.snapshot() if self.monitor else {}
        return {
            "mode": self.mode, "modes": list(MODES), "host": host,
            "devices": {kind: self._remote_workers(kind) for kind in (TEXT_GENERATE, VECTOR_RANK)},
            "local_runtimes": {"ai.vector_rank": "python", "ai.generate": sorted(
                f"{model} -> {tag}" for model, tag in OLLAMA_MODELS.items()
                if tag in self._ollama_models() or f"{tag}:latest" in self._ollama_models())},
            "recent_decisions": list(self.decisions[-15:]),
            "overhead_seconds": OFFLOAD_OVERHEAD_SECONDS,
            "measured_decode_tokens_per_s": dict(self.speeds),
        }

    # ----- audit ----------------------------------------------------------------------------------
    def _remember(self, decision: dict) -> None:
        with self._lock:
            self.decisions = (self.decisions + [decision])[-100:]
        self._log({"event": "decision", **decision})

    def _log(self, record: dict) -> None:
        try:
            with self.log_path.open("a") as handle:
                handle.write(json.dumps({"logged_at": _now(), **record}) + "\n")
        except OSError:
            pass
