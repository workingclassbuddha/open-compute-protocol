#!/usr/bin/env python3
"""Prove a foreground browser (e.g. an iPad) executes OCP jobs, and verify the results.

Submits browser.sha256 and ai.vector_rank jobs through the existing /device/dispatch
API, recomputes each answer locally on this Mac, and records timings.

Round-trip time covers submit -> receiver poll -> browser compute -> result -> status poll.
The receiver's internal compute time is not reported by OCP, so the Mac's own local time for
the same job is shown beside it as a baseline, not as a claim about the iPad's speed.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import random
import statistics
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from mesh_execution.vector_rank import rank_vectors  # noqa: E402

DEFAULT_BASE = "http://127.0.0.1:18442"
DEFAULT_TOKEN = Path.home() / "Library/Application Support/OCP/Private Mobile/operator_token"
READY_SECONDS = 20


class Client:
    def __init__(self, base: str, token: str):
        self.base, self.token = base.rstrip("/"), token

    def post(self, body: dict) -> dict:
        request = urllib.request.Request(
            self.base + "/device/dispatch",
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json", "X-OCP-Operator-Token": self.token},
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            raise SystemExit(f"OCP refused {body.get('action')}: {error.read().decode()[:300]}")

    def workers(self) -> list[dict]:
        with urllib.request.urlopen(self.base + "/mesh/workers?limit=100", timeout=15) as response:
            return json.load(response)["workers"]


def receiving(workers: list[dict]) -> list[dict]:
    now = datetime.now(timezone.utc)
    ready = []
    for worker in workers:
        if not worker["id"].startswith("browser-") or worker["status"] != "active":
            continue
        beat = datetime.fromisoformat(worker["last_heartbeat_at"].replace("Z", "+00:00"))
        if (now - beat).total_seconds() <= READY_SECONDS:
            ready.append(worker)
    return ready


def wait_for_receiver(client: Client, wait: int) -> dict:
    deadline = time.monotonic() + wait
    while True:
        ready = receiving(client.workers())
        if ready:
            return ready[0]
        if time.monotonic() > deadline:
            raise SystemExit("No browser receiver is online. Open /device/dispatch on the iPad and start receiving.")
        time.sleep(2)


def run_job(client: Client, submit: dict, timeout: float = 45) -> tuple[dict, float]:
    started = time.perf_counter()
    placed = client.post(submit)
    job_id = placed["job_id"]
    while time.perf_counter() - started < timeout:
        status = client.post({"action": "status", "job_id": job_id})
        if status["status"] == "completed":
            return status, time.perf_counter() - started
        if status["status"] not in ("queued", "claimed", "running", "leased"):
            raise SystemExit(f"Job {job_id} ended as {status['status']}")
        time.sleep(0.25)
    raise SystemExit(f"Job {job_id} timed out after {timeout}s")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--base", default=DEFAULT_BASE)
    parser.add_argument("--token-file", type=Path, default=DEFAULT_TOKEN)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--wait", type=int, default=120, help="seconds to wait for a receiver")
    parser.add_argument("--out", type=Path, help="write JSON results here")
    args = parser.parse_args()

    client = Client(args.base, args.token_file.read_text().strip())
    worker = wait_for_receiver(client, args.wait)
    print(f"Receiver: {worker['id']}  resources={worker['resources']}")

    rng = random.Random(20261201)
    results = {"worker_id": worker["id"], "at": datetime.now(timezone.utc).isoformat(), "checksum": [], "vector_rank": []}
    failures = 0

    for size in [64, 1024, 8192, 16000][: max(1, args.trials)]:
        text = "".join(rng.choice("abcdefghij klmnop\n") for _ in range(size))
        t0 = time.perf_counter()
        expected = hashlib.sha256(text.encode()).hexdigest()
        local = time.perf_counter() - t0
        status, wall = run_job(client, {"action": "send", "worker_id": worker["id"], "text": text})
        ok = status.get("fingerprint") == expected
        failures += not ok
        results["checksum"].append({"bytes": len(text.encode()), "round_trip_s": wall, "mac_local_s": local, "verified": ok})
        print(f"sha256  {size:>6} B  round-trip {wall*1000:7.0f} ms  mac-local {local*1e6:6.0f} us  verified={ok}")

    for dims, count in [(32, 8), (128, 16), (256, 32)]:
        query = [rng.uniform(-1, 1) for _ in range(dims)]
        candidates = [[rng.uniform(-1, 1) for _ in range(dims)] for _ in range(count)]
        t0 = time.perf_counter()
        expected = rank_vectors(query, candidates)
        local = time.perf_counter() - t0
        status, wall = run_job(client, {
            "action": "submit_vector", "worker_id": worker["id"], "prefer": "browser",
            "query": query, "candidates": candidates,
        })
        got = status["ranking"]
        ok = [e["index"] for e in got] == [e["index"] for e in expected] and all(
            abs(a["score"] - b["score"]) < 1e-9 for a, b in zip(got, expected)
        )
        failures += not ok
        results["vector_rank"].append({"dims": dims, "candidates": count, "round_trip_s": wall, "mac_local_s": local, "verified": ok})
        print(f"rank    {dims:>3}d x{count:<2}  round-trip {wall*1000:7.0f} ms  mac-local {local*1e6:6.0f} us  verified={ok}")

    trips = [r["round_trip_s"] for r in results["checksum"] + results["vector_rank"]]
    results["summary"] = {"jobs": len(trips), "failures": failures, "median_round_trip_s": statistics.median(trips)}
    print(f"\n{len(trips)} jobs, {failures} verification failures, median round trip {statistics.median(trips)*1000:.0f} ms")
    if args.out:
        args.out.write_text(json.dumps(results, indent=2))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
