#!/usr/bin/env python3
"""Run on-device LLM inference on a WebGPU browser worker (e.g. Safari on an iPad) through OCP.

For each model it submits an ai.generate job, follows load/generation progress, and records
throughput. While the job runs it samples this Mac's CPU so the report can show the work was
not happening locally. Evidence of where the job ran comes from the worker's self-description
(user agent, WebGPU adapter) recorded by OCP when the receiver registered.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_BASE = "http://127.0.0.1:18442"
DEFAULT_TOKEN = Path.home() / "Library/Application Support/OCP/Private Mobile/operator_token"
MODELS = ["Qwen3-0.6B-q4f16_1-MLC", "Qwen3.5-0.8B-q4f16_1-MLC"]
PROMPT = "In two sentences, explain why a tablet can help a laptop with computation."


def post(base, token, body, timeout=30):
    request = urllib.request.Request(
        base + "/device/dispatch", data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", "X-OCP-Operator-Token": token},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        raise SystemExit(f"OCP refused {body.get('action')}: {error.read().decode()[:300]}")


def worker_record(base, worker_id):
    with urllib.request.urlopen(base + "/mesh/workers?limit=100", timeout=15) as response:
        return next((w for w in json.load(response)["workers"] if w["id"] == worker_id), {})


class CpuSampler(threading.Thread):
    """Samples total user+sys CPU of this Mac once a second via `top`."""

    def __init__(self):
        super().__init__(daemon=True)
        self.samples, self.running = [], True

    def run(self):
        while self.running:
            out = subprocess.run(["top", "-l", "2", "-n", "0", "-s", "1"], capture_output=True, text=True).stdout
            lines = [line for line in out.splitlines() if line.startswith("CPU usage")]
            if lines:
                parts = lines[-1].replace("%", "").split()
                self.samples.append(float(parts[2]) + float(parts[4]))


def run_model(base, token, model, max_tokens, timeout):
    placed = post(base, token, {
        "action": "submit_generate", "model": model, "max_tokens": max_tokens, "temperature": 0, "seed": 7,
        "messages": [{"role": "user", "content": PROMPT}],
    })
    print(f"\n[{model}] -> {placed['device_kind']} worker {placed['worker_id'][:20]} warm={placed['warm']}")
    sampler = CpuSampler()
    sampler.start()
    started, last = time.monotonic(), ""
    try:
        while time.monotonic() - started < timeout:
            status = post(base, token, {"action": "status", "job_id": placed["job_id"]})
            if status["status"] == "completed":
                break
            if status["status"] not in ("queued", "running", "resuming", "retry_wait"):
                raise SystemExit(f"job ended as {status['status']}")
            progress = status.get("progress") or {}
            line = f"  {progress.get('stage', status['status'])}: {progress.get('text', '')}"[:150]
            if line != last:
                print(line)
                last = line
            time.sleep(1)
        else:
            raise SystemExit(f"timed out after {timeout}s")
    finally:
        sampler.running = False
    wall = time.monotonic() - started
    timings, usage = status.get("timings", {}), status.get("usage", {})
    cpu = sampler.samples
    result = {
        "model": model, "worker_id": placed["worker_id"], "device_kind": placed["device_kind"],
        "round_trip_s": wall, "text": status["text"], "usage": usage, "timings": timings,
        "mac_cpu_percent_mean": sum(cpu) / len(cpu) if cpu else None, "mac_cpu_samples": len(cpu),
    }
    print(f"  text: {status['text'].strip()[:300]}")
    print(f"  tokens: prompt {usage.get('prompt_tokens')} completion {usage.get('completion_tokens')}  "
          f"decode {timings.get('decode_tokens_per_s', 0):.1f} tok/s  prefill {timings.get('prefill_tokens_per_s', 0):.1f} tok/s")
    print(f"  load {timings.get('load_ms', 0)/1000:.1f}s (cached={timings.get('cached')})  generate "
          f"{timings.get('generate_ms', 0)/1000:.1f}s  round trip {wall:.1f}s  "
          f"Mac CPU during job: {result['mac_cpu_percent_mean'] if cpu else 'n/a'}")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--base", default=DEFAULT_BASE)
    parser.add_argument("--token-file", type=Path, default=DEFAULT_TOKEN)
    parser.add_argument("--models", nargs="+", default=MODELS)
    parser.add_argument("--max-tokens", type=int, default=96)
    parser.add_argument("--timeout", type=int, default=900, help="seconds per model (first load downloads weights)")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    token = args.token_file.read_text().strip()
    report = {"at": datetime.now(timezone.utc).isoformat(), "runs": []}
    for model in args.models:
        report["runs"].append(run_model(args.base, token, model, args.max_tokens, args.timeout))
    worker = worker_record(args.base, report["runs"][0]["worker_id"])
    report["worker_device"] = worker.get("metadata", {}).get("device", {})
    print("\nExecuting device (self-reported to OCP):", json.dumps(report["worker_device"], indent=1))
    if args.out:
        args.out.write_text(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
