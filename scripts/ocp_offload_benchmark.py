#!/usr/bin/env python3
"""Compare this Mac with offloading disabled (inference local) vs enabled (inference on a receiving device).

Each arm sends the same generation requests through /mesh/offload/run and samples, every 0.5 s:
memory free %, swap used, and the scheduling delay of a 50 ms timer (a responsiveness proxy).
"""
from __future__ import annotations

import argparse
import json
import re
import statistics
import subprocess
import threading
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

BASE = "http://127.0.0.1:18442"
TOKEN = Path.home() / "Library/Application Support/OCP/Private Mobile/operator_token"
PROMPTS = [
    "List three practical uses for a spare tablet next to a laptop.",
    "Explain in two sentences what memory swap is.",
    "Give one tip for keeping a laptop cool under load.",
]


def sh(*argv):
    return subprocess.run(argv, capture_output=True, text=True).stdout


class Sampler(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.rows, self.delays, self.running = [], [], True

    def run(self):
        last = 0.0
        while self.running:
            t0 = time.perf_counter()
            time.sleep(0.05)
            self.delays.append((time.perf_counter() - t0 - 0.05) * 1000)
            if t0 - last >= 0.5:
                last = t0
                free = re.search(r"(\d+)%", sh("memory_pressure", "-Q"))
                swap = re.search(r"used = ([\d.]+)M", sh("sysctl", "-n", "vm.swapusage"))
                self.rows.append({"free_pct": int(free.group(1)) if free else None,
                                  "swap_used_mb": float(swap.group(1)) if swap else None})


def run_arm(token, prefer, model, max_tokens):
    if prefer == "local":
        sh("ollama", "stop", "qwen3:0.6b")
        time.sleep(2)
    sampler = Sampler()
    sampler.start()
    started, results = time.perf_counter(), []
    for prompt in PROMPTS:
        body = {"kind": "ai.generate", "prefer": prefer, "model": model, "max_tokens": max_tokens, "temperature": 0,
                "seed": 7, "wait_seconds": 300, "messages": [{"role": "user", "content": prompt}]}
        req = urllib.request.Request(BASE + "/mesh/offload/run", data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json", "X-OCP-Operator-Token": token})
        with urllib.request.urlopen(req, timeout=400) as response:
            results.append(json.load(response))
    wall = time.perf_counter() - started
    sampler.running = False
    sampler.join()
    frees = [r["free_pct"] for r in sampler.rows if r["free_pct"] is not None]
    swaps = [r["swap_used_mb"] for r in sampler.rows if r["swap_used_mb"] is not None]
    delays = sorted(sampler.delays)
    return {
        "prefer": prefer, "placements": [r["placement"] for r in results], "statuses": [r.get("status") for r in results],
        "wall_s": round(wall, 1),
        "decode_tok_s": [round((r.get("timings") or {}).get("decode_tokens_per_s", 0), 1) for r in results],
        "mac_free_pct_min": min(frees) if frees else None, "mac_free_pct_mean": round(statistics.mean(frees), 1) if frees else None,
        "swap_used_delta_mb": round(max(swaps) - swaps[0], 1) if swaps else None,
        "timer_delay_ms_p50": round(delays[len(delays) // 2], 2), "timer_delay_ms_p95": round(delays[int(len(delays) * 0.95)], 2),
        "reasons": results[-1]["decision"]["reasons"],
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model", default="Qwen3-0.6B-q4f16_1-MLC")
    parser.add_argument("--max-tokens", type=int, default=96)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    token = TOKEN.read_text().strip()
    report = {"at": datetime.now(timezone.utc).isoformat(), "arms": []}
    for prefer in ("local", "remote"):
        arm = run_arm(token, prefer, args.model, args.max_tokens)
        report["arms"].append(arm)
        print(json.dumps(arm, indent=1))
    if args.out:
        args.out.write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
