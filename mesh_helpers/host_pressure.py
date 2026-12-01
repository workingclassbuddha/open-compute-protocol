"""Host resource pressure for the local OCP node (macOS first, portable fallbacks).

`HostPressureMonitor` turns cheap, unprivileged system signals into an explainable
`nominal` / `pressured` state with hysteresis, so offloading does not flap:

* enter `pressured` only after `enter_after` consecutive pressured samples (sustained load);
* leave only after `exit_after` consecutive calm samples AND `min_hold_seconds` in the state.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import threading
import time
from typing import Callable, Optional

PRESSURE_LEVELS = {1: "normal", 2: "warn", 4: "critical"}


def _run(argv: list[str]) -> str:
    try:
        return subprocess.run(argv, capture_output=True, text=True, timeout=3).stdout
    except (OSError, subprocess.SubprocessError):
        return ""


def _sysctl(name: str) -> str:
    return _run(["sysctl", "-n", name]).strip()


def _mb(token: str) -> float:
    number = float(re.sub(r"[^\d.]", "", token) or 0)
    return number / 1024 if token.endswith("K") else number * 1024 if token.endswith("G") else number


def sample_host() -> dict:
    """Return one snapshot of host signals. Fields are omitted when the platform can't supply them."""
    sample: dict = {"observed_at": time.time()}
    cores = os.cpu_count() or 1
    sample["logical_cpus"] = cores
    try:
        load1, load5, _ = os.getloadavg()
        sample["load_1m"], sample["load_5m"] = round(load1, 2), round(load5, 2)
        sample["load_per_cpu"] = round(load1 / cores, 3)
    except OSError:
        pass
    if sys.platform != "darwin":
        return sample

    memsize = _sysctl("hw.memsize")
    if memsize.isdigit():
        sample["memory_total_mb"] = int(memsize) // 1048576
    level = _sysctl("kern.memorystatus_vm_pressure_level")
    if level.isdigit():
        sample["memory_pressure"] = PRESSURE_LEVELS.get(int(level), "unknown")
    swap = _sysctl("vm.swapusage")  # total = 11264.00M  used = 10610.31M  free = 653.69M
    match = re.search(r"total = (\S+)\s+used = (\S+)", swap)
    if match:
        total, used = _mb(match.group(1)), _mb(match.group(2))
        sample["swap_total_mb"], sample["swap_used_mb"] = round(total), round(used)
        sample["swap_used_ratio"] = round(used / total, 3) if total else 0.0
    free = re.search(r"free percentage: (\d+)%", _run(["memory_pressure", "-Q"]))
    if free:
        sample["memory_free_percent"] = int(free.group(1))
    therm = _run(["pmset", "-g", "therm"])
    speed = re.search(r"CPU_Speed_Limit\s*=\s*(\d+)", therm)
    sample["cpu_speed_limit"] = int(speed.group(1)) if speed else 100
    sample["thermal_warning"] = "No thermal warning level has been recorded" not in therm and bool(therm.strip())
    batt = _run(["pmset", "-g", "batt"])
    if batt:
        sample["on_battery"] = "Battery Power" in batt
        pct = re.search(r"(\d+)%", batt)
        if pct:
            sample["battery_percent"] = int(pct.group(1))
    return sample


def assess(sample: dict) -> list[str]:
    """Reasons this single sample counts as pressured (empty list = calm)."""
    reasons = []
    if sample.get("memory_pressure") in ("warn", "critical"):
        reasons.append(f"memory_pressure_{sample['memory_pressure']}")
    if sample.get("swap_used_ratio", 0) >= 0.8 and sample.get("memory_free_percent", 100) < 25:
        reasons.append("swap_nearly_full")
    if sample.get("memory_free_percent", 100) < 10:
        reasons.append("memory_free_below_10pct")
    if sample.get("load_per_cpu", 0) >= 0.9:
        reasons.append("cpu_saturated")
    if sample.get("cpu_speed_limit", 100) < 100 or sample.get("thermal_warning"):
        reasons.append("thermal_throttling")
    if sample.get("on_battery") and sample.get("battery_percent", 100) < 20:
        reasons.append("battery_low")
    return reasons


class HostPressureMonitor:
    def __init__(
        self,
        *,
        sampler: Callable[[], dict] = sample_host,
        enter_after: int = 3,
        exit_after: int = 4,
        min_hold_seconds: float = 120.0,
        min_interval_seconds: float = 5.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.sampler, self.clock = sampler, clock
        self.enter_after, self.exit_after = enter_after, exit_after
        self.min_hold_seconds, self.min_interval_seconds = min_hold_seconds, min_interval_seconds
        self.state = "nominal"
        self.changed_at = clock()
        self.streak = 0
        self.last_sample: dict = {}
        self.last_reasons: list[str] = []
        self.last_sampled_at: Optional[float] = None
        self.transitions: list[dict] = []
        self._lock = threading.Lock()

    def observe(self, sample: Optional[dict] = None) -> dict:
        with self._lock:
            now = self.clock()
            if sample is None:
                if self.last_sampled_at is not None and now - self.last_sampled_at < self.min_interval_seconds:
                    return self.snapshot()
                sample = self.sampler()
            self.last_sampled_at = now
            self.last_sample, self.last_reasons = sample, assess(sample)
            pressured = bool(self.last_reasons)
            if (self.state == "pressured") != pressured:
                self.streak += 1
            else:
                self.streak = 0
            held = now - self.changed_at
            if self.state == "nominal" and pressured and self.streak >= self.enter_after:
                self._transition("pressured", now)
            elif (
                self.state == "pressured" and not pressured
                and self.streak >= self.exit_after and held >= self.min_hold_seconds
            ):
                self._transition("nominal", now)
            return self.snapshot()

    def _transition(self, state: str, now: float) -> None:
        self.transitions.append({"from": self.state, "to": state, "reasons": list(self.last_reasons), "at": time.time()})
        self.transitions = self.transitions[-20:]
        self.state, self.changed_at, self.streak = state, now, 0

    def snapshot(self) -> dict:
        return {
            "state": self.state,
            "reasons": list(self.last_reasons),
            "streak": self.streak,
            "held_seconds": round(self.clock() - self.changed_at, 1),
            "policy": {
                "enter_after_samples": self.enter_after, "exit_after_samples": self.exit_after,
                "min_hold_seconds": self.min_hold_seconds,
            },
            "sample": dict(self.last_sample),
            "transitions": list(self.transitions[-5:]),
        }
