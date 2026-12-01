"""Bounded on-device text generation for browser workers (WebGPU via WebLLM).

The model runs inside the receiving browser (e.g. Safari on an iPad). OCP only carries the
prompt and the result; weights are fetched once by the browser and cached on that device.
"""

from __future__ import annotations

from math import isfinite

TEXT_GENERATE = "ai.generate"

# WebLLM prebuilt model ids. Only these may be requested, so a job cannot make a receiver
# download arbitrary weights.
MODELS: dict[str, dict] = {
    "Qwen3.5-0.8B-q4f16_1-MLC": {"family": "qwen-3.5", "label": "Qwen 3.5 0.8B (q4f16)", "needs": ["shader-f16"]},
    "Qwen3-0.6B-q4f16_1-MLC": {"family": "qwen-3", "label": "Qwen 3 0.6B (q4f16, fast)", "needs": ["shader-f16"]},
}
DEFAULT_MODEL = "Qwen3-0.6B-q4f16_1-MLC"
# Tested and excluded on 2026-12-01: gemma-4-E2B-it-q4f16_1-MLC (WebLLM 0.2.89) crashed the iPad
# browser's GPU process on engine reuse, after which WebKit refused WebGPU until the tab was reset.
EXCLUDED_MODELS = {"gemma-4-E2B-it-q4f16_1-MLC": "crashes the browser GPU process on iPadOS (WebLLM 0.2.89)"}

MAX_MESSAGES = 16
MAX_PROMPT_BYTES = 16384
MAX_TOKENS = 1024
MAX_RESULT_BYTES = 65536

_DEVICE_STRINGS = ("user_agent", "platform", "gpu_vendor", "gpu_architecture", "gpu_description", "page_version")
_DEVICE_NUMBERS = ("logical_cpus", "screen_width", "screen_height", "max_touch_points", "device_memory_gb",
                   "max_buffer_mb", "battery_level")
_DEVICE_FLAGS = ("webgpu", "shader_f16", "charging", "persistent_storage")


def validate_request(data: dict) -> dict:
    model = data.get("model", DEFAULT_MODEL)
    if model in EXCLUDED_MODELS:
        raise ValueError(f"{model} is disabled for browser workers: {EXCLUDED_MODELS[model]}.")
    if model not in MODELS:
        raise ValueError("model must be one of: " + ", ".join(MODELS))
    messages = data.get("messages")
    if not isinstance(messages, list) or not 1 <= len(messages) <= MAX_MESSAGES:
        raise ValueError(f"Provide 1–{MAX_MESSAGES} messages.")
    clean = []
    for message in messages:
        if (
            not isinstance(message, dict)
            or message.get("role") not in ("system", "user", "assistant")
            or not isinstance(message.get("content"), str)
            or not message["content"]
        ):
            raise ValueError("Each message needs a role (system, user or assistant) and text content.")
        clean.append({"role": message["role"], "content": message["content"]})
    if clean[-1]["role"] != "user":
        raise ValueError("The last message must come from the user.")
    if sum(len(m["content"].encode()) for m in clean) > MAX_PROMPT_BYTES:
        raise ValueError(f"Messages may total at most {MAX_PROMPT_BYTES} bytes.")
    max_tokens = data.get("max_tokens", 256)
    if type(max_tokens) is not int or not 1 <= max_tokens <= MAX_TOKENS:
        raise ValueError(f"max_tokens must be an integer from 1 to {MAX_TOKENS}.")
    request = {"model": model, "messages": clean, "max_tokens": max_tokens}
    temperature = data.get("temperature")
    if temperature is not None:
        if type(temperature) not in (int, float) or not 0 <= temperature <= 2:
            raise ValueError("temperature must be between 0 and 2.")
        request["temperature"] = float(temperature)
    seed = data.get("seed")
    if seed is not None:
        if type(seed) is not int or not 0 <= seed < 2**31:
            raise ValueError("seed must be a non-negative 31-bit integer.")
        request["seed"] = seed
    return request


def _number(value, low=0.0, high=1e9):
    return type(value) in (int, float) and isfinite(value) and low <= value <= high


def validate_result(data: dict, model: str) -> dict:
    text = data.get("text")
    if not isinstance(text, str) or len(text.encode()) > MAX_RESULT_BYTES:
        raise ValueError("The receiver returned invalid text.")
    if data.get("model") != model:
        raise ValueError("The receiver ran a different model than requested.")
    usage = data.get("usage") or {}
    timings = data.get("timings") or {}
    clean_usage = {k: int(usage[k]) for k in ("prompt_tokens", "completion_tokens") if _number(usage.get(k), 0, 1e7)}
    clean_timings = {
        k: float(timings[k])
        for k in ("load_ms", "prefill_tokens_per_s", "decode_tokens_per_s", "generate_ms")
        if _number(timings.get(k))
    }
    for flag in ("cached", "retried"):
        if isinstance(timings.get(flag), bool):
            clean_timings[flag] = timings[flag]
    return {"text": text, "model": model, "usage": clean_usage, "timings": clean_timings}


def sanitize_device(value) -> dict:
    """Keep only short, typed fields from a browser's self-description."""
    if not isinstance(value, dict):
        return {}
    device = {}
    for key in _DEVICE_STRINGS:
        if isinstance(value.get(key), str):
            device[key] = value[key][:240]
    for key in _DEVICE_NUMBERS:
        if _number(value.get(key), 0, 1e7):
            device[key] = value[key]
    for key in _DEVICE_FLAGS:
        if isinstance(value.get(key), bool):
            device[key] = value[key]
    return device


def device_can_generate(device: dict) -> bool:
    return bool(device.get("webgpu") and device.get("shader_f16"))


def describe_device_kind(device: dict) -> str:
    agent = device.get("user_agent", "")
    touch = device.get("max_touch_points", 0) or 0
    if "iPad" in agent or ("Macintosh" in agent and touch > 1):
        return "ipad"
    if "iPhone" in agent:
        return "iphone"
    if "Android" in agent:
        return "android"
    if "Macintosh" in agent:
        return "mac"
    return "browser"
