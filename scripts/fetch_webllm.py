#!/usr/bin/env python3
"""Fetch the pinned WebLLM browser bundle that OCP serves to on-device AI receivers.

The npm tarball is checked against the registry's pinned sha512 integrity before the
single-file ESM bundle is extracted to vendor/web-llm/web-llm.js (git-ignored).
"""
from __future__ import annotations

import base64
import hashlib
import io
import sys
import tarfile
import urllib.request
from pathlib import Path

VERSION = "0.2.89"
TARBALL = f"https://registry.npmjs.org/@mlc-ai/web-llm/-/web-llm-{VERSION}.tgz"
INTEGRITY = "sha512-DfWwDED9Lrdh3IspBvDiJypGqQ4KVrjz1FYNQc9fqNOyetpk8QvWj75mld8aEaGGWfU1/83yNZw5vFI6599Fxg=="
TARGET = Path(__file__).resolve().parents[1] / "vendor" / "web-llm" / "web-llm.js"


def main() -> int:
    with urllib.request.urlopen(TARBALL, timeout=120) as response:
        data = response.read()
    digest = "sha512-" + base64.b64encode(hashlib.sha512(data).digest()).decode()
    if digest != INTEGRITY:
        print(f"Integrity mismatch for {TARBALL}", file=sys.stderr)
        return 1
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        member = archive.getmember("package/lib/index.js")
        bundle = archive.extractfile(member).read()
    TARGET.parent.mkdir(parents=True, exist_ok=True)
    TARGET.write_bytes(bundle)
    (TARGET.parent / "VERSION").write_text(f"{VERSION}\n{INTEGRITY}\n")
    print(f"WebLLM {VERSION} -> {TARGET} ({len(bundle):,} bytes, integrity verified)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
