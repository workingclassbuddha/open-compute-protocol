"""Automatic local checksums for files placed in an opt-in inbox."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import stat


INBOX_HASH = "automation.inbox_sha256"
INBOX_PROGRESS = "mesh.automation.inbox.progress"
MAX_FILE_BYTES = 64 * 1024 * 1024
CHUNK_BYTES = 4 * 1024 * 1024


def _signature(info):
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def _allowed_file(info):
    return stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and 0 <= info.st_size <= MAX_FILE_BYTES


def _allowed_name(name):
    return (
        isinstance(name, str)
        and bool(name)
        and not name.startswith(".")
        and "/" not in name
        and "\0" not in name
    )


class Inbox:
    def __init__(self, root: Path):
        self.root = root.absolute()
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        info = self.root.lstat()
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("The inbox must be a directory.")
        self.identity = (info.st_dev, info.st_ino)
        self.observed = {}
        self.submitted = {}

    def _directory_fd(self):
        fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            info = os.fstat(fd)
            if (info.st_dev, info.st_ino) != self.identity:
                raise ValueError("The inbox directory changed since startup.")
            return fd
        except BaseException:
            os.close(fd)
            raise

    def scan(self, mesh, worker_id):
        directory = self._directory_fd()
        try:
            current = {}
            for name in sorted(os.listdir(directory)):
                if not _allowed_name(name):
                    continue
                try:
                    info = os.stat(name, dir_fd=directory, follow_symlinks=False)
                except FileNotFoundError:
                    continue
                current[name] = _signature(info) if _allowed_file(info) else None
        finally:
            os.close(directory)

        self.submitted = {
            name: value for name, value in self.submitted.items() if name in current and current[name] == value
        }
        # Wait for two matching scans before opening a file that may still be copying.
        for name, signature in current.items():
            if signature is None or self.observed.get(name) != signature or name in self.submitted:
                continue
            identifier = json.dumps([*self.identity, name, signature], ensure_ascii=True).encode("ascii")
            request_id = "inbox:" + hashlib.sha256(identifier).hexdigest()
            result = mesh.submit_local_job({
                "kind": INBOX_HASH,
                "requirements": {"worker_id": worker_id},
                "policy": {"classification": "trusted", "mode": "batch"},
                "queue_policy": {"max_attempts": 2},
                "payload": {"name": name, "signature": signature},
            }, request_id=request_id)
            self.submitted[name] = signature
            if not result["job"].get("deduped"):
                break
        self.observed = current

    def checksum(self, payload, progress):
        name = payload.get("name")
        signature = payload.get("signature")
        if not _allowed_name(name):
            raise ValueError("Invalid inbox filename.")
        directory = self._directory_fd()
        try:
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            with os.fdopen(fd, "rb") as file:
                info = os.fstat(file.fileno())
                if not _allowed_file(info) or _signature(info) != signature:
                    raise ValueError("The file changed before hashing.")
                digest = hashlib.sha256()
                processed = 0
                while chunk := file.read(CHUNK_BYTES):
                    processed += len(chunk)
                    if processed > info.st_size:
                        raise ValueError("The file changed during hashing.")
                    digest.update(chunk)
                    if processed < info.st_size:
                        progress(processed, info.st_size)
                if _signature(os.fstat(file.fileno())) != signature or processed != info.st_size:
                    raise ValueError("The file changed during hashing.")
                return {"name": name, "bytes": processed, "sha256": digest.hexdigest()}
        finally:
            os.close(directory)
