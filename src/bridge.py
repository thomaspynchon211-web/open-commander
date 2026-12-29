"""Open Commander: a local, single-owner file-job worker with durable receipts."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import tempfile
import time

VERSION = "0.1.1"
MAX_REQUEST = 65_536
MAX_CONTENT = 16_000
MAX_BATCH = 200
MAX_LIFETIME = 3_600
OPS = ("health", "file.write", "file.read", "file.list")
ID = re.compile(r"[a-zA-Z0-9_-]{8,80}")
RESERVED = re.compile(r"(?i)^(CON|PRN|AUX|NUL|CONIN\$|CONOUT\$|COM[1-9¹²³]|LPT[1-9¹²³])$")


def atomic_json(path, value):
    """Publish a complete JSON document to an owner-controlled directory."""
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent,
                                     delete=False, suffix=".tmp") as stream:
        temp = Path(stream.name)
        try:
            json.dump(value, stream, ensure_ascii=True, indent=2, allow_nan=False)
        except BaseException:
            stream.close()
            temp.unlink(missing_ok=True)
            raise
    try:
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def check_entry(path, *, directory=False):
    """Reject links, reparse points, devices and other special files."""
    info = path.lstat()
    if stat.S_ISLNK(info.st_mode) or getattr(info, "st_file_attributes", 0) & 0x400:
        raise ValueError("links and reparse points denied")
    if directory:
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("expected directory")
    elif not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError("expected a regular file with one link")


def read_bounded(path, limit):
    check_entry(path)
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("file too large")
    return data


def unique_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def parse_job(raw, stem):
    job = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_fields)
    if not isinstance(job, dict):
        raise ValueError("invalid request")
    ident = job.get("id")
    if not isinstance(ident, str) or not ID.fullmatch(ident) or ident != stem:
        raise ValueError("invalid id")
    if type(job.get("v")) is not int or job["v"] != 1:
        raise ValueError("invalid version")
    if not isinstance(job.get("args", {}), dict) or not isinstance(job.get("op"), str):
        raise ValueError("invalid schema")
    expiry = job.get("expires_unix")
    if type(expiry) not in (int, float) or not math.isfinite(expiry):
        raise ValueError("invalid expiry")
    return job


class Bridge:
    """Use one Bridge consumer per private workspace. Do not share its directories."""

    def __init__(self, project, transport):
        self.project = Path(project).resolve()
        self.transport = Path(transport).resolve()
        if (self.project.is_relative_to(self.transport)
                or self.transport.is_relative_to(self.project)):
            raise ValueError("project and transport must be separate directories")
        self.sandbox = self.project / "sandbox"
        self.state = self.project / "state"
        for path in (self.sandbox, self.state, self.transport / "inbox",
                     self.transport / "outbox", self.transport / "processed"):
            path.mkdir(mode=0o700, parents=True, exist_ok=True)
            check_entry(path, directory=True)
        db_path = self.state / "jobs.sqlite3"
        if db_path.is_symlink() or db_path.exists():
            check_entry(db_path)
        self.db = sqlite3.connect(db_path, timeout=5)
        self.db.execute("CREATE TABLE IF NOT EXISTS jobs("
                        "id TEXT PRIMARY KEY, hash TEXT NOT NULL, state TEXT NOT NULL, result TEXT)")
        self.db.commit()

    def close(self):
        self.db.close()

    def path(self, relative):
        if not isinstance(relative, str) or len(relative) > 500:
            raise ValueError("invalid relative path")
        parts = relative.replace("\\", "/").split("/")
        if any(not p or p in (".", "..") or p[-1] in " ."
               or re.search(r'[<>:"|?*\x00-\x1f]', p)
               or RESERVED.fullmatch(p.split(".", 1)[0].rstrip(" ")) for p in parts):
            raise ValueError("unsafe path")
        check_entry(self.sandbox, directory=True)
        candidate = self.sandbox
        for i, part in enumerate(parts):
            candidate = candidate / part
            try:
                check_entry(candidate, directory=i < len(parts) - 1)
            except FileNotFoundError:
                pass
        if not candidate.resolve().is_relative_to(self.sandbox):
            raise ValueError("outside sandbox")
        return candidate

    def list_files(self):
        check_entry(self.sandbox, directory=True)
        files = []
        for root, folders, names in os.walk(self.sandbox, followlinks=False):
            for folder in sorted(folders):
                try:
                    check_entry(Path(root, folder), directory=True)
                except (OSError, ValueError):
                    folders.remove(folder)
            folders.sort()
            for name in sorted(names):
                relative = Path(root, name).relative_to(self.sandbox).as_posix()
                try:
                    check_entry(self.path(relative))
                except (OSError, ValueError):
                    continue
                if len(files) == MAX_BATCH:
                    return {"files": files, "truncated": True}
                files.append(relative)
        return {"files": files, "truncated": False}

    def execute(self, job):
        op = job["op"]
        args = job.get("args", {})
        if op == "health":
            return {"version": VERSION, "ops": list(OPS), "scope": "sandbox only"}
        if op == "file.list":
            return self.list_files()
        if op not in ("file.write", "file.read"):
            raise ValueError("unsupported operation")
        path = self.path(args.get("path"))
        if op == "file.write":
            content = args.get("content")
            if not isinstance(content, str):
                raise ValueError("expected text")
            data = content.encode("utf-8")
            if len(data) > MAX_CONTENT:
                raise ValueError("content too large")
            path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with path.open("xb") as stream:
                stream.write(data)
            result = {"bytes": len(data)}
        else:
            data = read_bounded(path, MAX_CONTENT)
            result = {"content": data.decode("utf-8")}
        result.update(path=path.relative_to(self.sandbox).as_posix(),
                      sha256=hashlib.sha256(data).hexdigest())
        return result

    def process(self, path):
        try:
            raw = read_bounded(path, MAX_REQUEST)
            job = parse_job(raw, path.stem)
        except (ValueError, OverflowError, OSError, RecursionError):
            return None  # No committed request. Leave the file for its owner.
        ident = job["id"]
        digest = hashlib.sha256(raw).hexdigest()
        out = self.transport / "outbox" / path.name
        self.db.execute("BEGIN IMMEDIATE")
        old = self.db.execute("SELECT hash,state,result FROM jobs WHERE id=?", (ident,)).fetchone()
        if old:
            self.db.commit()
            if old[0] != digest:
                reply = {"id": ident, "ok": False, "error": "id_conflict"}
            elif old[2]:
                reply = json.loads(old[2])
            else:
                reply = {"id": ident, "ok": False, "error": "uncertain prior execution"}
        else:
            now = time.time()
            if not now < job["expires_unix"] <= now + MAX_LIFETIME:
                reply = {"id": ident, "ok": False, "error": "expired or excessive lifetime"}
                self.db.execute("INSERT INTO jobs VALUES(?,?,?,?)",
                                (ident, digest, "rejected", json.dumps(reply)))
            else:
                self.db.execute("INSERT INTO jobs VALUES(?,?,?,NULL)", (ident, digest, "running"))
                self.db.commit()
                try:
                    reply = {"id": ident, "ok": True, "result": self.execute(job),
                             "completed_unix": time.time()}
                except (ValueError, OSError, RuntimeError) as exc:
                    # Do not expose host paths in public protocol responses.
                    reply = {"id": ident, "ok": False, "error": type(exc).__name__}
                self.db.execute("UPDATE jobs SET state=?,result=? WHERE id=?",
                                ("done", json.dumps(reply), ident))
            self.db.commit()
        atomic_json(out, reply)
        return digest

    def tick(self):
        if (self.state / "PAUSE_WORKER").exists():
            return
        count = 0
        for path in sorted((self.transport / "inbox").glob("*.json")):
            digest = self.process(path)
            if digest is None:
                continue
            os.replace(path, self.transport / "processed" / f"{path.stem}-{digest}.json")
            count += 1
            if count >= MAX_BATCH:
                break
        atomic_json(self.transport / "worker-status.json",
                    {"updated_unix": time.time(), "scope": "sandbox only", "ready": True})


@contextmanager
def locked_worker(state):
    """The operating system releases the lock if the consumer dies."""
    lock_path = state / "worker.lock"
    if lock_path.exists() or lock_path.is_symlink():
        check_entry(lock_path)
    with lock_path.open("a+b") as lock:
        if not lock.tell():
            lock.write(b"0")
            lock.flush()
        lock.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, type=Path)
    parser.add_argument("--transport", required=True, type=Path)
    parser.add_argument("--once", action="store_true", help="process one batch and exit")
    args = parser.parse_args()
    bridge = Bridge(args.project, args.transport)
    try:
        with locked_worker(bridge.state):
            while True:
                bridge.tick()
                if args.once:
                    return 0
                time.sleep(0.5)
    except KeyboardInterrupt:
        return 0
    finally:
        bridge.close()


if __name__ == "__main__":
    raise SystemExit(main())
