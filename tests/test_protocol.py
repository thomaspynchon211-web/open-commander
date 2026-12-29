"""Protocol, restart and local scope tests with generated files only."""

import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from bridge import Bridge, MAX_REQUEST, atomic_json, locked_worker


class ProtocolTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.work, self.io = root / "work", root / "io"
        self.b = Bridge(self.work, self.io)
        self.addCleanup(lambda: self.b.close())
        self.req = self.io / "inbox" / "write_0001.json"
        self.out = self.io / "outbox" / self.req.name
        self.job = dict(v=1, id=self.req.stem, op="file.write",
                        args=dict(path="nested/text.txt", content="Hello"),
                        expires_unix=time.time() + 90)

    def deliver(self, job):
        atomic_json(self.req, job)
        self.b.tick()
        return json.loads(self.out.read_text(encoding="utf-8"))

    def test_retry_after_restart_and_conflict(self):
        original = self.deliver(self.job)
        self.assertTrue(original["ok"])
        self.out.unlink()
        self.b.close()
        self.b = Bridge(self.work, self.io)
        self.assertEqual(original, self.deliver(self.job))
        other = self.deliver(dict(self.job, op="health"))
        self.assertEqual("id_conflict", other["error"])
        self.assertEqual(original, self.deliver(self.job))

    def test_bad_envelopes_are_inert(self):
        for raw in [b'[]', b'{}', b'null', b'x' * (MAX_REQUEST + 1),
                    b'{"v":1,"v":1}', b'\xff',
                    json.dumps(dict(self.job, expires_unix=float("nan"))).encode(),
                    json.dumps(dict(self.job, id="wrong_id")).encode(),
                    json.dumps(dict(self.job, v=True)).encode()]:
            self.req.write_bytes(raw)
            self.b.tick()
            self.assertFalse(self.out.exists())
        self.assertFalse((self.work / "sandbox/nested/text.txt").exists())

    def test_no_absolute_paths_in_receipt(self):
        first = self.deliver(self.job)
        self.assertEqual("nested/text.txt", first["result"]["path"])
        self.assertNotIn(str(self.work), str(first))
        self.assertNotIn("project", self.b.execute({"op": "health"}))

    def test_paused(self):
        pause = self.work / "state/PAUSE_WORKER"
        pause.touch()
        atomic_json(self.req, self.job)
        self.b.tick()
        self.assertFalse(self.out.exists())
        pause.unlink()
        self.b.tick()
        self.assertTrue(self.out.exists())

    def test_lifetime_limit(self):
        self.assertFalse(self.deliver(dict(self.job, expires_unix=time.time()+4000))["ok"])

    def test_overlapping_roots(self):
        with self.assertRaises(ValueError):
            Bridge(self.work, self.work / "child")

    def test_reserved_names_and_separators(self):
        for name in ["", "/x", "z.", "a//b", "COM¹.txt", "con .txt", "a/../b",
                     "NUL", "file:ads", "dir\\..\\x", "a\x00b"]:
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.b.path(name)

    def test_symlink_filtered(self):
        link = self.b.sandbox / "pointer"
        target = self.work / "outside"
        target.write_text("fixture")
        try:
            link.symlink_to(target)
        except OSError as exc:
            self.skipTest(str(exc))
        with self.assertRaises(ValueError):
            self.b.path("pointer")
        self.assertEqual([], self.b.list_files()["files"])

    def test_hardlink_filtered(self):
        target = self.work / "outside"
        target.write_text("fixture")
        try:
            os.link(target, self.b.sandbox / "other")
        except OSError as exc:
            self.skipTest(str(exc))
        with self.assertRaises(ValueError):
            self.b.path("other")
        self.assertEqual([], self.b.list_files()["files"])

    def test_listing_reports_truncation(self):
        for i in range(202):
            (self.b.sandbox / str(i)).touch()
        listing = self.b.list_files()
        self.assertEqual(200, len(listing["files"]))
        self.assertTrue(listing["truncated"])

    def test_partial_requests_do_not_block_later_jobs(self):
        for i in range(201):
            (self.req.parent / f"empty_{i:04}.json").touch()
        self.assertTrue(self.deliver(self.job)["ok"])

    def test_lock_released_after_failure(self):
        with self.assertRaises(RuntimeError):
            with locked_worker(self.b.state):
                raise RuntimeError("synthetic stop")
        with locked_worker(self.b.state):
            self.assertTrue((self.b.state / "worker.lock").exists())


if __name__ == "__main__":
    unittest.main()
