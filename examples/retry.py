"""Deliver a write twice, losing the first reply and restarting in between."""

import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from bridge import Bridge, atomic_json


def main():
    with TemporaryDirectory() as folder:
        root = Path(folder)
        project, transport = root / "work", root / "exchange"
        job = {
            "v": 1, "id": "handoff_42", "expires_unix": time.time() + 60,
            "op": "file.write", "args": {"path": "next.txt", "content": "Check the draft."},
        }
        inbox = transport / "inbox" / "handoff_42.json"
        outbox = transport / "outbox" / "handoff_42.json"

        def deliver(request):
            worker = Bridge(project, transport)
            try:
                atomic_json(inbox, request)
                worker.tick()
                return json.loads(outbox.read_text(encoding="utf-8"))
            finally:
                worker.close()

        first = deliver(job)
        if not first["ok"]:
            raise RuntimeError(first["error"])
        print("Created", first["result"]["path"], "with", first["result"]["bytes"], "bytes")
        outbox.unlink()  # Simulated lost reply inside this temporary demo.
        retry = deliver(job)
        if first != retry:
            raise RuntimeError("Receipt changed after restart")
        print("Retry returned the original receipt")
        conflict = deliver({**job, "args": {"path": "next.txt", "content": "Changed"}})
        if conflict.get("error") != "id_conflict":
            raise RuntimeError("Expected a conflict")
        print("Changed request rejected:", conflict["error"])


if __name__ == "__main__":
    main()
