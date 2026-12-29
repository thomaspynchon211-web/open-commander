# Open Commander

A small Python worker that lets a local tool hand off a file job and recover its receipt after a restart.

Suppose an assistant saves a draft and loses the reply. Did the write happen? Send the same request bytes again. The worker looks up the original result in SQLite. If the process stopped during the write and the outcome is uncertain, the worker reports that uncertainty and leaves recovery to the operator.

## Try the lost-reply demo

Use Python 3.12 or later. The demo uses the standard library and a temporary workspace.

```sh
python examples/retry.py
```

```text
Created next.txt with 16 bytes
Retry returned the original receipt
Changed request rejected: id_conflict
```

## Run a local queue

Choose two separate, private directories on a local disk. Keep them outside version control. Run the worker as an ordinary user from the repository root.

```sh
python src/bridge.py --project .local/work --transport .local/exchange --once
```

This creates the directories and processes one batch. Omit `--once` for a foreground loop with a half-second polling interval. Stop it with Ctrl+C. To pause between batches, create `PAUSE_WORKER` under the project’s `state` directory. Remove that marker to resume.

With the worker running, use a second terminal in the same repository to queue a health check.

```python
import sys, time, uuid
from pathlib import Path
sys.path.insert(0, "src")
from bridge import atomic_json

job_id = uuid.uuid4().hex
exchange = Path(".local/exchange")
job = {"v": 1, "id": job_id, "op": "health", "args": {},
       "expires_unix": time.time() + 60}
atomic_json(exchange / "inbox" / f"{job_id}.json", job)
print(exchange / "outbox" / f"{job_id}.json")
```

Read the printed path after the next poll. Only one consumer should own each queue. Give each request a unique ID. Use lowercase UUIDs to avoid case collisions across filesystems.

| Operation | Arguments | Successful result |
| --- | --- | --- |
| `health` | Empty object | Version, scope and supported operations |
| `file.write` | `path`, `content` | New UTF-8 file, byte count and SHA-256 |
| `file.read` | `path` | UTF-8 text and SHA-256 |
| `file.list` | Empty object | Up to 200 relative file names and a truncation flag |

## Delivery contract

* Publish a complete UTF-8 JSON file by atomic rename into `inbox/<id>.json`. Use the helper above. Leave committed requests alone until the worker moves them to `processed/`.
* IDs contain 8 to 80 ASCII letters, digits, underscores or hyphens. New jobs expire within one hour. Requests are limited to 65,536 bytes and text content to 16,000 bytes. Each poll processes up to 200 valid envelopes.
* The journal stores the digest of the **exact request bytes**. A repeated ID with changed bytes, including an edited expiry, produces `id_conflict`. A conflict replaces the visible reply, while SQLite retains the original. Resending the original bytes retrieves that receipt even after expiry.
* Malformed envelopes stay in the inbox without a receipt. Inspect them locally. An expired valid request gets a rejection. A job left in the running state requires manual reconciliation before any new request.
* File operations use paths relative to `<project>/sandbox`. Writes create new files only. After an interruption a partial file may remain. The worker makes no promise of exactly-once execution across a filesystem and a database.

## Scope and tests

This release extracts the local file-job core of Open Commander. It has no network listener, shell execution, remote access or automatic model calls. Run it only within one trusted local account. Read [the operating assumptions](SECURITY.md) before integrating it.

```sh
python -m unittest discover -s tests -v
```

Contributions are welcome. For a behavior change, include a small reproducible test using generated data. Keep machine-specific paths, personal files and live receipts out of reports.

[MIT license](LICENSE)
