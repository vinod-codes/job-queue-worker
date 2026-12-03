"""job-queue-worker — a small SQLite-backed background job queue.

What it is
----------
A background job queue you can run from the command line. Jobs are stored
in SQLite, picked up by worker processes, retried with exponential backoff
when they fail, and moved to a dead-letter table when they run out of
retries. Duplicate submissions with the same idempotency key are ignored,
so enqueueing the same job twice only ever runs it once.

Why SQLite + threads instead of Redis/Celery?
---------------------------------------------
For a small service (or a portfolio project) SQLite is enough: it is a
single file, needs no server, and its transactions give us exactly what a
queue needs — a worker can claim a job atomically, so two workers can never
run the same job. The design here (claim inside a transaction, retry with
backoff, dead-letter queue) is the same shape as production queues, just
without the extra infrastructure.

Usage
-----
    python jobqueue.py enqueue --type send-email \
        --payload '{"to": "a@example.com", "subject": "Hi", "body": "Hello"}'
    python jobqueue.py worker            # drains the queue, then exits
    python jobqueue.py worker --watch    # keeps polling forever
    python jobqueue.py list              # all jobs, or: list --status failed
    python jobqueue.py failed            # dead-letter jobs

Only the Python standard library is used (sqlite3, threading-free design:
workers are separate processes; the claim transaction is what makes them
safe to run side by side).
"""

import argparse
import json
import os
import re
import sqlite3
import sys
import time

MAX_ATTEMPTS = 3
# Backoff after a failed attempt: attempt 1 -> 1s, attempt 2 -> 2s.
# After attempt 3 the job is dead-lettered, so there is no 4s wait.
BACKOFF_BASE_SECONDS = 1.0

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    type             TEXT    NOT NULL,
    payload          TEXT    NOT NULL,   -- JSON
    status           TEXT    NOT NULL DEFAULT 'pending',
    attempts         INTEGER NOT NULL DEFAULT 0,
    max_attempts     INTEGER NOT NULL DEFAULT 3,
    idempotency_key  TEXT    UNIQUE,
    next_run_at      REAL    NOT NULL DEFAULT 0,  -- unix time; 0 = ready now
    last_error       TEXT,
    created_at       REAL    NOT NULL,
    updated_at       REAL    NOT NULL
);
CREATE TABLE IF NOT EXISTS dead_letter (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id     INTEGER NOT NULL,
    type       TEXT    NOT NULL,
    payload    TEXT    NOT NULL,   -- JSON
    attempts   INTEGER NOT NULL,
    error      TEXT,
    failed_at  REAL    NOT NULL
);
"""


def _now() -> float:
    return time.time()


class JobQueue:
    """Thin wrapper around the SQLite database holding the jobs."""

    def __init__(self, db_path: str, backoff_base: float = BACKOFF_BASE_SECONDS):
        self.db_path = db_path
        self.backoff_base = backoff_base
        self.conn = sqlite3.connect(db_path)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)
        self.conn.commit()

    def close(self):
        self.conn.close()

    # -- enqueue ---------------------------------------------------------
    def enqueue(self, job_type: str, payload: dict,
                idempotency_key: str | None = None) -> tuple[int, bool]:
        """Insert a job. Returns (job_id, created).

        If ``idempotency_key`` was already used, the existing job id is
        returned and ``created`` is False — the duplicate is ignored.
        """
        now = _now()
        try:
            cur = self.conn.execute(
                "INSERT INTO jobs (type, payload, idempotency_key,"
                " created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                (job_type, json.dumps(payload), idempotency_key, now, now),
            )
            self.conn.commit()
            return cur.lastrowid, True
        except sqlite3.IntegrityError:
            # UNIQUE constraint on idempotency_key fired: duplicate enqueue.
            # The failed INSERT left the connection inside a transaction,
            # so roll back before doing anything else.
            self.conn.rollback()
            row = self.conn.execute(
                "SELECT id FROM jobs WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            return row["id"], False

    # -- claiming (the part that must be race-free) -----------------------
    def claim(self) -> dict | None:
        """Atomically claim one ready job and mark it 'running'.

        BEGIN IMMEDIATE takes a write lock up front, so even if two worker
        processes call claim() at the same instant, only one of them can
        pick a given row. The other blocks until the first commits, then
        sees the job is already 'running' and picks a different one.
        """
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            row = self.conn.execute(
                "SELECT * FROM jobs WHERE status = 'pending'"
                " AND next_run_at <= ? ORDER BY created_at ASC LIMIT 1",
                (_now(),),
            ).fetchone()
            if row is None:
                self.conn.execute("COMMIT")
                return None
            self.conn.execute(
                "UPDATE jobs SET status = 'running', updated_at = ?"
                " WHERE id = ?",
                (_now(), row["id"]),
            )
            self.conn.execute("COMMIT")
            return dict(row)
        except Exception:
            self.conn.execute("ROLLBACK")
            raise

    def complete(self, job_id: int) -> None:
        self.conn.execute(
            "UPDATE jobs SET status = 'done', updated_at = ? WHERE id = ?",
            (_now(), job_id),
        )
        self.conn.commit()

    def fail(self, job_id: int, error: str) -> None:
        """Record a failed attempt. Retries with backoff, or dead-letters."""
        row = self.conn.execute(
            "SELECT * FROM jobs WHERE id = ?", (job_id,)
        ).fetchone()
        attempts = row["attempts"] + 1
        now = _now()
        if attempts >= row["max_attempts"]:
            # Out of retries: move to the dead-letter table.
            self.conn.execute(
                "INSERT INTO dead_letter (job_id, type, payload, attempts,"
                " error, failed_at) VALUES (?, ?, ?, ?, ?, ?)",
                (job_id, row["type"], row["payload"], attempts, error, now),
            )
            self.conn.execute(
                "UPDATE jobs SET status = 'dead', attempts = ?,"
                " last_error = ?, updated_at = ? WHERE id = ?",
                (attempts, error, now, job_id),
            )
        else:
            # Exponential backoff: 1s after attempt 1, 2s after attempt 2.
            delay = self.backoff_base * (2 ** (attempts - 1))
            self.conn.execute(
                "UPDATE jobs SET status = 'pending', attempts = ?,"
                " last_error = ?, next_run_at = ?, updated_at = ?"
                " WHERE id = ?",
                (attempts, error, now + delay, now, job_id),
            )
        self.conn.commit()

    # -- inspection -------------------------------------------------------
    def list_jobs(self, status: str | None = None) -> list[dict]:
        if status:
            rows = self.conn.execute(
                "SELECT * FROM jobs WHERE status = ? ORDER BY id",
                (status,),
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM jobs ORDER BY id"
            ).fetchall()
        return [dict(r) for r in rows]

    def list_dead(self) -> list[dict]:
        rows = self.conn.execute(
            "SELECT * FROM dead_letter ORDER BY id"
        ).fetchall()
        return [dict(r) for r in rows]

    def has_unfinished(self) -> bool:
        """True if any job is still pending (even if it is in backoff)."""
        row = self.conn.execute(
            "SELECT COUNT(*) AS n FROM jobs"
            " WHERE status IN ('pending', 'running')"
        ).fetchone()
        return row["n"] > 0


# ---------------------------------------------------------------------------
# Job handlers. Each takes the claimed job dict (with parsed payload in
# job["payload_dict"]) and the base directory where output files go.
# Raising an exception means "this attempt failed".
# ---------------------------------------------------------------------------

def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-") or "report"


def handle_send_email(job: dict, base_dir: str) -> None:
    """Simulated email: append the message to sent_mail.log.

    No real mail is sent — this is a portfolio demo, and a queue worker
    should never need live credentials to be testable.
    """
    payload = job["payload_dict"]
    for field in ("to", "subject", "body"):
        if field not in payload:
            raise ValueError(f"send-email payload is missing '{field}'")
    log_path = os.path.join(base_dir, "sent_mail.log")
    line = (
        f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] To: {payload['to']} | "
        f"Subject: {payload['subject']} | Body: {payload['body']}\n"
    )
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(line)


def handle_generate_report(job: dict, base_dir: str) -> None:
    """Write a small text report file into reports/."""
    payload = job["payload_dict"]
    if "title" not in payload:
        raise ValueError("generate-report payload is missing 'title'")
    reports_dir = os.path.join(base_dir, "reports")
    os.makedirs(reports_dir, exist_ok=True)
    filename = f"{_slug(payload['title'])}.txt"
    path = os.path.join(reports_dir, filename)
    lines = payload.get("lines", [])
    with open(path, "w", encoding="utf-8") as f:
        f.write(f"{payload['title']}\n{'=' * len(payload['title'])}\n\n")
        for line in lines:
            f.write(f"- {line}\n")


def handle_flaky(job: dict, base_dir: str) -> None:
    """Fails on attempts 1 and 2, succeeds on attempt 3.

    This is the retry demo: the worker's backoff + retry logic is what
    turns this job from 'failing' into 'done'. ``job['attempts']`` is the
    number of attempts already made, so on the third run it is 2.
    """
    if job["attempts"] < 2:
        raise RuntimeError(
            f"simulated transient failure (attempt {job['attempts'] + 1} of 3)"
        )
    reports_dir = os.path.join(base_dir, "reports")
    os.makedirs(reports_dir, exist_ok=True)
    path = os.path.join(reports_dir, f"flaky-job-{job['id']}.txt")
    with open(path, "w", encoding="utf-8") as f:
        f.write(
            f"Flaky job {job['id']} succeeded on attempt"
            f" {job['attempts'] + 1} after 2 simulated failures.\n"
        )


def handle_fail_always(job: dict, base_dir: str) -> None:
    """Always fails — used to prove the dead-letter path works."""
    raise RuntimeError("simulated permanent failure")


HANDLERS = {
    "send-email": handle_send_email,
    "generate-report": handle_generate_report,
    "flaky": handle_flaky,
    "fail-always": handle_fail_always,
}


# ---------------------------------------------------------------------------
# Worker loop
# ---------------------------------------------------------------------------

def run_worker(queue: JobQueue, base_dir: str,
               watch: bool = False, poll_interval: float = 0.2) -> int:
    """Run jobs until the queue is empty (or forever with --watch).

    Returns the number of jobs processed.
    """
    processed = 0
    while True:
        job = queue.claim()
        if job is None:
            if not queue.has_unfinished():
                if not watch:
                    break
                time.sleep(poll_interval)
                continue
            # Jobs exist but are in backoff (not ready yet): wait for them.
            time.sleep(poll_interval)
            continue
        job["payload_dict"] = json.loads(job["payload"])
        handler = HANDLERS.get(job["type"])
        if handler is None:
            queue.fail(job["id"], f"unknown job type: {job['type']}")
            print(f"job {job['id']}: unknown type {job['type']!r} — failed")
            continue
        try:
            handler(job, base_dir)
        except Exception as exc:  # noqa: BLE001 - any handler error = retry
            queue.fail(job["id"], str(exc))
            print(f"job {job['id']} ({job['type']}): attempt failed — {exc}")
        else:
            queue.complete(job["id"])
            print(f"job {job['id']} ({job['type']}): done")
            processed += 1
    return processed


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _fmt_time(ts: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts))


def cmd_enqueue(args) -> int:
    try:
        payload = json.loads(args.payload)
    except json.JSONDecodeError as exc:
        print(f"error: --payload is not valid JSON: {exc}", file=sys.stderr)
        return 2
    if not isinstance(payload, dict):
        print("error: --payload must be a JSON object", file=sys.stderr)
        return 2
    if args.type not in HANDLERS:
        print(f"error: unknown job type {args.type!r} "
              f"(known: {', '.join(sorted(HANDLERS))})", file=sys.stderr)
        return 2
    queue = JobQueue(args.db)
    job_id, created = queue.enqueue(args.type, payload, args.idempotency_key)
    queue.close()
    if created:
        print(f"enqueued job {job_id} ({args.type})")
    else:
        print(f"duplicate idempotency key {args.idempotency_key!r}: "
              f"ignored, existing job is {job_id}")
    return 0


def cmd_worker(args) -> int:
    queue = JobQueue(args.db)
    try:
        processed = run_worker(queue, args.dir, watch=args.watch)
    finally:
        queue.close()
    print(f"worker finished: {processed} job(s) completed")
    return 0


def cmd_list(args) -> int:
    queue = JobQueue(args.db)
    jobs = queue.list_jobs(args.status)
    queue.close()
    if not jobs:
        print("no jobs" + (f" with status {args.status!r}" if args.status else ""))
        return 0
    print(f"{'id':>4}  {'type':<16} {'status':<8} {'att':>3}  payload")
    for job in jobs:
        print(f"{job['id']:>4}  {job['type']:<16} {job['status']:<8} "
              f"{job['attempts']:>3}  {job['payload']}")
    return 0


def cmd_failed(args) -> int:
    queue = JobQueue(args.db)
    dead = queue.list_dead()
    queue.close()
    if not dead:
        print("dead-letter queue is empty")
        return 0
    print(f"{'id':>4}  {'job':>4}  {'type':<16} {'att':>3}  error")
    for row in dead:
        print(f"{row['id']:>4}  {row['job_id']:>4}  {row['type']:<16} "
              f"{row['attempts']:>3}  {row['error']}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="jobqueue",
        description="SQLite-backed background job queue with retries "
                    "and a dead-letter queue.",
    )
    parser.add_argument("--db", default="queue.db",
                        help="path to the SQLite database (default: queue.db)")
    parser.add_argument("--dir", default=".",
                        help="directory for output files such as sent_mail.log"
                             " and reports/ (default: current directory)")
    sub = parser.add_subparsers(dest="command", required=True)

    p_enq = sub.add_parser("enqueue", help="add a job to the queue")
    p_enq.add_argument("--type", required=True, choices=sorted(HANDLERS),
                       help="job type")
    p_enq.add_argument("--payload", required=True,
                       help="job payload as a JSON object string")
    p_enq.add_argument("--idempotency-key", default=None,
                       help="if this key was used before, the job is ignored")
    p_enq.set_defaults(func=cmd_enqueue)

    p_work = sub.add_parser("worker", help="run jobs from the queue")
    p_work.add_argument("--watch", action="store_true",
                        help="keep polling forever instead of exiting "
                             "when the queue drains")
    p_work.set_defaults(func=cmd_worker)

    p_list = sub.add_parser("list", help="show jobs, optionally by status")
    p_list.add_argument("--status", default=None,
                        choices=["pending", "running", "done", "dead"],
                        help="filter by status")
    p_list.set_defaults(func=cmd_list)

    sub.add_parser("failed", help="show dead-letter jobs").set_defaults(
        func=cmd_failed)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
