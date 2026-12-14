# job-queue-worker

A background job queue in pure Python (standard library only). Jobs are stored in SQLite, picked up by worker processes, retried with exponential backoff when they fail, and moved to a dead-letter table when they run out of retries.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE) ![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB) ![Stdlib only](https://img.shields.io/badge/deps-stdlib%20only-brightgreen) ![Tests: 5 passing](https://img.shields.io/badge/tests-5%20passing-brightgreen)

```text
$ python3 jobqueue.py worker
job 1 (send-email): done
job 2 (flaky): attempt failed — simulated transient failure (attempt 1 of 3)
job 3 (fail-always): attempt failed — simulated permanent failure
job 2 (flaky): attempt failed — simulated transient failure (attempt 2 of 3)
job 3 (fail-always): attempt failed — simulated permanent failure
job 2 (flaky): done
job 3 (fail-always): attempt failed — simulated permanent failure
worker finished: 2 job(s) completed
```

## What it is

Many backend services need to do work *later* instead of inside the web request: sending a welcome email, generating a report, calling a flaky third-party API. Doing that work inline makes the request slow and loses the work entirely if the process crashes. A queue solves it: the request just enqueues a job and returns, and a worker processes it in the background. If the work fails, the queue retries it; if it keeps failing, the job is parked in a dead-letter queue for a human to inspect instead of being silently lost. This project is that pattern in miniature — the same shape as production queues (Celery/Redis, SQS), with no server to install.

## Quick start

Requires Python 3.10+ (developed and tested on Python 3.12.3). No dependencies to install.

```bash
python3 jobqueue.py enqueue --type send-email \
    --payload '{"to": "recruiter@example.com", "subject": "Application", "body": "Hi"}' \
    --idempotency-key welcome-001
python3 jobqueue.py enqueue --type flaky --payload '{}'
python3 jobqueue.py enqueue --type fail-always --payload '{}'
python3 jobqueue.py list
python3 jobqueue.py worker            # drains the queue, then exits
# ...or keep polling forever:
python3 jobqueue.py worker --watch
python3 jobqueue.py failed            # dead-letter queue
```

Options: `--db <path>` picks a different database file (default `queue.db`); `--dir <path>` picks where `sent_mail.log` and `reports/` go (default: current directory).

## Features

| Feature | What it does |
| ------- | ------------ |
| Storage | One SQLite file (`queue.db`), two tables: `jobs` and `dead_letter` |
| Atomic claiming | A worker claims a job inside a `BEGIN IMMEDIATE` transaction — two workers can never claim the same job |
| Retries | After a failed attempt the job goes back to `pending` with exponential backoff — 1s after attempt 1, 2s after attempt 2 |
| Dead-letter | After the 3rd failed attempt the job moves to `dead_letter` |
| Idempotency | `enqueue --idempotency-key <key>` makes a repeat submission a no-op — enqueueing the same key twice runs the job once |
| Job types | `send-email` (simulated — appends to `sent_mail.log`, never really sends mail), `generate-report` (writes a text file into `reports/`), `flaky` (fails twice, succeeds on attempt 3), `fail-always` (always fails — the dead-letter demo) |

## Example session

Real output from a run on 3 Dec 2026 (Python 3.12.3, temp database and output directory):

```text
$ python3 jobqueue.py enqueue --type send-email --payload '{...}' --idempotency-key welcome-001
enqueued job 1 (send-email)

$ python3 jobqueue.py enqueue --type send-email --payload '{...}' --idempotency-key welcome-001
duplicate idempotency key 'welcome-001': ignored, existing job is 1

$ python3 jobqueue.py list
  id  type             status   att  payload
   1  send-email       done       0  {"to": "recruiter@example.com", ...}
   2  flaky            done       2  {}
   3  fail-always      dead       3  {}

$ python3 jobqueue.py failed
  id   job  type             att  error
   1     3  fail-always        3  simulated permanent failure

$ cat sent_mail.log
[2026-12-03 04:18:37] To: recruiter@example.com | Subject: Application | Body: Hi
```

The worker run took about 3 seconds wall-clock — that is the backoff doing its job (1s + 2s of waiting while the flaky and always-failing jobs retried). The duplicate enqueue was ignored, the email was "sent" exactly once, the flaky job succeeded on its third attempt, and the always-failing job ended in the dead-letter table after 3 attempts.

Concurrency was verified too: 8 jobs enqueued, then two worker processes started at the same time. One worker completed all 8, the other completed 0, `sent_mail.log` had exactly 8 lines with 8 distinct recipients — no job ran twice.

## Tech stack

| Layer | Technology | Why |
| ----- | ---------- | --- |
| Storage | `sqlite3` (stdlib) | Transactions + UNIQUE constraint enforce the guarantees |
| CLI | `argparse` (stdlib) | `enqueue` / `worker` / `list` / `failed` subcommands |
| Tests | `unittest` (stdlib) | Temp database per test, fast backoff |

## Project structure

```text
job-queue-worker/
├── jobqueue.py         # queue, handlers, worker loop, CLI
├── test_jobqueue.py    # 5 tests
├── sent_mail.log       # (generated) demo output: simulated sent mail, created on first run
└── reports/            # (generated) demo output: generated reports, created on first run
```

## Testing

```bash
python3 -m unittest test_jobqueue -v
```

5 tests, all passing (verified 3 Dec 2026, `Ran 5 tests in 0.813s — OK`): enqueue → worker → job completes and the email lands in the log; a report file is written; a flaky job retries twice and then succeeds; an always-failing job lands in the dead-letter table after 3 attempts; a duplicate idempotency key enqueued twice runs exactly once.

## Limits

- `send-email` is simulated — it appends to a log file and never sends a real email.
- SQLite is a single file on one machine; this is a learning project, not a distributed queue.
- The worker sleeps inside its run loop while backing off, so one worker process handles one job at a time.
- Runs locally only — it is not deployed anywhere.

## Contributing

A personal project by Vinod Guruswamy. Issues and suggestions are welcome.

## License

MIT — see [LICENSE](LICENSE).
