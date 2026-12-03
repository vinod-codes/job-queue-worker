"""Tests for jobqueue.py — run with:  python -m unittest test_jobqueue -v"""

import json
import os
import shutil
import tempfile
import unittest

import jobqueue
from jobqueue import JobQueue, run_worker


class JobQueueTestCase(unittest.TestCase):
    def setUp(self):
        # Fresh temp dir per test so the DB and output files never leak
        # between tests. backoff_base=0.01 keeps retry tests fast.
        self.tmp = tempfile.mkdtemp()
        self.db = os.path.join(self.tmp, "queue.db")
        self.queue = JobQueue(self.db, backoff_base=0.01)

    def tearDown(self):
        self.queue.close()
        shutil.rmtree(self.tmp)

    def _run(self):
        return run_worker(self.queue, self.tmp)

    # -- happy path ------------------------------------------------------
    def test_enqueue_then_worker_completes_send_email(self):
        job_id, created = self.queue.enqueue(
            "send-email",
            {"to": "a@example.com", "subject": "Hi", "body": "Hello"},
        )
        self.assertTrue(created)
        self._run()
        jobs = self.queue.list_jobs()
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["status"], "done")
        self.assertEqual(jobs[0]["attempts"], 0)
        log = os.path.join(self.tmp, "sent_mail.log")
        with open(log, encoding="utf-8") as f:
            content = f.read()
        self.assertIn("a@example.com", content)
        self.assertIn("Hi", content)

    def test_generate_report_writes_file(self):
        self.queue.enqueue(
            "generate-report",
            {"title": "Weekly Summary", "lines": ["10 signups", "2 churned"]},
        )
        self._run()
        report = os.path.join(self.tmp, "reports", "weekly-summary.txt")
        with open(report, encoding="utf-8") as f:
            content = f.read()
        self.assertIn("Weekly Summary", content)
        self.assertIn("10 signups", content)

    # -- retries ----------------------------------------------------------
    def test_flaky_job_retries_then_succeeds(self):
        self.queue.enqueue("flaky", {})
        self._run()
        jobs = self.queue.list_jobs()
        self.assertEqual(jobs[0]["status"], "done")
        # Two failed attempts, then success on the third.
        self.assertEqual(jobs[0]["attempts"], 2)
        report = os.path.join(self.tmp, "reports",
                              f"flaky-job-{jobs[0]['id']}.txt")
        self.assertTrue(os.path.exists(report))

