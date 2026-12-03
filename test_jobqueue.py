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

