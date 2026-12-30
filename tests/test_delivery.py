"""Real ZooKeeper, independent publisher and worker sessions, real scheduler threads."""
import os
import secrets
import threading
import unittest
from unittest.mock import patch

from kazoo.exceptions import ConnectionLoss
from lsyzwm_master_sdk import MasterZooClient
from lsyzwmworkcore import WorkerBase
from test_scheduler import scheduler_for


class Demo(WorkerBase):
    worker_name = "demo"

    def process_task(self, task_id):
        self.seen.append(self.get_task_value(task_id, as_json=True)["seq"])


@unittest.skipUnless(os.getenv("ZWM_TEST_ZK_HOSTS"), "Requires disposable ZooKeeper")
class DeliveryTests(unittest.TestCase):
    def setUp(self):
        host = os.environ["ZWM_TEST_ZK_HOSTS"]
        root = "/receipt-" + secrets.token_hex(8)
        admin = MasterZooClient(host)
        admin.start()
        self.addCleanup(admin.stop)
        admin.zk.create(root)
        self.addCleanup(admin.zk.delete, root, recursive=True)
        self.publisher = MasterZooClient(host + root)
        self.publisher.start()
        self.addCleanup(self.publisher.stop)
        self.client = MasterZooClient(host + root)
        self.client.start()
        self.addCleanup(self.client.stop)
        self.worker = Demo(1, self.client)
        self.worker.seen = []
        self.path = self.client.TASKS_PATH + "/demo-1/reused"
        self.scheduler = scheduler_for(self)
        self.publish(1)

    def publish(self, seq):
        self.publisher.add_task_node("demo", "reused", {"seq": seq}, worker_sid=1)

    def replace(self):
        self.publisher.remove_worker_instance_task("demo", 1, "reused")
        self.publish(2)

    def start(self):
        # Deliberately hide the intermediate delete snapshot, as a merged watch can do.
        self.scheduler.notify(self.worker, ["reused"])
        self.scheduler.start()

    def check_replacement(self):
        self.scheduler.clock.until(lambda: len(self.worker.seen) >= 2 and not self.scheduler._active)
        self.assertEqual(self.worker.seen, [1, 2])
        self.assertIsNone(self.publisher.zk.exists(self.path))
        self.assertEqual(self.scheduler.stats()["demo-1"]["retrying"], 0)

    def race(self, fail):
        entered, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        reads = []
        original = self.worker.process_task

        def process(key):
            original(key)
            if self.worker.seen == [1]:
                entered.set()
                release.wait(5)
                reads.append(self.worker.get_task_value(key, as_json=True)["seq"])
                if fail:
                    raise ValueError("expected business failure")

        self.worker.process_task = process
        self.start()
        self.scheduler.clock.until(entered.is_set)
        self.replace()
        self.scheduler.notify(self.worker, ["reused"])
        release.set()
        self.check_replacement()
        self.assertEqual(reads, [1])

    def test_recreated_during_success(self):
        self.race(False)

    def test_recreated_during_failure(self):
        with self.assertLogs("lsyzwm_work_core", "ERROR"):
            self.race(True)

    def intercept_first_commit(self, callback):
        original = self.client.zk.transaction

        def intercept():
            txn = original()
            commit = txn.commit
            txn.commit = lambda: callback(commit)
            return txn

        return patch.object(self.client.zk, "transaction", return_value=intercept())

    def test_recreated_after_validation_before_transaction(self):
        def replace_first(commit):
            self.replace()
            return commit()

        with self.intercept_first_commit(replace_first):
            with self.worker.execution("reused") as attempt:
                self.worker.process_task("reused")
                self.worker.on_task_completed("reused")
                self.assertIs(attempt.acknowledged, False)
        self.assertEqual(self.publisher.zk.get_children(self.path), [])
        self.start()
        self.check_replacement()

    def test_version_changed_after_validation(self):
        def edit_first(commit):
            self.publisher.zk.set(self.path, b'{"seq":2}')
            return commit()

        with self.intercept_first_commit(edit_first):
            with self.worker.execution("reused") as attempt:
                self.worker.process_task("reused")
                self.worker.on_task_completed("reused")
                self.assertIs(attempt.acknowledged, False)
        self.start()
        self.check_replacement()

    def test_marker_created_but_reply_lost_retries_only_ack(self):
        create = self.client.zk.create

        def lost(*args, **kwargs):
            create(*args, **kwargs)
            raise ConnectionLoss()

        with patch.object(self.client.zk, "create", side_effect=lost), self.assertLogs("lsyzwm_work_core", "WARNING"):
            self.start()
            self.scheduler.clock.until(lambda: self.scheduler.stats()["demo-1"]["retrying"] == 1)
        self.assertEqual(len(self.publisher.zk.get_children(self.path)), 1)
        self.scheduler.clock.advance(1)
        self.scheduler.clock.until(lambda: not self.scheduler._active)
        self.assertEqual(self.worker.seen, [1])
        self.assertIsNone(self.publisher.zk.exists(self.path))

    def test_ack_reply_lost_then_recreated_before_retry(self):
        def lost(commit):
            commit()
            raise ConnectionLoss()

        with self.intercept_first_commit(lost), self.assertLogs("lsyzwm_work_core", "WARNING"):
            self.start()
            self.scheduler.clock.until(lambda: self.scheduler.stats()["demo-1"]["retrying"] == 1)
        self.assertIsNone(self.publisher.zk.exists(self.path))
        self.publish(2)
        self.scheduler.clock.advance(1)
        self.check_replacement()

    def test_replacement_survives_shutdown_retry(self):
        with patch.object(self.client.zk, "transaction", side_effect=ConnectionLoss), \
                self.assertLogs("lsyzwm_work_core", "WARNING"):
            self.start()
            self.scheduler.clock.until(lambda: self.scheduler.stats()["demo-1"]["retrying"] == 1)
        self.replace()
        self.scheduler.clock.until(lambda: self.scheduler.stop().called)
        self.assertEqual(self.worker.get_task_value("reused", as_json=True)["seq"], 2)
        self.assertFalse(self.publisher.zk.get_children(self.path))

    def test_receipt_required_for_hook_outside_execution(self):
        with self.assertRaises(RuntimeError):
            self.worker.on_task_completed("reused")
        self.assertIsNotNone(self.publisher.zk.exists(self.path))
