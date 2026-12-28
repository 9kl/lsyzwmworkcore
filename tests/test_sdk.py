"""WorkCore tests. Set ZWM_TEST_ZK_HOSTS to include the live chroot test."""
import json
import os
import secrets
import threading
import unittest
from queue import Queue
from unittest.mock import Mock, patch

from kazoo.client import KazooClient
from kazoo.exceptions import NoAuthError
from kazoo.security import make_digest_acl
from lsyzwm_master_sdk import LsyzwmZooError, MasterZooClient
from lsyzwmworkcore import ListenerBase, WorkerBase, listener_manager


class SampleWorker(WorkerBase):
    worker_name = "inventory"

    def process_task(self, task_id):
        self.last_task = self.get_task_value(task_id, as_json=True)


class WorkerIntegration(unittest.TestCase):
    def setUp(self):
        self.client = MasterZooClient(zk_hosts="127.0.0.1:2181")
        self.client.zk = Mock(connected=True)
        self.worker = SampleWorker(sid=2, zk_client=self.client)

    def test_registration_and_watch(self):
        self.worker.register()
        args, kwargs = self.client.zk.create.call_args
        self.assertEqual(args[0], "/lsyzwm/workers/inventory-2")
        self.assertTrue(kwargs["ephemeral"])
        with patch("lsyzwm_master_sdk.zoo_client.ChildrenWatch") as watch:
            self.worker.watch_tasks()
            watch.assert_called_once_with(self.client.zk, "/lsyzwm/tasks/inventory-2", self.worker.tasks_change)

    def test_dispatch_reads_and_acknowledges_each_new_task(self):
        self.client.zk.get.return_value = b'{"count":5}', Mock(ctime=123)
        with patch("lsyzwmworkcore.worker_base.reactor.callFromThread", side_effect=lambda fn, ids: fn(ids)) as schedule:
            self.worker.tasks_change(["task-1"])
            self.worker.tasks_change(["task-1"])
            self.assertEqual(schedule.call_count, 1)
        self.assertEqual(self.worker.last_task, {"count": 5, "_ctime": 123})
        self.assertEqual(self.client.zk.delete.call_args.args[0], "/lsyzwm/tasks/inventory-2/task-1")
        self.assertFalse(self.worker.task_tracker.is_processing("task-1"))

    def test_instance_task_and_cache_scope(self):
        self.worker.add_self_task_node("inventory", {"id": 5}, task_id="t1")
        self.assertEqual(self.client.zk.create.call_args.args[0], "/lsyzwm/tasks/inventory-2/t1")
        self.client.zk.get.return_value = b"ready", Mock(ctime=123)
        self.assertEqual(self.worker.get_worker_cache_value("state"), "ready")
        self.assertEqual(self.client.zk.get.call_args.args[0], "/lsyzwm/caches/inventory/state")
        self.assertEqual(self.worker.get_worker_instance_cache_value("state"), "ready")
        self.assertEqual(self.client.zk.get.call_args.args[0], "/lsyzwm/caches/inventory-2/state")

    def test_scheduler_requests(self):
        args = dict(job_id="j1", worker_name="inventory", payload={}, who=self.worker.worker_id, worker_sid=2)
        for kind, options in (("delay", {"delay_ts": 60}), ("interval", {"minutes": 5}), ("cron", {"cron": "0 2 * * *"})):
            with self.subTest(kind=kind):
                request_id = getattr(self.worker, f"create_{kind}_job_node")(**args, **options)
                call = self.client.zk.create.call_args
                self.assertEqual(call.args[0], f"/lsyzwm/master_tasks/master_job_{kind}/{request_id}")
                body = json.loads(call.kwargs["value"])
                for key, value in {**args, **options}.items():
                    self.assertEqual(body[key], value)
        request_id = self.worker.create_remove_job_node("j1", self.worker.worker_id)
        self.assertEqual(self.client.zk.create.call_args.args[0], f"/lsyzwm/master_tasks/master_job_remove/{request_id}")


class ListenerIntegration(unittest.TestCase):
    def test_start_and_stop(self):
        started, done = threading.Event(), threading.Event()

        class SampleListener(ListenerBase):
            listener_name = "sample"

            def _run(self):
                started.set()
                done.wait(5)

            def _cleanup(self):
                done.set()

        listener = SampleListener("workcore-test")
        self.assertTrue(listener_manager.start_listener(listener))
        self.addCleanup(done.set)
        self.assertTrue(started.wait(2))
        self.assertIs(listener_manager.get_listener(listener.listener_id), listener)
        self.assertTrue(listener_manager.stop_listener(listener.listener_id))
        self.assertTrue(done.is_set())
        self.assertFalse(listener.is_running)


@unittest.skipUnless(os.getenv("ZWM_TEST_ZK_HOSTS"), "Set ZWM_TEST_ZK_HOSTS to a disposable ZooKeeper server")
class RestrictedChrootIntegration(unittest.TestCase):
    def test_worker_lifecycle(self):
        hosts = os.environ["ZWM_TEST_ZK_HOSTS"]
        root = "/workcore-" + secrets.token_hex(12)
        password = secrets.token_urlsafe(24)
        auth = ("digest", "worker:" + password)
        acl = [make_digest_acl("worker", password, all=True)]
        admin = KazooClient(hosts=hosts, auth_data={auth})
        self.addCleanup(admin.close)
        self.addCleanup(admin.stop)
        admin.start(timeout=5)
        admin.create(root, acl=acl)
        self.addCleanup(admin.delete, root, recursive=True)
        admin.ensure_path(root + "/lsyzwm/workers", acl=acl)
        admin.ensure_path(root + "/lsyzwm/tasks/inventory-2", acl=acl)

        for invalid in (None, ("digest", "worker:wrong")):
            with self.subTest(anonymous=invalid is None):
                with self.assertRaises(LsyzwmZooError) as error:
                    with MasterZooClient(hosts + root, auth_data=invalid):
                        self.fail("Restricted chroot accepted invalid credentials")
                self.assertEqual(error.exception.code, -2001)
                self.assertIsInstance(error.exception.__cause__, NoAuthError)

        registration = root + "/lsyzwm/workers/inventory-2"
        task = root + "/lsyzwm/tasks/inventory-2/t1"
        with MasterZooClient(hosts + root, auth_data=auth) as client:
            worker = SampleWorker(sid=2, zk_client=client)
            worker.register()
            self.assertTrue(admin.exists(registration).ephemeralOwner)

            # Drain the callback on the test thread without starting the global reactor.
            pending = Queue()
            with patch("lsyzwmworkcore.worker_base.reactor.callFromThread", side_effect=lambda fn, ids: pending.put((fn, ids))):
                worker.watch_tasks()
                admin.create(task, b'{"count":5}', acl=acl)
                process, ids = pending.get(timeout=5)
                self.assertEqual(set(ids), {"t1"})
                process(ids)
                self.assertEqual(worker.last_task["count"], 5)
                self.assertIsNone(admin.exists(task))

        self.assertIsNone(admin.exists(registration))
        self.assertEqual(admin.get_acls(root)[0], acl)
