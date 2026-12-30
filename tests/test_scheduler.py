"""Real WorkCore thread pool, with a manually pumped reactor for deterministic tests."""
import threading
import time
import unittest
from queue import Empty, Queue
from unittest.mock import Mock, patch

from twisted.internet import defer
from twisted.internet.task import Clock

from lsyzwmworkcore import TaskScheduler, WorkerBase


class TestClock(Clock):
    def __init__(self):
        super().__init__()
        self.messages = Queue()

    def callFromThread(self, fn, *args, **kwargs):
        self.messages.put((fn, args, kwargs))

    def pump_messages(self):
        while True:
            try:
                fn, args, kwargs = self.messages.get_nowait()
            except Empty:
                break
            fn(*args, **kwargs)
        self.advance(0)

    def until(self, predicate):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            self.pump_messages()
            if predicate():
                return
            time.sleep(0.002)
        raise AssertionError("scheduler timeout")


def scheduler_for(case, **options):
    clock = TestClock()
    scheduler = TaskScheduler(reactor=clock, **options)
    scheduler.clock = clock
    stop_patch = patch("lsyzwmworkcore.task_scheduler.threads.deferToThread", side_effect=defer.maybeDeferred)
    stop_patch.start()
    case.addCleanup(stop_patch.stop)
    case.addCleanup(lambda: clock.until(lambda: scheduler.stop().called))
    return scheduler


class Worker(WorkerBase):
    worker_name = "a"

    def __init__(self, name="a"):
        self.worker_name = name
        super().__init__(1, Mock())
        self.calls = []

    def process_task(self, task_id):
        self.calls.append(task_id)


class Scheduling(unittest.TestCase):
    def test_limits_and_validation(self):
        s = TaskScheduler(default_concurrency=2, workers={"a": {"max_concurrency": 3}})
        a, b = Worker(), Worker("b")
        self.assertEqual(s.limit_for(b), 2)
        a.max_concurrency = b.max_concurrency = 4
        self.assertEqual((s.limit_for(a), s.limit_for(b)), (3, 4))
        for args in (dict(max_workers=False), dict(default_concurrency=0),
                     dict(workers={"a": {"max_concurrency": -1}}), dict(workers={"a": {}})):
            with self.assertRaises(ValueError):
                TaskScheduler(**args)

    def test_backlog_has_one_slot_and_other_worker_is_not_starved(self):
        s = scheduler_for(self, max_workers=3, workers={"b": {"max_concurrency": 2}})
        a, b = Worker(), Worker("b")
        release = threading.Event()
        self.addCleanup(release.set)
        for worker in (a, b):
            worker.on_task_started = lambda key: release.wait(4)
        s.notify(a, [str(n) for n in range(14667)])
        s.notify(b, ["1", "2", "3"])
        s.start()
        s.clock.pump_messages()
        self.assertEqual(s.stats()["a-1"], dict(pending=14666, running=1, finishing=0, max_concurrency=1, enabled=True))
        self.assertEqual(s.stats()["b-1"]["running"], 2)
        done = s.stop()
        self.assertFalse(done.called)
        release.set()
        s.clock.until(lambda: done.called)
        self.assertEqual(len(a.calls), 1)
        self.assertEqual(len(b.calls), 2)
        self.assertIs(done, s.stop())

    def test_round_robin_and_pending_deletion(self):
        s = scheduler_for(self, max_workers=1)
        a, b = Worker(), Worker("b")
        calls = a.calls = b.calls = []
        s.notify(a, ["a2", "a1", "removed"])
        s.notify(b, ["b1", "b2"])
        s.notify(a, ["a1", "a2", "a0"])
        s.pause()
        s.start()
        s.clock.pump_messages()
        self.assertFalse(calls)
        s.resume()
        s.clock.until(lambda: len(calls) == 5)
        self.assertEqual(calls, ["a1", "b1", "a2", "b2", "a0"])

    def test_hook_holds_slot_and_snapshot_is_not_replayed(self):
        s = scheduler_for(self)
        a = Worker()
        release = threading.Event()
        self.addCleanup(release.set)
        threads = []
        a.on_task_started = lambda key: threads.append(threading.get_ident())
        a.on_task_completed = lambda key: (threads.append(threading.get_ident()), release.wait(4))
        s.notify(a, ["t1", "t2"])
        s.start()
        s.clock.until(lambda: s.stats()["a-1"]["finishing"] == 1)
        s.notify(a, ["t1", "t2"])
        s.clock.pump_messages()
        self.assertEqual(a.calls, ["t1"])
        release.set()
        s.clock.until(lambda: len(threads) == 4)
        self.assertNotIn(threading.get_ident(), threads)
        self.assertEqual(a.calls, ["t1", "t2"])

    def test_failure_hook_can_retain_task_and_completion_error_does_not_double_ack(self):
        s = scheduler_for(self)
        a = Worker()
        a.process_task = Mock(side_effect=[ValueError("bad"), None, None])
        a.on_task_failed = Mock()
        a.on_task_completed = Mock(side_effect=[RuntimeError("ack"), None])
        with self.assertLogs("lsyzwm_work_core", "ERROR"):
            s.notify(a, ["1", "2"])
            s.start()
            s.clock.until(lambda: a.on_task_completed.called and not s._active)
            s.notify(a, ["1", "2", "3"])
            s.clock.until(lambda: a.on_task_completed.call_count == 2)
        a.on_task_failed.assert_called_once()
        self.assertIsInstance(a.on_task_failed.call_args.args[1], ValueError)
        self.assertEqual(a.process_task.call_count, 3)
        a.zk_client.remove_worker_instance_task.assert_not_called()

    def test_default_failure_deletes_only_failed_task(self):
        s = scheduler_for(self)
        a = Worker()
        a.process_task = Mock(side_effect=ValueError("fail"))
        s.notify(a, ["t1"])
        s.clock.pump_messages()
        s.set_enabled(a.worker_id, False)
        s.start()
        s.clock.pump_messages()
        self.assertEqual(s.stats()[a.worker_id]["pending"], 1)
        with self.assertLogs("lsyzwm_work_core", "ERROR"):
            s.set_enabled(a.worker_id, True)
            s.clock.until(lambda: a.zk_client.remove_worker_instance_task.called)
        a.zk_client.remove_worker_instance_task.assert_called_once_with("a", 1, "t1")
