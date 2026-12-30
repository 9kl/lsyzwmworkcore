"""Real WorkCore thread pool, with a manually pumped reactor for deterministic tests."""
import threading
import time
import unittest
from queue import Empty, Queue
from unittest.mock import Mock, patch

from twisted.internet import defer
from twisted.internet.task import Clock

from lsyzwmworkcore import RetryTask, TaskScheduler, WorkerBase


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
        self.load_task = Mock(side_effect=lambda key: Mock(receipt=key))
        self.delete_if_current = Mock(return_value=True)

    def process_task(self, task_id):
        self.calls.append(task_id)


class Scheduling(unittest.TestCase):
    def test_requested_retry_then_ack_failure_only_repeats_delete(self):
        s = scheduler_for(self)
        a = Worker()
        a.process_task = Mock(side_effect=[RetryTask("read failed"), None])
        a.on_task_failed = Mock()
        delete = a.delete_if_current
        delete.side_effect = [OSError("delete failed"), None]
        with self.assertLogs("lsyzwm_work_core", "WARNING"):
            s.notify(a, ["1"])
            s.start()
            s.clock.until(lambda: s.stats()["a-1"]["retrying"] == 1)
            delete.assert_not_called()
            s.clock.advance(1)
            s.clock.until(lambda: delete.called and not s._active)
        s.clock.advance(2)
        s.clock.until(lambda: delete.call_count == 2 and not s._active)
        self.assertEqual(a.process_task.call_count, 2)
        a.on_task_failed.assert_not_called()

    def test_shutdown_leaves_unapplied_command_in_storage(self):
        s = scheduler_for(self)
        a = Worker()
        a.process_task = Mock(side_effect=RetryTask("write failed"))
        with self.assertLogs("lsyzwm_work_core", "WARNING"):
            s.notify(a, ["1"])
            s.start()
            s.clock.until(lambda: s.stats()["a-1"]["retrying"] == 1)
        self.assertTrue(s.stop().called)
        self.assertFalse(s.clock.getDelayedCalls())
        a.delete_if_current.assert_not_called()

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
        self.assertEqual(s.stats()["a-1"], dict(pending=14666, running=1, finishing=0, retrying=0, max_concurrency=1, enabled=True))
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
        a.delete_if_current.assert_not_called()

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
            s.clock.until(lambda: a.delete_if_current.called)
        a.delete_if_current.assert_called_once_with("t1", "t1")

    def test_delete_backoff_releases_capacity_and_never_replays_hooks(self):
        s = scheduler_for(self, max_workers=1)
        a = Worker()
        a.on_task_completed = Mock(wraps=a.on_task_completed)
        delete = a.delete_if_current
        delete.side_effect = [OSError("lost"), None, OSError("lost"), None]
        with self.assertLogs("lsyzwm_work_core", "WARNING"):
            s.notify(a, ["1", "2"])
            s.start()
            s.clock.until(lambda: delete.call_count == 2 and not s._active)
            self.assertEqual(s.stats()["a-1"]["retrying"], 1)
            s.notify(a, ["1"])
            s.clock.pump_messages()
            s.clock.advance(1)
            s.clock.until(lambda: delete.call_count == 3 and not s._active)
            s.clock.advance(1)
            self.assertEqual(s.stats()["a-1"]["retrying"], 1)
            s.clock.advance(1)
            s.clock.until(lambda: delete.call_count == 4 and not s._active)
        self.assertEqual([call.args[-1] for call in delete.call_args_list], ["1", "2", "1", "1"])
        self.assertEqual(s.stats()["a-1"]["retrying"], 0)
        self.assertEqual(a.calls, ["1", "2"])
        self.assertEqual(a.on_task_completed.call_count, 2)

    def test_failed_business_retries_only_delete_on_reconnection(self):
        s = scheduler_for(self)
        a = Worker()
        a.process_task = Mock(side_effect=ValueError("failed"))
        a.on_task_failed = Mock(wraps=a.on_task_failed)
        delete = a.delete_if_current
        delete.side_effect = [OSError(), None]
        with self.assertLogs("lsyzwm_work_core", "ERROR"):
            s.notify(a, ["1"])
            s.start()
            s.clock.until(lambda: s.stats()["a-1"]["retrying"])
        s.pause()
        s.clock.advance(10)
        self.assertEqual(delete.call_count, 1)
        s.resume()
        s.clock.until(lambda: delete.call_count == 2 and not s._active)
        a.process_task.assert_called_once_with("1")
        a.on_task_failed.assert_called_once()

    def test_disappearance_cancels_delete_and_coalesced_replacement_runs_as_new_task(self):
        s = scheduler_for(self)
        a = Worker()
        delete = a.delete_if_current
        delete.side_effect = [OSError(), OSError(), False, True]
        a.load_task.side_effect = [Mock(receipt=n) for n in (10, 20, 30)]
        with self.assertLogs("lsyzwm_work_core", "WARNING"):
            s.notify(a, ["1", "2"])
            s.start()
            s.clock.until(lambda: s.stats()["a-1"]["retrying"] == 2)
        s.notify(a, ["2"])
        s.clock.pump_messages()
        self.assertEqual(s.stats()["a-1"]["retrying"], 1)
        s.clock.advance(1)
        s.clock.until(lambda: delete.call_count == 4 and not s._active)
        self.assertEqual(a.calls, ["1", "2", "2"])
        self.assertEqual([call.args[-1] for call in delete.call_args_list], [10, 20, 20, 30])

    def test_shutdown_flushes_once_without_waiting_for_backoff(self):
        s = scheduler_for(self)
        a = Worker()
        delete = a.delete_if_current
        delete.side_effect = [OSError(), None]
        with self.assertLogs("lsyzwm_work_core", "WARNING"):
            s.notify(a, ["1"])
            s.start()
            s.clock.until(lambda: s.stats()["a-1"]["retrying"])
        self.assertTrue(s.stop().called)
        self.assertFalse(s.clock.getDelayedCalls())
        self.assertEqual(delete.call_count, 2)
        self.assertEqual(a.calls, ["1"])

    def test_disconnected_at_completion_never_blocks_shutdown(self):
        s = scheduler_for(self)
        a = Worker()
        a.delete_if_current.side_effect = ConnectionError("disconnected")
        with self.assertLogs("lsyzwm_work_core", "WARNING"):
            s.notify(a, ["1"])
            s.start()
            s.clock.until(lambda: s.stats()["a-1"]["retrying"] == 1)
            s.pause()
            self.assertTrue(s.stop().called)
        self.assertFalse(s.clock.getDelayedCalls())
        a.delete_if_current.assert_called_once_with("1", "1")
        self.assertEqual(a.calls, ["1"])

    def test_failed_snapshot_read_retries_before_hooks(self):
        s = scheduler_for(self)
        a = Worker()
        a.load_task.side_effect = [ConnectionError(), Mock(receipt=12)]
        a.on_task_started = Mock()
        with self.assertLogs("lsyzwm_work_core", "WARNING"):
            s.notify(a, ["1"])
            s.start()
            s.clock.until(lambda: s.stats()["a-1"]["retrying"] == 1)
        a.on_task_started.assert_not_called()
        a.delete_if_current.assert_not_called()
        s.clock.advance(1)
        s.clock.until(lambda: not s._active)
        a.delete_if_current.assert_called_once_with("1", 12)
        self.assertEqual(a.calls, ["1"])

    def test_missing_node_is_acknowledged_when_delete_response_was_lost(self):
        s = scheduler_for(self)
        a = Worker()
        delete = a.delete_if_current
        delete.side_effect = [OSError("response lost"), True]
        with self.assertLogs("lsyzwm_work_core", "WARNING"):
            s.notify(a, ["1"])
            s.start()
            s.clock.until(lambda: s.stats()["a-1"]["retrying"] == 1)
        s.pause()
        s.resume()
        s.clock.until(lambda: delete.call_count == 2 and not s._active)
        self.assertEqual(s.stats()["a-1"]["retrying"], 0)
        self.assertFalse(s.clock.getDelayedCalls())
        self.assertEqual(delete.call_count, 2)
        self.assertEqual(a.calls, ["1"])
