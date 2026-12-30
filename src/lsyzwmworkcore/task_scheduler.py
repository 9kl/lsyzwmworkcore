"""Per-process task admission. Only the reactor owns queue and capacity state."""
import logging
from collections import OrderedDict, deque
from dataclasses import dataclass, field
from typing import Dict, Iterable, Optional, Set

from twisted.internet import defer, reactor as default_reactor, threads
from twisted.python.failure import Failure
from twisted.python.threadpool import ThreadPool

from .scheduled_worker import RetryTask, ScheduledWorker, TaskDeleteError

log = logging.getLogger("lsyzwm_work_core")


def _positive(value, name):
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} 必须是正整数")
    return value


@dataclass
class _Retry:
    receipt: object
    delay: int
    execute: bool = False
    timer: object = None

    def cancel(self):
        if self.timer is not None and self.timer.active():
            self.timer.cancel()


@dataclass
class _Queue:
    worker: ScheduledWorker
    limit: int
    known: Set[str] = field(default_factory=set)
    pending: OrderedDict = field(default_factory=OrderedDict)
    running: Set[str] = field(default_factory=set)
    finishing: Set[str] = field(default_factory=set)
    changed: Set[str] = field(default_factory=set)
    retries: Dict[str, _Retry] = field(default_factory=dict)
    ready: OrderedDict = field(default_factory=OrderedDict)
    enabled: bool = True

    def update(self, ids):
        current = set(ids)
        self.changed.update(current.intersection(self.running | self.finishing))
        for key in self.known - current:
            self.pending.pop(key, None)
            self.ready.pop(key, None)
            retry = self.retries.pop(key, None)
            if retry:
                retry.cancel()
        for key in sorted(current - self.known):
            self.pending[key] = None
        self.known = current

    def take(self):
        if len(self.running) + len(self.finishing) >= self.limit:
            return None
        if self.ready and self.enabled:
            key, _ = self.ready.popitem(last=False)
            retry = self.retries.pop(key)
            (self.running if retry.execute else self.finishing).add(key)
            return key, retry
        if not self.enabled or not self.pending:
            return None
        key = next(iter(self.pending))
        if key in self.running or key in self.finishing:
            # A node with the same ID was recreated before its previous hook returned.
            return None
        del self.pending[key]
        self.running.add(key)
        return key, None


class TaskScheduler:
    """One scheduler per application. Only notify() is called from watch threads."""

    def __init__(self, max_workers=10, default_concurrency=1, workers=None, *, reactor=default_reactor):
        self.max_workers = _positive(max_workers, "scheduler.max_workers")
        self.default_concurrency = _positive(default_concurrency, "scheduler.default_concurrency")
        self._limits = {}
        if workers is not None and not isinstance(workers, dict):
            raise ValueError("scheduler.workers 必须是字典")
        for name, options in (workers or {}).items():
            if not isinstance(name, str) or not name.strip() or not isinstance(options, dict) or set(options) != {"max_concurrency"}:
                raise ValueError(f"scheduler.workers.{name} 需要配置 max_concurrency")
            self._limits[name] = _positive(options["max_concurrency"], f"{name}.max_concurrency")
        self._reactor = reactor
        self._pool = ThreadPool(minthreads=0, maxthreads=self.max_workers, name="workcore")
        self._queues: Dict[str, _Queue] = {}
        self._rotation = deque()
        self._active = 0
        self._started = False
        self._paused = False
        self._scheduled = False
        self._stopped: Optional[defer.Deferred] = None

    def limit_for(self, worker: ScheduledWorker) -> int:
        limit = self._limits.get(worker.worker_name, worker.max_concurrency)
        return self.default_concurrency if limit is None else _positive(limit, f"{worker.worker_name}.max_concurrency")

    def start(self):
        if self._stopped is not None:
            raise RuntimeError("调度器已停止")
        if not self._started:
            self._pool.start()
            self._started = True
            self._schedule()

    def notify(self, worker: ScheduledWorker, task_ids: Iterable[str]) -> None:
        """ChildrenWatch delivers complete snapshots, including an initial snapshot."""
        self._reactor.callFromThread(self._update, worker, tuple(task_ids))

    def _update(self, worker, ids):
        if self._stopped is not None:
            return
        name = worker.worker_id
        if name not in self._queues:
            self._queues[name] = _Queue(worker, self.limit_for(worker))
            self._rotation.append(name)
        queue = self._queues[name]
        if queue.worker is not worker:
            raise ValueError(f"重复的 Worker 实例 {name}")
        queue.update(ids)
        self._schedule()

    def stats(self):
        return {
            name: dict(pending=len(q.pending), running=len(q.running), finishing=len(q.finishing),
                       retrying=len(q.retries), max_concurrency=q.limit, enabled=q.enabled)
            for name, q in self._queues.items()
        }

    def set_enabled(self, worker_id: str, enabled: bool):
        self._queues[worker_id].enabled = enabled
        self._schedule()

    def pause(self):
        self._paused = True

    def resume(self):
        if self._paused and self._stopped is None:
            for queue in self._queues.values():
                for key, retry in queue.retries.items():
                    retry.cancel()
                    queue.ready[key] = None
        self._paused = False
        self._schedule()

    def _schedule(self):
        if self._started and not self._paused and self._stopped is None and not self._scheduled:
            self._scheduled = True
            self._reactor.callLater(0, self._dispatch)

    def _dispatch(self):
        self._scheduled = False
        if self._paused or self._stopped is not None:
            return
        # Keep the cursor between dispatches, including when only one slot is free.
        while self._active < self.max_workers:
            for _ in range(len(self._rotation)):
                queue = self._queues[self._rotation[0]]
                self._rotation.rotate(-1)
                item = queue.take()
                if item is not None:
                    break
            else:
                return
            self._active += 1
            key, retry = item
            work = threads.deferToThreadPool(self._reactor, self._pool, self._execute, queue, key, retry)
            work.addBoth(self._done, queue, key, retry)

    def _execute(self, queue, key, retry):
        worker = queue.worker
        if retry and not retry.execute:
            return worker._acknowledge(key, retry.receipt)
        with worker.execution(key) as attempt:
            if attempt.snapshot is None:
                return True
            try:
                worker.on_task_started(key)
                worker.process_task(key)
            except (RetryTask, TaskDeleteError):
                raise
            except Exception as exc:
                log.exception("[%s] 任务执行失败 %s", worker.worker_id, key)
                self._reactor.callFromThread(self._finishing, queue, key)
                worker.on_task_failed(key, exc)
            else:
                self._reactor.callFromThread(self._finishing, queue, key)
                worker.on_task_completed(key)
            return attempt.acknowledged

    def _finishing(self, queue, key):
        queue.running.remove(key)
        queue.finishing.add(key)

    def _retry_ready(self, queue, key):
        queue.ready[key] = None
        self._schedule()

    def _done(self, result, queue, key, retry):
        queue.running.discard(key)
        queue.finishing.discard(key)
        self._active -= 1
        changed = key in queue.changed
        queue.changed.discard(key)
        # A removal followed by a new snapshot already put the replacement in pending.
        current = key in queue.known and key not in queue.pending
        if isinstance(result, Failure) and result.check(TaskDeleteError, RetryTask):
            if current:
                delay = min(30, retry.delay * 2) if retry else 1
                execute = bool(result.check(RetryTask))
                ack = _Retry(None if execute else result.value.receipt, delay, execute)
                queue.retries[key] = ack
                if self._stopped is None:
                    ack.timer = self._reactor.callLater(delay, self._retry_ready, queue, key)
                    log.warning("[%s] %s任务 %s 失败，%s 秒后重试: %s", queue.worker.worker_id,
                                "执行" if execute else "删除", key, delay, result.value)
        elif isinstance(result, Failure):
            log.error("[%s] 任务收尾失败 %s: %s", queue.worker.worker_id, key, result.getTraceback())
        elif result is True and current:
            # 确认与回调之间可能已经收到同名新节点的快照。重读时若节点已消失会直接返回。
            if changed:
                queue.pending[key] = None
            else:
                queue.known.discard(key)
        elif result is False and current:
            # ChildrenWatch may coalesce a delete and a recreate into one snapshot.
            queue.pending[key] = None
        if self._stopped is not None:
            if not self._active:
                self._close_pool()
        else:
            self._schedule()

    def stop(self) -> defer.Deferred:
        """Stop admission, leave pending znodes intact, drain hooks before closing ZooKeeper."""
        if self._stopped is None:
            self._stopped = defer.Deferred()
            if not self._active:
                self._close_pool()
        return self._stopped

    def _close_pool(self):
        remaining = []
        for queue in self._queues.values():
            for key, retry in queue.retries.items():
                retry.cancel()
                if not retry.execute:
                    remaining.append((queue.worker, key, retry.receipt))
        self._queues.clear()
        self._rotation.clear()
        if self._started:
            threads.deferToThread(self._drain_and_stop, remaining, self._paused).chainDeferred(self._stopped)
        else:
            self._stopped.callback(None)

    def _drain_and_stop(self, remaining, paused):
        try:
            if paused and remaining:
                log.warning("ZooKeeper 未连接，停机时仍有 %s 个任务未确认删除", len(remaining))
                return
            for worker, key, receipt in remaining:
                try:
                    worker._acknowledge(key, receipt)
                except TaskDeleteError as exc:
                    log.error("[%s] 停机时删除任务 %s 失败: %s", worker.worker_id, key, exc)
        finally:
            self._pool.stop()
