"""Worker lifecycle shared by independent storage adapters."""
from abc import ABC, abstractmethod
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from threading import Lock
from typing import Optional


@dataclass
class _Execution:
    worker: object
    key: str
    snapshot: object
    acknowledged: Optional[bool] = None


_current = ContextVar("workcore_execution", default=None)


class WorkerWatchError(RuntimeError):
    """任务监听未就绪，尚未向 Master 注册。"""


class TaskDeleteError(RuntimeError):
    def __init__(self, receipt, cause):
        super().__init__(str(cause))
        self.receipt = receipt


class RetryTask(RuntimeError):
    """Explicitly retry an idempotent operation after a transient failure."""


def start_watched(worker_id, watch_tasks, register, deliver):
    """Register only after a synchronous initial snapshot, then forward changes."""
    lock = Lock()
    snapshot = None
    ready = aborted = False

    def notify(ids):
        nonlocal snapshot
        with lock:
            if aborted:
                return False  # Kazoo 收到 False 后停止监听
            if ready:
                deliver(ids)
            else:
                snapshot = tuple(ids)

    try:
        try:
            watch = watch_tasks(notify)
            # ChildrenWatch 首次同步回调。目录消失时可能直接返回已停止的监听器。
            if snapshot is None:
                raise RuntimeError("未收到任务目录初始快照")
        except Exception as exc:
            raise WorkerWatchError(f"[{worker_id}] 监听启动失败: {exc}") from exc

        register()
        with lock:
            deliver(snapshot)
            ready = True
        return watch
    finally:
        with lock:
            aborted = not ready
            snapshot = None


class ScheduledWorker(ABC):
    worker_name: str
    worker_id: str
    max_concurrency: Optional[int] = None

    def start(self, scheduler):
        scheduler.limit_for(self)
        return start_watched(self.worker_id, self.watch_tasks, self.register,
                             lambda ids: scheduler.notify(self, ids))

    @abstractmethod
    def watch_tasks(self, callback):
        """Subscribe to a full task list, including a synchronous initial snapshot."""

    @abstractmethod
    def register(self):
        """Publish this worker as online."""

    @abstractmethod
    def load_task(self, task_id: str):
        """Read payload and immutable receipt together, or return None when absent."""

    @abstractmethod
    def delete_if_current(self, task_id: str, receipt) -> bool:
        """Atomically consume this delivery. Return False for a replacement."""

    @contextmanager
    def execution(self, task_id):
        try:
            snapshot = self.load_task(task_id)
        except Exception as exc:
            raise RetryTask(str(exc)) from exc
        attempt = _Execution(self, task_id, snapshot)
        token = _current.set(attempt)
        try:
            yield attempt
        finally:
            _current.reset(token)

    def current_snapshot(self, task_id):
        attempt = _current.get()
        if attempt is not None and attempt.worker is self and attempt.key == task_id:
            return attempt.snapshot
        return None

    def delete_task_node(self, task_id: str):
        """只允许在当前任务的执行上下文内确认删除。"""
        snapshot = self.current_snapshot(task_id)
        if snapshot is None:
            raise RuntimeError("未领取该任务，拒绝按 ID 删除")
        attempt = _current.get()
        if attempt.acknowledged is None:
            attempt.acknowledged = self._acknowledge(task_id, snapshot.receipt)
        return attempt.acknowledged

    def on_task_started(self, task_id: str) -> None:
        """任务开始钩子，在业务线程中执行。"""

    def on_task_completed(self, task_id: str) -> None:
        """默认删除成功任务。"""
        self.delete_task_node(task_id)

    def on_task_failed(self, task_id: str, exception: Exception) -> None:
        """默认删除失败任务。子类可以重写此方法以保留任务。"""
        self.delete_task_node(task_id)

    @abstractmethod
    def process_task(self, task_id: str) -> None:
        """
        处理单个任务（子类必须实现）。

        :param task_id: 任务ID
        """
        pass

    def _acknowledge(self, task_id, receipt):
        try:
            return self.delete_if_current(task_id, receipt)
        except Exception as exc:
            raise TaskDeleteError(receipt, exc) from exc
