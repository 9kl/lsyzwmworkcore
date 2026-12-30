"""Worker lifecycle shared by independent storage adapters."""
from abc import ABC, abstractmethod
from threading import Lock
from typing import Optional


class WorkerWatchError(RuntimeError):
    """任务监听未就绪，尚未向 Master 注册。"""


class TaskDeleteError(RuntimeError):
    def __init__(self, generation, cause):
        super().__init__(str(cause))
        self.generation = generation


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
    def task_generation(self, task_id: str) -> Optional[int]:
        """Return an immutable creation ID, or None when the task is absent."""

    @abstractmethod
    def delete_task_node(self, task_id: str):
        """Remove a task. An absent task is already acknowledged."""

    def on_task_started(self, task_id: str) -> None:
        """任务开始钩子，在业务线程中执行。"""

    def on_task_completed(self, task_id: str) -> None:
        """默认删除成功任务。"""
        self._acknowledge(task_id)

    def on_task_failed(self, task_id: str, exception: Exception) -> None:
        """默认删除失败任务。子类可以重写此方法以保留任务。"""
        self._acknowledge(task_id)

    @abstractmethod
    def process_task(self, task_id: str) -> None:
        """
        处理单个任务（子类必须实现）。

        :param task_id: 任务ID
        """
        pass

    def _acknowledge(self, task_id: str, generation=None) -> bool:
        """Return False when a new task has replaced the original ID."""
        try:
            current = self.task_generation(task_id)
            if current is None:
                return True
            if generation is not None and current != generation:
                return False
            generation = current
            self.delete_task_node(task_id)
        except Exception as exc:
            raise TaskDeleteError(generation, exc) from exc
        return True
