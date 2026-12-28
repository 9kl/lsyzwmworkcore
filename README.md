# lsyzwmworkcore

基于 ZooKeeper 和 Twisted 的 Worker 开发库。应用通过 [Master SDK](https://pypi.org/project/lsyzwm-master-sdk/) 连接 ZooKeeper，使用 `WorkerBase` 注册实例、监听任务和处理业务数据。

## 安装

需要 Python 3.8 或更高版本。安装时会自动引入 `lsyzwm-master-sdk>=0.0.12,<0.1` 和 `Twisted==24.11.0`。

```bash
python -m pip install -U lsyzwmworkcore
```

## 快速开始

以下示例注册 `inventory-1`，监听该实例的任务并读取 JSON 数据。

```python
from twisted.internet import reactor
from lsyzwm_master_sdk import MasterZooClient
from lsyzwmworkcore import WorkerBase


class InventoryWorker(WorkerBase):
    worker_name = "inventory"

    def process_task(self, task_id: str) -> None:
        data = self.get_task_value(task_id, as_json=True)
        print(task_id, data)


with MasterZooClient(
    "zk.example.com:2181/alpha",
    auth_data=("digest", "username:password"),
) as zk:
    worker = InventoryWorker(sid=1, zk_client=zk)
    worker.register()
    worker.watch_tasks()
    reactor.run()
```

- **连接路径**　SDK 自动追加 `/lsyzwm`。Master 的 `zoo_conf.root` 为 `/alpha/lsyzwm` 时，连接串以 `/alpha` 结尾。使用默认根路径时，只填写主机和端口。
- **身份认证**　`auth_data` 使用 Worker 的 ZooKeeper 凭据。SDK 在检查 chroot 前发送凭据，重连时自动重新认证。允许匿名访问时可省略该参数。
- **实例与连接**　同一 Worker 的在线实例应使用不同的 `sid`。监听期间需保持连接。应用已运行 Twisted reactor 时，复用现有事件循环并在退出时关闭客户端。

## 任务处理

`NodeChangeTracker` 筛选新增任务 ID，`WorkerBase` 在 reactor 线程中依次调用以下方法。请避免在该线程中执行耗时的阻塞操作。

| 方法 | 默认行为 |
| --- | --- |
| `on_task_started(task_id)` | 标记任务为处理中 |
| `process_task(task_id)` | 由子类实现业务逻辑 |
| `on_task_completed(task_id)` | 处理成功后标记完成并删除任务节点 |
| `on_task_failed(task_id, exception)` | 处理异常时标记失败并删除任务节点 |

如需保留失败任务，可重写 `on_task_failed` 并自行管理任务状态和节点。

## 任务分发与调度

以下示例在 Worker 方法中调用。

```python
payload = {"warehouse": "A01"}
self.add_task_node("report", payload, worker_sid=2)
self.add_self_task_node(self.worker_name, payload)
```

指定 `worker_sid` 时，任务发送至对应实例。省略时默认随机选择一个在线实例，设置 `task_type="broadcast"` 可发送给所有在线实例。

| 调度方式 | 调用示例 |
| --- | --- |
| 60 秒后执行一次 | `self.create_delay_job_node("once", "report", payload, 60, self.worker_id)` |
| 每天 09:00 执行 | `self.create_cron_job_node("daily", "report", payload, "0 9 * * *", self.worker_id)` |
| 每 5 分钟执行 | `self.create_interval_job_node("poll", "report", payload, self.worker_id, minutes=5)` |
| 移除作业 | `self.create_remove_job_node("poll", self.worker_id)` |

调度方法将请求写入 ZooKeeper，返回请求 ID。Master 异步处理请求，作业执行结果需另行确认。

## 缓存

```python
# 同名 Worker 的所有实例共享
self.set_worker_cache_value("config", {"enabled": True})
config = self.get_worker_cache_value("config", as_json=True)

# 仅当前实例使用
self.set_worker_instance_cache_value("state", {"status": "running"})
state = self.get_worker_instance_cache_value("state", as_json=True)
```

## 管理器与监听器

- `worker_manager.register_worker_class(cls)` 无参实例化 Worker，子类需自行提供 `sid` 和已连接的客户端。通过 `worker_manager.get_worker(name)` 获取实例，再调用 `register()` 和 `watch_tasks()`。
- `ListenerBase` 用于独立的常驻监听线程。子类实现 `listener_name`、`_run()` 和 `_cleanup()`。使用 `listener_manager.start_listener(listener)` 启动，应用退出时调用 `listener_manager.stop_all()`。

## License

MIT
