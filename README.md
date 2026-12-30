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
from lsyzwmworkcore import TaskScheduler, WorkerBase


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
    scheduler = TaskScheduler(max_workers=10, default_concurrency=1)
    worker.watch_tasks(scheduler)
    reactor.callWhenRunning(scheduler.start)
    reactor.addSystemEventTrigger("before", "shutdown", scheduler.stop)
    reactor.run()
```

- **连接路径**　SDK 自动追加 `/lsyzwm`。Master 的 `zoo_conf.root` 为 `/alpha/lsyzwm` 时，连接串以 `/alpha` 结尾。使用默认根路径时，只填写主机和端口。
- **身份认证**　`auth_data` 使用 Worker 的 ZooKeeper 凭据。SDK 在检查 chroot 前发送凭据，重连时自动重新认证。允许匿名访问时可省略该参数。
- **实例与连接**　同一 Worker 的在线实例应使用不同的 `sid`。监听期间需保持连接。应用已运行 Twisted reactor 时，复用现有事件循环并在退出时关闭客户端。

## 任务处理

每个进程创建一个 `TaskScheduler`，交给所有 Worker 共用。每个实例独立维护等待队列，按发现顺序执行，同一次通知中的新增任务按 ID 字典序入队。它不保证跨重启的创建时间顺序。队列只保存 ID，任务正文由业务方法按需读取。等待期间被删除的节点会从队列移除。

```python
scheduler = TaskScheduler(
    max_workers=10,
    default_concurrency=1,
    workers={"inventory": {"max_concurrency": 2}},
)
```

- 全局线程数由 `max_workers` 限制。每个 Worker 的并发上限依次取配置中的 `workers`、类属性 `max_concurrency`、全局 `default_concurrency`，均为正整数。默认串行。
- 调度器按轮询分配空闲名额。业务和钩子都在专用线程池同步执行，收尾完成后才归还名额。开启并发的 Worker 应保证实例成员可安全地跨线程使用。
- 在 reactor 线程调用 `pause()`、`resume()` 暂停或恢复派发，调用 `stats()` 查看各实例的 pending、running 和 finishing 数量。ZooKeeper 连接暂时挂起时应暂停派发，恢复后继续。
- 停机时先等待 `stop()` 返回的 Deferred 完成，再关闭 ZooKeeper。未派发任务保留在原目录，不会被删除。

| 方法 | 默认行为 |
| --- | --- |
| `on_task_started(task_id)` | 可选的开始钩子 |
| `process_task(task_id)` | 子类实现的同步业务逻辑 |
| `on_task_completed(task_id)` | 成功后删除任务节点 |
| `on_task_failed(task_id, exception)` | 开始钩子或业务抛出异常后删除任务节点 |

可重写失败钩子保留节点。保留的任务不会被同一份目录快照重复调度。收尾异常会记录日志，不会再次调用失败钩子。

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

- `worker_manager.register_worker_class(cls)` 无参实例化 Worker，子类需自行提供 `sid` 和已连接的客户端。通过 `worker_manager.get_worker(name)` 获取实例，再调用 `register()` 和 `watch_tasks(scheduler)`。
- `ListenerBase` 用于独立的常驻监听线程。子类实现 `listener_name`、`_run()` 和 `_cleanup()`。使用 `listener_manager.start_listener(listener)` 启动，应用退出时调用 `listener_manager.stop_all()`。

## License

MIT
