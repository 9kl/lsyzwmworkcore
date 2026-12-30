# lsyzwmworkcore

基于 ZooKeeper 和 Twisted 的 Worker 开发库。应用通过 [Master SDK](https://pypi.org/project/lsyzwm-master-sdk/) 连接 ZooKeeper，使用 `WorkerBase` 注册实例、监听任务和处理业务数据。

## 安装

需要 Python 3.8 或更高版本。安装时自动引入 Master SDK 和 Twisted。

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
    scheduler = TaskScheduler(max_workers=10, default_concurrency=1)
    worker.start(scheduler)
    reactor.callWhenRunning(scheduler.start)
    reactor.addSystemEventTrigger("before", "shutdown", scheduler.stop)
    reactor.run()
```

- **连接路径**　SDK 自动追加 `/lsyzwm`。Master 的 `zoo_conf.root` 为 `/alpha/lsyzwm` 时，连接串以 `/alpha` 结尾。使用默认根路径时，只填写主机和端口。
- **身份认证**　`auth_data` 使用 Worker 的 ZooKeeper 凭据。SDK 在检查 chroot 前发送凭据，重连时自动重新认证。允许匿名访问时可省略该参数。
- **实例与连接**　同一 Worker 的在线实例应使用不同的 `sid`。监听期间需保持连接。应用已运行 Twisted reactor 时，复用现有事件循环并在退出时关闭客户端。
- **启动顺序**　`worker.start(scheduler)` 收到任务目录的首份快照后才注册在线实例，注册成功后提交最新快照。监听未就绪时抛出 `WorkerWatchError`。注册失败时不派发任务。若无法确定注册结果，应关闭当前 ZooKeeper 会话以释放临时节点。

## 任务处理

每个进程创建一个 `TaskScheduler`，交给所有 Worker 共用。每个实例独立维护等待队列，按发现顺序执行，同一次通知中的新增任务按 ID 字典序入队。它不保证跨重启的创建时间顺序。等待队列只保存 ID。调度器开始执行时一次读取任务快照。等待期间被删除的节点会从队列移除。

```python
scheduler = TaskScheduler(
    max_workers=10,
    default_concurrency=1,
    workers={"inventory": {"max_concurrency": 2}},
)
```

- 全局线程数由 `max_workers` 限制。每个 Worker 的并发上限依次取配置中的 `workers`、类属性 `max_concurrency`、全局 `default_concurrency`，均为正整数。默认串行。
- 调度器按轮询分配空闲名额。业务和钩子都在专用线程池同步执行，收尾完成后才归还名额。开启并发的 Worker 应保证实例成员可安全地跨线程使用。
- 在 reactor 线程调用 `pause()`、`resume()` 暂停或恢复派发，调用 `stats()` 查看各实例等待执行（pending）、执行中（running）、收尾中（finishing）和等待重试（retrying）的任务数。应用应在 ZooKeeper 暂时断线时调用 `pause()`，原会话恢复后调用 `resume()`。Kazoo 状态回调可通过 `reactor.callFromThread` 调用这两个方法。会话丢失后需重新建立监听并注册实例。
- 停机时先等待 `stop()` 返回的 Deferred 完成，再关闭 ZooKeeper。未派发任务保留在原目录，不会被删除。

| 方法 | 默认行为 |
| --- | --- |
| `on_task_started(task_id)` | 可选的开始钩子 |
| `process_task(task_id)` | 子类实现的同步业务逻辑 |
| `on_task_completed(task_id)` | 成功后删除任务节点 |
| `on_task_failed(task_id, exception)` | 开始钩子或业务抛出异常后删除任务节点 |

调度器在开始钩子前读取任务数据和节点创建标识。业务方法、开始和收尾钩子通过 `get_task_value(task_id)` 读取同一份快照。默认返回字符串，传入 `as_json=True` 时解析 JSON，并在字典中附加创建时间 `_ctime`（Unix 毫秒）。旧任务执行期间删除并重新投递同一 ID 时，旧任务只确认原来的节点，新任务会单独调度。可重写失败钩子保留节点。保留的任务不会被同一份目录快照重复调度。

确认删除时，Worker 在创建临时标记前后核对任务的创建标识和数据版本，再通过一笔 ZooKeeper 事务删除标记和原任务。如果断线导致旧任务的确认标记残留在同 ID 的新任务下，确认新任务时会一并清理本会话留下的旧标记。其他会话的标记和无关子节点会保留。

Worker 需要在任务节点上读取、创建和删除子节点的权限，并能在实例队列中删除任务。自定义钩子如需确认任务，请在当前执行线程内调用 `self.delete_task_node(task_id)`。不要在钩子中直接按路径删除任务。

默认钩子删除节点失败时，调度器按 1、2、4、8、16、30 秒的间隔重试，之后每 30 秒重试一次。等待期间释放并发名额。重试只执行节点确认与删除，不重复调用业务方法或钩子。节点已消失时停止重试。暂停后调用 `resume()` 会立即安排重试，正常停机时在连接可用的情况下再尝试一次。

重试状态保存在进程内。若进程在删除成功前退出，仍存在的任务可能在重启后重新执行。应为每次投递分配唯一任务 ID，并确保业务操作具备幂等性。

## 自定义调度适配

使用 Master SDK 的业务 Worker 继承 `WorkerBase`。需要接入其他存储客户端时，继承 `ScheduledWorker`，提供实例标识 `worker_id`、名称 `worker_name`，实现以下方法。

| 方法 | 职责 |
| --- | --- |
| `watch_tasks(callback)` | 订阅完整任务 ID 列表，返回前同步交付首份快照，空列表也有效 |
| `register()` | 发布在线状态 |
| `process_task(task_id)` | 同步执行一条任务 |
| `load_task(task_id)` | 一次读取任务快照及其不可变的 `receipt`，不存在时返回 `None`，读取失败时抛出异常 |
| `delete_if_current(task_id, receipt)` | 原子确认领取的任务。删除成功或已不存在时返回 `True`，节点被替换时返回 `False`，确认失败时抛出异常 |

只有可安全重复执行的操作才应在临时故障时抛出 `RetryTask`。调度器会保留任务并在退避后重新执行。普通业务异常仍交给 `on_task_failed` 处理。删除确认失败只重试删除，停机时不会重新执行待重试的业务。

## 任务分发与调度

即时任务默认随机选择一个在线实例。广播按投递时的在线实例列表分发，返回各 SID 的投递结果。没有在线实例时即时任务报错，指定 SID 可直接向离线实例排队。

未指定 SID 的作业支持 `offline_policy`。周期作业默认 `skip`（跳过），延迟作业默认 `queue`（逐条保留），也可使用 `latest` 仅保留同一作业最新的离线触发。

以下示例在 Worker 方法中调用。

```python
payload = {"warehouse": "A01"}
report = self.add_task_node("report", payload, worker_sid=2)
print(report["task_id"], report["success"])
self.add_self_task_node(self.worker_name, payload)
```

指定 `worker_sid` 时，任务写入该实例的队列，即使实例离线也会保留。`add_self_task_node` 使用当前实例的 SID。省略 SID 时默认随机选择一个在线实例，设置 `task_type="broadcast"` 可发送给所有在线实例。

两个方法都返回投递结果字典。未提供 `task_id` 时自动生成。无在线目标或部分投递未确认时，检查 `lsyzwm_master_sdk.LsyzwmZooError.data` 中的 `success`、`failed` 和 `errors`，避免重复投递已成功的副本。

| 调度方式 | 调用示例 |
| --- | --- |
| 60 秒后执行一次 | `self.create_delay_job_node("once", "report", payload, 60, self.worker_id)` |
| 每天 09:00 执行 | `self.create_cron_job_node("daily", "report", payload, "0 9 * * *", self.worker_id)` |
| 每 5 分钟执行 | `self.create_interval_job_node("poll", "report", payload, self.worker_id, minutes=5, offline_policy="latest")` |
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

- `worker_manager.register_worker_class(cls)` 无参实例化 Worker，子类需自行提供 `sid` 和已连接的客户端。通过 `worker_manager.get_worker(name)` 获取实例，再调用 `start(scheduler)`。
- `ListenerBase` 用于独立的常驻监听线程。子类实现 `listener_name`、`_run()` 和 `_cleanup()`。使用 `listener_manager.start_listener(listener)` 启动，应用退出时调用 `listener_manager.stop_all()`。

## License

MIT
