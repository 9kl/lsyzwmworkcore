# lsyzwmworkcore

简化 Worker 任务分发与执行的核心库，基于 ZooKeeper 实现分布式任务调度。

## 特性

- 🚀 **简单易用** - 继承 `WorkerBase`，实现 `process_task` 方法即可
- 🔄 **生命周期钩子** - 提供 `on_task_started`、`on_task_completed`、`on_task_failed` 钩子方法
- 📡 **自动监听** - 基于 ZooKeeper Watch 机制自动监听任务变化
- 🔧 **增量处理** - 内置 `NodeChangeTracker` 避免重复处理
- ⏰ **定时任务** - 支持延时任务、Cron 任务、间隔任务
- 💾 **缓存支持** - Worker 级别和实例级别的缓存节点管理

## 安装

```bash
pip install lsyzwmworkcore
```

## 数据流和身份认证

Worker 通过 `MasterZooClient` 注册临时节点并监听任务。任务节点变化时，`NodeChangeTracker` 筛选新增 ID，`WorkerBase` 将处理工作交给 Twisted reactor。创建或移除调度作业时，WorkCore 向 ZooKeeper 写入请求，Master 异步执行。返回的 ID 用于标识这次请求，不能据此判断作业是否执行成功。

需要 digest 认证时，可在下面的客户端构造函数中传入 `auth_data=("digest", os.environ["ZWM_ZK_CREDENTIAL"])`，并先导入 `os`。该环境变量由调用方提供，内容为 Worker 专用的 `用户名:密码`。RPC 的 `X-API-Key` 不用于 ZooKeeper。

SDK 0.0.11 在连接成功后提交 digest 凭据。若连接串包含 chroot（例如 `zk.example.com:2181/alpha`），Kazoo 在提交凭据前会检查该路径。若该检查需要认证，连接可能失败。部署前请验证站点的路径与 ACL 配置，保持业务节点的权限限制。

## 快速开始

### 1. 定义 Worker

```python
from lsyzwmworkcore import WorkerBase
from lsyzwm_master_sdk import MasterZooClient


class MyWorker(WorkerBase):
    @property
    def worker_name(self) -> str:
        return "my_worker"

    def process_task(self, task_id: str) -> None:
        """处理单个任务（必须实现）"""
        # 获取任务数据
        data = self.get_task_value(task_id, as_json=True)
        
        # 处理业务逻辑
        print(f"处理任务: {task_id}, 数据: {data}")

    # 可选：重载钩子方法
    def on_task_started(self, task_id: str) -> None:
        super().on_task_started(task_id)
        print(f"任务开始: {task_id}")

    def on_task_completed(self, task_id: str) -> None:
        super().on_task_completed(task_id)
        print(f"任务完成: {task_id}")

    def on_task_failed(self, task_id: str, exception: Exception = None) -> None:
        super().on_task_failed(task_id, exception)
        print(f"任务失败: {task_id}, 错误: {exception}")
```

### 2. 启动 Worker

```python
from lsyzwm_master_sdk import MasterZooClient

# 初始化 ZooKeeper 客户端
zk_client = MasterZooClient(zk_hosts="localhost:2181")
zk_client.start()

# 创建并启动 Worker
worker = MyWorker(sid=1, zk_client=zk_client)
worker.register()      # 注册 Worker 实例
worker.watch_tasks()   # 开始监听任务

# 独立脚本需要启动 Twisted 事件循环。应用已有 reactor 时复用它。
from twisted.internet import reactor
reactor.addSystemEventTrigger("before", "shutdown", zk_client.stop)
reactor.run()
```

### 3. 使用 WorkerManager（可选）

```python
from lsyzwmworkcore.worker_manager import worker_manager

# 以下代码可替代上例中直接创建 Worker 的步骤，放在 zk_client.start() 后。
# 管理器会无参实例化 Worker，因此在子类中传入已连接的客户端。
class ManagedWorker(MyWorker):
    def __init__(self):
        super().__init__(sid=1, zk_client=zk_client)


worker_manager.register_worker_class(ManagedWorker)

# 获取 Worker 实例
worker = worker_manager.get_worker("my_worker")
worker.register()
worker.watch_tasks()

# 获取所有 Worker
all_workers = worker_manager.get_all_workers()
```

## 任务生命周期

```
on_task_started(task_id)      # 钩子：任务开始，默认标记为处理中
        ↓
process_task(task_id)         # 核心：子类实现业务逻辑
        ↓
on_task_completed(task_id)    # 钩子：任务成功，默认标记完成并删除节点
        或
on_task_failed(task_id, ex)   # 钩子：任务失败，默认标记失败并删除节点
```

## 核心组件

### WorkerBase

Worker 抽象基类，提供：

| 方法 | 说明 |
|------|------|
| `process_task(task_id)` | **抽象方法**，子类必须实现 |
| `on_task_started(task_id)` | 钩子：任务开始 |
| `on_task_completed(task_id)` | 钩子：任务完成 |
| `on_task_failed(task_id, exception)` | 钩子：任务失败 |
| `register()` | 注册 Worker 实例 |
| `watch_tasks()` | 监听任务节点变化 |
| `get_task_value(task_id, as_json)` | 获取任务数据 |
| `add_task_node(worker_name, payload, ...)` | 添加任务到其他 Worker |
| `add_self_task_node(worker_name, payload, ...)` | 添加任务到当前实例 |

### NodeChangeTracker

节点变更跟踪器，用于增量检测：

```python
from lsyzwmworkcore import NodeChangeTracker

tracker = NodeChangeTracker(worker_name="my_worker")
current_node_ids = ["task-001", "task-002"]

# 获取新增节点
new_nodes = tracker.get_new_nodes(current_node_ids)

# 标记状态
for node_id in new_nodes:
    tracker.mark_processing(node_id)
    tracker.mark_completed(node_id)
```

### WorkerManager

Worker 管理器（单例模式）：

```python
from lsyzwmworkcore.worker_manager import worker_manager

worker_manager.register_worker_class(ManagedWorker)
worker = worker_manager.get_worker("my_worker")
names = worker_manager.get_worker_names()
```

## 定时任务

```python
# 延时任务
worker.create_delay_job_node(
    job_id="job_001",
    worker_name="target_worker",
    payload={"action": "process"},
    delay_ts=3600,  # 1小时后执行
    who=worker.worker_id
)

# Cron 任务
worker.create_cron_job_node(
    job_id="job_002",
    worker_name="target_worker",
    payload={"action": "daily_report"},
    cron="0 9 * * *",  # 每天9点执行
    who=worker.worker_id
)

# 间隔任务
worker.create_interval_job_node(
    job_id="job_003",
    worker_name="target_worker",
    payload={"action": "heartbeat"},
    who=worker.worker_id,
    minutes=5  # 每5分钟执行
)
```

## 缓存管理

```python
# Worker 级别缓存（所有实例共享）
worker.set_worker_cache_value("config", {"key": "value"})
config = worker.get_worker_cache_value("config", as_json=True)

# 实例级别缓存（仅当前实例）
worker.set_worker_instance_cache_value("state", {"status": "running"})
state = worker.get_worker_instance_cache_value("state", as_json=True)
```

## 独立监听器

`ListenerBase` 适用于需要常驻线程的监听任务。子类实现 `listener_name`、`_run()` 和 `_cleanup()`，在清理时唤醒等待中的线程并释放外部连接。通过 `listener_manager.start_listener(listener)` 启动，使用 `stop_listener(listener_id)` 停止，应用退出时调用 `stop_all()`。这与 `WorkerBase.watch_tasks()` 的任务节点监听各自独立。

## 依赖

- Python >= 3.8
- Twisted == 24.11.0
- `lsyzwm-master-sdk>=0.0.11,<0.1`

WorkCore 0.0.5 要求 [Master SDK](https://pypi.org/project/lsyzwm-master-sdk/) 至少为 0.0.11。应用若固定了旧版 SDK，请同步更新依赖声明和锁文件。使用 `MasterZooClient` 的 Worker 通过 ZooKeeper 认证。调用 Master 的 XML-RPC 接口时，请按 SDK 文档单独配置 API 密钥。

## License

MIT
