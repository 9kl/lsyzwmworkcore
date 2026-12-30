from __future__ import annotations

import datetime
import json
import random
import time
from abc import abstractmethod
from typing import TYPE_CHECKING, Optional, Union, Dict

from lsyzwm_master_sdk import LsyzwmZooError

from .delivery import Snapshot
from .scheduled_worker import ScheduledWorker

if TYPE_CHECKING:
    from lsyzwm_master_sdk import MasterZooClient


class WorkerBase(ScheduledWorker):
    def __init__(self, sid: int, zk_client: MasterZooClient) -> None:
        """
        初始化Worker基类
        :param sid: worker实例ID
        :param zk_client: MasterZooClient实例
        """
        self.sid: int = sid
        self.zk_client: MasterZooClient = zk_client

        # 唯一标识 worker 实例
        self.worker_id: str = f"{self.worker_name}-{self.sid}"

    @property
    @abstractmethod
    def worker_name(self) -> str:
        """子类必须实现此属性，返回 worker 名称"""
        pass

    def generate_task_id(self) -> str:
        """生成唯一任务ID，格式: {时间戳}_{worker_name}_{sid}_{随机数}"""
        timestamp = int(time.time() * 1000)  # 毫秒级时间戳
        rand_suffix = random.randint(1000, 9999)
        return f"{timestamp}_{self.worker_name}_{self.sid}_{rand_suffix}"

    def watch_tasks(self, callback):
        return self.zk_client.watch_worker_tasks(self.worker_name, self.sid, callback)

    def register(self):
        self.zk_client.register_worker(self.worker_name, self.sid)

    def get_task_value(self, task_id: str, as_json: bool = False) -> Optional[Union[str, Dict]]:
        """
        获取任务节点值
        :param task_id: 任务ID
        :param as_json: 是否解析为JSON对象，默认为False
        :return: 任务节点数据(字符串或字典)，如果节点不存在则返回None
        """
        snapshot = self.current_snapshot(task_id)
        if snapshot is None:
            return self.zk_client.get_worker_instance_task(self.worker_name, self.sid, task_id, as_json=as_json)
        if not snapshot.data:
            return None
        try:
            value = snapshot.data.decode("utf-8")
            if not as_json:
                return value
            result = json.loads(value)
        except ValueError as exc:
            raise LsyzwmZooError(message=f"任务数据解析失败: {snapshot.receipt.path}", code=-2011) from exc
        if isinstance(result, dict):
            result["_ctime"] = snapshot.ctime
        return result

    def load_task(self, task_id):
        if not self.zk_client.is_connected():
            raise ConnectionError("ZooKeeper 未连接")
        return Snapshot.read(self.zk_client.zk, f"{self.zk_client.TASKS_PATH}/{self.worker_id}/{task_id}")

    def delete_if_current(self, task_id, receipt):
        if not self.zk_client.is_connected():
            raise ConnectionError("ZooKeeper 未连接")
        return receipt.acknowledge(self.zk_client.zk)

    def add_task_node(
        self, worker_name: str, payload: Optional[Union[str, Dict]] = None, worker_sid: Optional[int] = None, task_id: Optional[str] = None, task_type: str = "random"
    ) -> Dict:
        """
        添加任务节点
        :param worker_name: 目标worker名称
        :param payload: 任务节点数据(字符串或字典，可以为None)
        :param worker_sid: 目标worker实例ID，可选
        :param task_id: 任务ID,可选
        :param task_type: 仅未指定 SID 时使用
        :return: 含任务 ID 和各 SID 投递结果的字典
        """
        if task_id is None:
            task_id = self.generate_task_id()

        return self.zk_client.add_task_node(worker_name, task_id, payload, worker_sid, task_type)

    def add_self_task_node(self, worker_name: str, payload: Optional[Union[str, Dict]] = None, task_id: Optional[str] = None, task_type: str = "random") -> Dict:
        """
        添加自身任务节点
        :param worker_name: 目标worker名称
        :param payload: 任务节点数据(字符串或字典，可以为None)
        :param task_id: 任务ID,可选
        :param task_type: 仅未指定 SID 时使用
        :return: 含任务 ID 和各 SID 投递结果的字典
        """
        worker_sid = self.sid
        return self.add_task_node(worker_name, payload, worker_sid, task_id, task_type)

    def get_worker_cache_value(self, cache_id: str, as_json: bool = False) -> Optional[Union[str, Dict]]:
        """
        获取worker缓存节点值
        :param cache_id: 缓存ID
        :param as_json: 是否解析为JSON对象，默认为False
        :return: 缓存节点数据(字符串或字典)，如果节点不存在则返回None
        """
        return self.zk_client.get_worker_cache_value(self.worker_name, cache_id, as_json=as_json)

    def get_worker_instance_cache_value(self, cache_id: str, as_json: bool = False) -> Optional[Union[str, Dict]]:
        """
        获取worker实例缓存节点值
        :param cache_id: 缓存ID
        :param as_json: 是否解析为JSON对象，默认为False
        :return: 缓存节点数据(字符串或字典)，如果节点不存在则返回None
        """
        return self.zk_client.get_worker_instance_cache_value(self.worker_name, self.sid, cache_id, as_json=as_json)

    def set_worker_cache_value(self, cache_id: str, payload: Optional[Union[str, Dict]] = None) -> None:
        """
        设置worker缓存节点值(不存在则创建，存在则更新)
        :param cache_id: 缓存ID
        :param payload: 节点数据(字符串或字典，可以为None)
        """
        self.zk_client.set_worker_cache_value(self.worker_name, cache_id, payload)

    def set_worker_instance_cache_value(self, cache_id: str, payload: Optional[Union[str, Dict]] = None) -> None:
        """
        设置worker实例缓存节点值(不存在则创建，存在则更新)
        :param cache_id: 缓存ID
        :param payload: 节点数据(字符串或字典，可以为None)
        """
        self.zk_client.set_worker_instance_cache_value(self.worker_name, self.sid, cache_id, payload)

    def create_delay_job_node(self, job_id: str, worker_name: str, payload: Dict, delay_ts: int, who: str, worker_sid: Optional[int] = None, task_type: str = "random", offline_policy: str = "queue"):
        """
        创建延时任务节点
        :param job_id: 任务ID
        :param worker_name: worker名称
        :param payload: 任务负载数据
        :param delay_ts: 从提交到触发的延迟秒数
        :param who: 创建者标识
        :param worker_sid: worker实例ID，可选
        :param task_type: 未指定 SID 时使用 random 或 broadcast
        :param offline_policy: 无在线实例时采用 skip、queue 或 latest
        :return: 管理请求 ID
        """
        return self.zk_client.create_delay_job_node(job_id, worker_name, payload, delay_ts, who, worker_sid, task_type, offline_policy)

    def create_cron_job_node(
        self,
        job_id: str,
        worker_name: str,
        payload: Dict,
        cron: str,
        who: str,
        start_date_ts: Optional[int] = None,
        end_date_ts: Optional[int] = None,
        worker_sid: Optional[int] = None,
        task_type: str = "random",
        offline_policy: str = "skip",
    ):
        """
        创建Cron定时任务节点
        :param job_id: 任务ID
        :param worker_name: worker名称
        :param payload: 任务负载数据
        :param cron: cron表达式
        :param who: 创建者标识
        :param start_date_ts: 任务开始时间（秒级时间戳），可选
        :param end_date_ts: 任务结束时间（秒级时间戳），可选
        :param worker_sid: worker实例ID，可选
        :param task_type: 未指定 SID 时使用 random 或 broadcast
        :param offline_policy: 无在线实例时采用 skip、queue 或 latest
        :return: 管理请求 ID
        """
        return self.zk_client.create_cron_job_node(job_id, worker_name, payload, cron, who, start_date_ts, end_date_ts, worker_sid, task_type, offline_policy)

    def create_interval_job_node(
        self,
        job_id: str,
        worker_name: str,
        payload: Dict,
        who: str,
        weeks: int = 0,
        days: int = 0,
        hours: int = 0,
        minutes: int = 0,
        seconds: int = 0,
        start_date_ts: Optional[int] = None,
        end_date_ts: Optional[int] = None,
        worker_sid: Optional[int] = None,
        task_type: str = "random",
        offline_policy: str = "skip",
    ):
        """
        创建间隔任务节点
        :param job_id: 任务ID
        :param worker_name: worker名称
        :param payload: 任务负载数据
        :param who: 创建者标识
        :param weeks: 间隔周数，默认0
        :param days: 间隔天数，默认0
        :param hours: 间隔小时数，默认0
        :param minutes: 间隔分钟数，默认0
        :param seconds: 间隔秒数，默认0
        :param start_date_ts: 任务开始时间（秒级时间戳），可选
        :param end_date_ts: 任务结束时间（秒级时间戳），可选
        :param worker_sid: worker实例ID，可选
        :param task_type: 未指定 SID 时使用 random 或 broadcast
        :param offline_policy: 无在线实例时采用 skip、queue 或 latest
        :return: 管理请求 ID
        """
        return self.zk_client.create_interval_job_node(job_id, worker_name, payload, who, weeks, days, hours, minutes, seconds, start_date_ts, end_date_ts, worker_sid, task_type, offline_policy)

    def create_remove_job_node(self, job_id: str, who: str):
        """
        创建移除任务节点
        :param job_id: 作业ID
        :param who: 创建者标识
        :return: 管理请求 ID
        """
        return self.zk_client.create_remove_job_node(job_id, who)

    def delete_client_task(self, worker_name: str, worker_sid: int, task_id: str, who: str):
        """
        删除客户端任务
        :param worker_name: worker名称
        :param worker_sid: worker实例ID
        :param task_id: 任务ID
        :param who: 创建者标识
        :return: 管理请求 ID
        """
        return self.zk_client.delete_client_task(worker_name, worker_sid, task_id, who)

    def schedule_delete_task(self, task_id: str, hour: int, minute: int):
        """
        创建定时删除当前任务的调度任务（只执行一次）

        :param task_id: 要删除的任务ID
        :param hour: 执行小时（0-23）
        :param minute: 执行分钟（0-59）
        :return: 管理请求 ID
        """
        # 获取当前交易日作为任务标识
        trading_day = datetime.datetime.now().strftime("%Y%m%d")
        delete_job_id = f"delete_{self.worker_name}_{task_id}_{trading_day}"

        delete_payload = {
            "task_id": task_id,
            "worker_name": self.worker_name,
            "worker_sid": self.sid,
        }

        # 计算今天指定时间的时间戳
        today = datetime.datetime.now().replace(hour=hour, minute=minute, second=0, microsecond=0)
        delete_ts = int(today.timestamp())

        # cron 表达式：分 时 日 月 周（5字段格式）
        cron = f"{minute} {hour} * * *"

        return self.create_cron_job_node(
            job_id=delete_job_id,
            worker_name="task_delete",
            payload=delete_payload,
            cron=cron,
            who=self.worker_id,
            start_date_ts=delete_ts,
            end_date_ts=delete_ts + 60,  # 结束时间比开始时间晚1分钟，确保只执行一次
        )
