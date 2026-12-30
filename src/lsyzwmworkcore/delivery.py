"""Bind an acknowledgement to one ZooKeeper delivery even when paths are reused."""
from dataclasses import dataclass

from kazoo.exceptions import BadVersionError, NoNodeError, NodeExistsError, RolledBackError


@dataclass(frozen=True)
class Receipt:
    path: str
    czxid: int
    version: int

    def _matches(self, stat):
        return stat is not None and (stat.czxid, stat.version) == (self.czxid, self.version)

    def _remove_stale_markers(self, zk, txn, session):
        # 旧确认可能刚好在同名新任务上创建标记后断线，旧回调不再重试。
        # 只在确认新任务时清理本会话、较早投递的临时标记。不单独提交清理。
        prefix = f"_ack-{session}-"
        for name in zk.get_children(self.path):
            if not name.startswith(prefix):
                continue
            suffix = name[len(prefix):]
            if not suffix.isascii() or not suffix.isdigit() or int(suffix) >= self.czxid:
                continue
            path = f"{self.path}/{name}"
            stat = zk.exists(path)
            if stat is not None and stat.ephemeralOwner == session:
                txn.delete(path, version=stat.version)

    def append_delete(self, zk, txn):
        # ZooKeeper check 只能校验数据版本，删除再创建后版本会归零。
        # 在确认期间创建临时子节点，先验证父节点身份，再原子删除子节点和父节点。
        # 若父节点在验证后被替换，旧标记必然一起消失，整个事务回滚。
        client = zk.client_id
        if not client or not client[0]:
            raise ConnectionError("ZooKeeper 会话不可用")
        session = client[0]
        if not self._matches(zk.exists(self.path)):
            raise BadVersionError(self.path)
        marker = f"{self.path}/_ack-{session}-{self.czxid}"
        try:
            zk.create(marker, ephemeral=True)
        except NodeExistsError:
            # 响应丢失或上次事务回滚时，只复用本会话创建的临时标记。
            existing = zk.exists(marker)
            if existing is None or existing.ephemeralOwner != session:
                raise
        current = zk.exists(self.path)
        if not self._matches(current):
            try:
                zk.delete(marker)
            except NoNodeError:
                pass
            raise BadVersionError(self.path)
        if current.numChildren > 1:
            self._remove_stale_markers(zk, txn, session)
        txn.delete(marker)
        txn.delete(self.path, version=self.version)

    def acknowledge(self, zk):
        txn = zk.transaction()
        try:
            self.append_delete(zk, txn)
            errors = [r for r in txn.commit() if isinstance(r, Exception)]
            if errors:
                raise next((e for e in errors if not isinstance(e, RolledBackError)), errors[0])
        except (NoNodeError, BadVersionError):
            stat = zk.exists(self.path)
            if stat is None:
                return True
            if not self._matches(stat):
                return False
            raise
        return True


@dataclass(frozen=True)
class Snapshot:
    receipt: Receipt
    data: bytes
    ctime: int

    @classmethod
    def read(cls, zk, path):
        try:
            data, stat = zk.get(path)
        except NoNodeError:
            return None
        return cls(Receipt(path, stat.czxid, stat.version), data, stat.ctime)
