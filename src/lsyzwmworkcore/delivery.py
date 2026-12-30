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

    def _marker(self, zk):
        session = zk.client_id
        if not session or not session[0]:
            raise ConnectionError("ZooKeeper 会话不可用")
        return f"{self.path}/_ack-{session[0]}-{self.czxid}"

    def append_delete(self, zk, txn):
        # ZooKeeper check 只能校验数据版本，删除再创建后版本会归零。
        # 在确认期间创建临时子节点，先验证父节点身份，再原子删除子节点和父节点。
        # 若父节点在验证后被替换，旧标记必然一起消失，整个事务回滚。
        marker = self._marker(zk)
        try:
            zk.create(marker, ephemeral=True)
        except NodeExistsError:
            # 创建标记成功但响应丢失，或上一次事务回滚。
            pass
        if not self._matches(zk.exists(self.path)):
            try:
                zk.delete(marker)
            except NoNodeError:
                pass
            raise BadVersionError(self.path)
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
