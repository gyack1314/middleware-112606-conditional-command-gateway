"""命令身份、尝试索引与资源读模型的存储。

- ``MemoryStore``：进程内字典，测试与一次性仿真使用。
- ``JsonFileStore``：每次变更后原子替换 JSON 文件；构造网关时重新读取，
  因此新建网关实例（等价于进程重启）能恢复全部幂等身份与已知结果。

存储结构（快照）::

    {
      "version": 1,
      "seq": 7,
      "commands": {scope: {key: CommandRecord.to_dict()}},
      "resources": {name: ResourceState.to_dict()},
      "leases": {lease: {"scope": ..., "key": ..., "attempt_id": ...}}
    }
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any, Optional


SNAPSHOT_VERSION = 1


def empty_snapshot() -> dict[str, Any]:
    return {
        "version": SNAPSHOT_VERSION,
        "seq": 0,
        "commands": {},
        "resources": {},
        "leases": {},
    }


class MemoryStore:
    """不跨进程存活的快照存储。"""

    def __init__(self) -> None:
        self._snapshot = empty_snapshot()

    def load(self) -> dict[str, Any]:
        return self._snapshot

    def save(self, snapshot: dict[str, Any]) -> None:
        self._snapshot = snapshot


class JsonFileStore:
    """原子写入的 JSON 快照存储，可在网关重启后恢复。"""

    def __init__(self, path: "str | os.PathLike[str]") -> None:
        self.path = Path(path)

    def load(self) -> dict[str, Any]:
        if not self.path.exists():
            return empty_snapshot()
        with self.path.open("r", encoding="utf-8") as source:
            raw = json.load(source)
        # 补齐可能缺失的集合，兼容手工/旧版快照。
        base = empty_snapshot()
        base.update(raw)
        base.setdefault("commands", {})
        base.setdefault("resources", {})
        base.setdefault("leases", {})
        return base

    def save(self, snapshot: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=self.path.name + ".", suffix=".tmp", dir=str(self.path.parent)
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as target:
                json.dump(snapshot, target, ensure_ascii=False, indent=2, sort_keys=True)
                target.flush()
                os.fsync(target.fileno())
            os.replace(tmp_name, self.path)
            self._fsync_directory(self.path.parent)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except FileNotFoundError:
                pass
            raise

    @staticmethod
    def _fsync_directory(directory: Path) -> None:
        try:
            dir_fd = os.open(str(directory), os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(dir_fd)
        except OSError:
            # 某些文件系统（如部分挂载的 WSL/Windows 目录）不支持目录 fsync。
            pass
        finally:
            os.close(dir_fd)


def new_store(path: "Optional[str | os.PathLike[str]]" = None):
    return JsonFileStore(path) if path else MemoryStore()
