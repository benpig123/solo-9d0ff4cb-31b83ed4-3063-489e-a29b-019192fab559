"""SQLite 存储层。

两份分片库（shard_a.db / shard_b.db）分别对应两个下载进程的入口；
coordinator.db 保存退役状态机与路由模式，独立于任何分片库，
因此退役库被移走后，控制面状态仍然存在。

计量正确性约定：
* 每条增量带客户端事件 ID（event_id），分片内主键去重；
* 总量查询对两份（或退役后保留的一份）库做跨片 event_id 去重，
  同一已入账增量无论被重放/转发多少次，只计一次；
* 只有事务提交后的增量才算“已入账”，请求超时/回滚的行不会出现。
"""

from __future__ import annotations

import json
import shutil
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator, Optional

from .config import SHARD_NAMES
from .errors import RetirementFault


def now_iso() -> str:
    """UTC 秒级时间戳（带 Z），仅用于展示与排序辅助。"""
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def new_event_id() -> str:
    return "evt_" + uuid.uuid4().hex[:16]


_INCREMENT_SCHEMA = """
CREATE TABLE IF NOT EXISTS increments (
    event_id   TEXT NOT NULL PRIMARY KEY,
    artifact   TEXT NOT NULL,
    bytes      INTEGER NOT NULL CHECK (bytes >= 0),
    note       TEXT NOT NULL DEFAULT '',
    client_ts  TEXT NOT NULL DEFAULT '',
    entry      TEXT NOT NULL,
    created_at  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_increments_artifact ON increments(artifact);
CREATE INDEX IF NOT EXISTS idx_increments_created ON increments(created_at);
"""


class ShardDB:
    """单个分片 SQLite 库的薄封装：每次操作使用短连接，便于文件移走与重启。"""

    def __init__(self, name: str, data_dir: Path):
        self.name = name
        self.data_dir = Path(data_dir)
        self.path = self.data_dir / f"shard_{name}.db"
        self._write_lock = threading.Lock()

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA busy_timeout=10000")
            conn.execute("PRAGMA synchronous=FULL")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def init_schema(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        with self.connection() as conn:
            conn.executescript(_INCREMENT_SCHEMA)

    def exists(self) -> bool:
        return self.path.exists()

    def insert(
        self,
        event_id: str,
        artifact: str,
        byte_count: int,
        note: str = "",
        client_ts: str = "",
        entry: Optional[str] = None,
    ) -> tuple[str, Optional[dict[str, Any]]]:
        """插入一条增量。

        返回 ``("inserted", None)`` 或 ``("duplicate", existing_row)``。
        """
        entry = entry or self.name
        with self._write_lock:
            try:
                with self.connection() as conn:
                    conn.execute(
                        "INSERT INTO increments "
                        "(event_id, artifact, bytes, note, client_ts, entry, created_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (event_id, artifact, int(byte_count), note, client_ts, entry, now_iso()),
                    )
                return "inserted", None
            except sqlite3.IntegrityError:
                existing = self.get_event(event_id)
                return "duplicate", existing

    def get_event(self, event_id: str) -> Optional[dict[str, Any]]:
        if not self.path.exists():
            return None
        with self.connection() as conn:
            row = conn.execute(
                "SELECT * FROM increments WHERE event_id = ?", (event_id,)
            ).fetchone()
            return dict(row) if row is not None else None

    def all_rows(self) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        with self.connection() as conn:
            rows = conn.execute(
                "SELECT rowid AS _rowid, * FROM increments ORDER BY rowid"
            ).fetchall()
            return [dict(r) for r in rows]

    def stats(self) -> dict[str, Any]:
        if not self.path.exists():
            return {
                "exists": False,
                "events": 0,
                "total_bytes": 0,
                "file_bytes": 0,
                "path": str(self.path),
            }
        with self.connection() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS c, COALESCE(SUM(bytes), 0) AS b FROM increments"
            ).fetchone()
        return {
            "exists": True,
            "events": int(row["c"]),
            "total_bytes": int(row["b"]),
            "file_bytes": self.path.stat().st_size,
            "path": str(self.path),
        }

    def merge_from(
        self,
        src: "ShardDB",
        fault: Optional[str] = None,
        abort_check: Optional[Callable[[], bool]] = None,
    ) -> dict[str, int]:
        """把 ``src`` 的全部已入账增量幂等合并进本库（单事务）。

        * ``fault="merge"``：在插入后、提交前抛出 RetirementFault，事务回滚；
        * ``abort_check`` 返回 True 时同样中止并回滚；
        * 重复 event_id 用 INSERT OR IGNORE 跳过，保证合并不产生重复。
        """
        self.init_schema()
        conn = sqlite3.connect(str(self.path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA busy_timeout=10000")
            conn.execute("ATTACH DATABASE ? AS srcdb", (str(src.path),))
            src_count = int(
                conn.execute("SELECT COUNT(*) AS c FROM srcdb.increments").fetchone()["c"]
            )
            conn.execute("BEGIN IMMEDIATE")
            before = int(
                conn.execute("SELECT COUNT(*) AS c FROM increments").fetchone()["c"]
            )
            conn.execute(
                """
                INSERT OR IGNORE INTO increments
                    (event_id, artifact, bytes, note, client_ts, entry, created_at)
                SELECT event_id, artifact, bytes, note, client_ts, entry, created_at
                FROM srcdb.increments
                """
            )
            after = int(
                conn.execute("SELECT COUNT(*) AS c FROM increments").fetchone()["c"]
            )
            if fault == "merge":
                raise RetirementFault("注入故障：合并写入在提交前失败，合并事务已回滚")
            if abort_check is not None and abort_check():
                raise RetirementFault("切换收到中止请求：合并事务回滚")
            conn.commit()
            return {"source_events": src_count, "inserted": after - before}
        except Exception:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
            raise
        finally:
            try:
                conn.execute("DETACH DATABASE srcdb")
            except sqlite3.Error:
                pass
            conn.close()


class ShardStore:
    """持有两份分片，并提供跨片查询 / 合并 / 移走 / 重置。"""

    def __init__(self, data_dir: Path):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.shards: dict[str, ShardDB] = {
            name: ShardDB(name, self.data_dir) for name in SHARD_NAMES
        }

    def init_all(self, names: Optional[tuple[str, ...]] = None) -> None:
        for name in names or SHARD_NAMES:
            self.shards[name].init_schema()

    def find_event_across(
        self, event_id: str, names: Optional[tuple[str, ...]] = None
    ) -> Optional[dict[str, Any]]:
        """在指定（默认全部存在的）分片里按 event_id 找已入账行。"""
        for name in names or SHARD_NAMES:
            row = self.shards[name].get_event(event_id)
            if row is not None:
                row["_shard"] = name
                return row
        return None

    def federated_totals(self, read_names: tuple[str, ...]) -> dict[str, Any]:
        """跨片汇总，按 event_id 全局去重。

        返回按制品聚合的权威总量、按原始入口 entry 的贡献、
        以及被折叠的跨片重复数和同 ID 载荷冲突（理论上不应出现）。
        """
        rows: list[dict[str, Any]] = []
        for name in read_names:
            for row in self.shards[name].all_rows():
                row["_physical_shard"] = name
                rows.append(row)

        # 稳定排序：先按入账时间、再按 rowid，保证“首见”确定。
        rows.sort(key=lambda r: (r.get("created_at", ""), int(r.get("_rowid", 0))))

        unique: dict[str, dict[str, Any]] = {}
        duplicates_collapsed = 0
        conflicts: list[dict[str, Any]] = []
        for row in rows:
            eid = row["event_id"]
            if eid not in unique:
                unique[eid] = row
                continue
            duplicates_collapsed += 1
            first = unique[eid]
            if first["artifact"] != row["artifact"] or int(first["bytes"]) != int(row["bytes"]):
                conflicts.append(
                    {
                        "event_id": eid,
                        "first": {
                            "artifact": first["artifact"],
                            "bytes": int(first["bytes"]),
                            "shard": first["_physical_shard"],
                        },
                        "seen": {
                            "artifact": row["artifact"],
                            "bytes": int(row["bytes"]),
                            "shard": row["_physical_shard"],
                        },
                    }
                )

        artifacts: dict[str, dict[str, Any]] = {}
        entry_totals: dict[str, dict[str, int]] = {
            name: {"bytes": 0, "events": 0} for name in SHARD_NAMES
        }
        for row in unique.values():
            artifact = row["artifact"]
            bucket = artifacts.setdefault(
                artifact,
                {
                    "artifact": artifact,
                    "total_bytes": 0,
                    "unique_events": 0,
                    "by_entry": {n: {"bytes": 0, "events": 0} for n in SHARD_NAMES},
                },
            )
            byte_count = int(row["bytes"])
            bucket["total_bytes"] += byte_count
            bucket["unique_events"] += 1
            entry = row.get("entry") or row["_physical_shard"]
            if entry not in entry_totals:
                entry_totals[entry] = {"bytes": 0, "events": 0}
            bucket["by_entry"][entry]["bytes"] += byte_count
            bucket["by_entry"][entry]["events"] += 1
            entry_totals[entry]["bytes"] += byte_count
            entry_totals[entry]["events"] += 1

        raw_by_shard: dict[str, dict[str, int]] = {
            name: {"bytes": 0, "events": 0} for name in SHARD_NAMES
        }
        for row in rows:
            name = row["_physical_shard"]
            raw_by_shard[name]["bytes"] += int(row["bytes"])
            raw_by_shard[name]["events"] += 1

        artifact_list = sorted(
            artifacts.values(), key=lambda d: (-d["total_bytes"], d["artifact"])
        )
        return {
            "artifacts": artifact_list,
            "entry_totals": entry_totals,
            "raw_by_shard": raw_by_shard,
            "duplicates_collapsed": duplicates_collapsed,
            "conflicts": conflicts,
            "read_shards": list(read_names),
            "unique_event_total": len(unique),
        }

    def detach_shard(self, name: str, archive_dir: Path) -> list[str]:
        """把退役分片的数据库文件移到 archive_dir（模拟运维移走退役库）。"""
        shard = self.shards[name]
        archive_dir = Path(archive_dir)
        archive_dir.mkdir(parents=True, exist_ok=True)
        if not shard.path.exists():
            return []
        stamp = time.strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:6]
        dest_main = archive_dir / f"shard_{name}.retired-{stamp}.db"
        moved: list[str] = []
        for suffix, dest in (
            ("", dest_main),
            ("-wal", Path(str(dest_main) + "-wal")),
            ("-shm", Path(str(dest_main) + "-shm")),
            ("-journal", Path(str(dest_main) + "-journal")),
        ):
            src = Path(str(shard.path) + suffix) if suffix else shard.path
            if src.exists():
                shutil.move(str(src), str(dest))
                moved.append(str(dest))
        return moved

    def reset_files(self) -> None:
        """删除所有运行期数据库与归档（演练重置用）。"""
        for pattern in ("shard_*.db", "shard_*.db-wal", "shard_*.db-shm", "shard_*.db-journal"):
            for path in self.data_dir.glob(pattern):
                path.unlink(missing_ok=True)
        coord = self.data_dir / "coordinator.db"
        for suffix in ("", "-wal", "-shm", "-journal"):
            Path(str(coord) + suffix).unlink(missing_ok=True)
        archive = self.data_dir / "retired"
        if archive.exists():
            for path in archive.glob("*"):
                if path.is_file():
                    path.unlink(missing_ok=True)


class Coordinator:
    """控制面状态：KV 路由模式 + 退役操作记录。"""

    def __init__(self, db_path: Path):
        self.path = Path(db_path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.path), timeout=10.0)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self.connection() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS kv (
                    k TEXT PRIMARY KEY,
                    v TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS ops (
                    id TEXT PRIMARY KEY,
                    target TEXT NOT NULL,
                    retained TEXT NOT NULL,
                    phase TEXT NOT NULL,
                    policy TEXT NOT NULL DEFAULT 'wait',
                    switch_delay_ms INTEGER NOT NULL DEFAULT 1200,
                    wait_timeout_ms INTEGER NOT NULL DEFAULT 4000,
                    inject_failure INTEGER NOT NULL DEFAULT 0,
                    fail_stage TEXT,
                    abort_requested INTEGER NOT NULL DEFAULT 0,
                    error TEXT,
                    detail TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                """
            )

    def get_kv(self, key: str, default: Optional[str] = None) -> Optional[str]:
        with self.connection() as conn:
            row = conn.execute("SELECT v FROM kv WHERE k = ?", (key,)).fetchone()
            return row["v"] if row else default

    def set_kv(self, key: str, value: str) -> None:
        with self.connection() as conn:
            conn.execute(
                "INSERT INTO kv (k, v) VALUES (?, ?) "
                "ON CONFLICT(k) DO UPDATE SET v = excluded.v",
                (key, str(value)),
            )

    @staticmethod
    def _op_from_row(row: sqlite3.Row) -> dict[str, Any]:
        op = dict(row)
        op["inject_failure"] = bool(op.get("inject_failure"))
        op["abort_requested"] = bool(op.get("abort_requested"))
        detail = op.get("detail")
        op["detail"] = json.loads(detail) if detail else {}
        return op

    def create_op(self, **fields: Any) -> dict[str, Any]:
        fields.setdefault("created_at", now_iso())
        fields.setdefault("updated_at", fields["created_at"])
        columns = (
            "id, target, retained, phase, policy, switch_delay_ms, "
            "wait_timeout_ms, inject_failure, fail_stage, abort_requested, "
            "error, detail, created_at, updated_at"
        )
        placeholders = ",".join("?" for _ in columns.split(","))
        values = []
        for col in columns.split(","):
            col = col.strip()
            val = fields.get(col)
            if col in ("inject_failure", "abort_requested"):
                val = 1 if val else 0
            elif col == "detail" and not isinstance(val, str):
                val = json.dumps(val or {}, ensure_ascii=False)
            values.append(val)
        with self.connection() as conn:
            conn.execute(
                f"INSERT INTO ops ({columns}) VALUES ({placeholders})", values
            )
        op = self.get_op(fields["id"])
        assert op is not None
        return op

    def get_op(self, op_id: str) -> Optional[dict[str, Any]]:
        with self.connection() as conn:
            row = conn.execute("SELECT * FROM ops WHERE id = ?", (op_id,)).fetchone()
            return self._op_from_row(row) if row else None

    def list_ops(self, limit: int = 20) -> list[dict[str, Any]]:
        with self.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM ops ORDER BY rowid DESC LIMIT ?", (int(limit),)
            ).fetchall()
            return [self._op_from_row(r) for r in rows]

    def update_op(self, op_id: str, **fields: Any) -> None:
        if "updated_at" not in fields:
            fields["updated_at"] = now_iso()
        sets: list[str] = []
        values: list[Any] = []
        for key, val in fields.items():
            if key in ("inject_failure", "abort_requested"):
                val = 1 if val else 0
            elif key == "detail" and not isinstance(val, str):
                val = json.dumps(val or {}, ensure_ascii=False)
            sets.append(f"{key} = ?")
            values.append(val)
        values.append(op_id)
        with self.connection() as conn:
            conn.execute(f"UPDATE ops SET {', '.join(sets)} WHERE id = ?", values)
