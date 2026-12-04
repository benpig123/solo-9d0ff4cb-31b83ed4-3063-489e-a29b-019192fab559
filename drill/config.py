"""运行配置：全部可由环境变量覆盖，方便 Docker Compose 与本地自测。"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SHARD_NAMES = ("a", "b")

SHARD_LABELS = {
    "a": "入口 A · 下载进程 1（shard_a.db）",
    "b": "入口 B · 下载进程 2（shard_b.db）",
}


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


@dataclass(frozen=True)
class Config:
    data_dir: Path
    host: str
    port: int
    switch_delay_ms: int = 1200
    default_wait_timeout_ms: int = 4000
    max_wait_timeout_ms: int = 30000

    @property
    def archive_dir(self) -> Path:
        return self.data_dir / "retired"

    @property
    def coordinator_db(self) -> Path:
        return self.data_dir / "coordinator.db"


def load_config() -> Config:
    data_dir = Path(os.environ.get("DRILL_DATA_DIR", str(REPO_ROOT / "data")))
    host = os.environ.get("DRILL_HOST", "0.0.0.0")
    port = _env_int("DRILL_PORT", 8000)
    return Config(
        data_dir=data_dir,
        host=host,
        port=port,
        switch_delay_ms=_env_int("DRILL_SWITCH_DELAY_MS", 1200),
        default_wait_timeout_ms=_env_int("DRILL_WAIT_TIMEOUT_MS", 4000),
    )
