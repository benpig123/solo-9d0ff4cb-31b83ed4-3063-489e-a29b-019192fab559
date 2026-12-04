"""CI 制品字节计量 - 双 SQLite 分片退役演练台。

包入口：``python -m drill.server`` 启动 Flask 演练服务。
"""

from .server import create_app

__all__ = ["create_app"]
__version__ = "1.0.0"
