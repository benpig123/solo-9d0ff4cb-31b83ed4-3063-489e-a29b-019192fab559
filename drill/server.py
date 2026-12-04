"""启动入口：``python -m drill.server``。

本地直接运行与 Docker 容器共用同一个入口；监听地址/端口/数据目录
由环境变量 ``DRILL_HOST`` / ``DRILL_PORT`` / ``DRILL_DATA_DIR`` 控制。
"""

from __future__ import annotations

import sys

from .config import load_config
from .web import create_app


def main() -> int:
    config = load_config()
    app = create_app()
    print(
        f"[drill] CI 分片退役演练台启动: http://{config.host}:{config.port} "
        f"data_dir={config.data_dir}",
        flush=True,
    )
    # threaded=True：演练需要并发处理“切换中上报”与“继续/失败”等交错请求。
    app.run(host=config.host, port=config.port, threaded=True, debug=False, use_reloader=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
