"""服务入口：python -m app 启动镜像卷 HTTP 服务。"""
from __future__ import annotations

import os
import signal
import sys

from .server import DEFAULT_VOLUME_CAP, make_server


def main() -> int:
    host = os.environ.get("IV_HOST", "0.0.0.0")
    port = int(os.environ.get("IV_PORT", "8080"))
    data_dir = os.environ.get("IV_DATA_DIR", "/data")
    cap_bytes = int(os.environ.get("IV_VOLUME_CAP", str(DEFAULT_VOLUME_CAP)))
    legacy = os.environ.get("IV_LOCK_MODE", "segmented").lower() == "legacy"

    httpd = make_server(host, port, data_dir, cap_bytes, legacy)
    state = httpd.service_state  # type: ignore[attr-defined]

    def _shutdown(signum, frame):  # noqa: ANN001
        # 强停语义由容器/测试通过 SIGKILL 验证；SIGTERM 走优雅退出
        threading_shutdown = threading.Thread(target=httpd.shutdown, daemon=True)
        threading_shutdown.start()

    import threading

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    print(
        f"image-volume 监听 {host}:{port} pid={os.getpid()} "
        f"mode={'legacy' if state.locks.legacy_mode else 'segmented'} "
        f"data={data_dir} cap={cap_bytes}B",
        flush=True,
    )
    try:
        httpd.serve_forever(poll_interval=0.2)
    finally:
        httpd.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
