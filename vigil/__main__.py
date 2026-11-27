"""``python -m vigil`` 启动入口。"""

from __future__ import annotations

import os


def main() -> None:
    import uvicorn

    from .api.app import create_app

    host = os.environ.get("VIGIL_HOST", "127.0.0.1")
    port = int(os.environ.get("VIGIL_PORT", "8080"))
    uvicorn.run(create_app(), host=host, port=port, log_level=os.environ.get("VIGIL_LOG_LEVEL", "info"))


if __name__ == "__main__":
    main()
