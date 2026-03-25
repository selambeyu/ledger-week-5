from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

import uvicorn

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.web.demo_api import create_demo_api, create_runtime


async def _amain() -> None:
    host = os.environ.get("DEMO_HOST", "127.0.0.1")
    port = int(os.environ.get("DEMO_PORT", "8000"))
    skip_daemon = os.environ.get("SKIP_PROJECTION_DAEMON", "").strip().lower() in {"1", "true", "yes"}

    runtime = await create_runtime()
    daemon_task = None
    if not skip_daemon:
        daemon_task = asyncio.create_task(runtime.daemon.run_forever())

    app = create_demo_api(runtime)
    config = uvicorn.Config(app, host=host, port=port, log_level="info")
    server = uvicorn.Server(config)
    try:
        await server.serve()
    finally:
        runtime.daemon.stop()
        if daemon_task is not None:
            daemon_task.cancel()
            try:
                await daemon_task
            except asyncio.CancelledError:
                pass
        await runtime.pool.close()


def main() -> None:
    asyncio.run(_amain())


if __name__ == "__main__":
    main()

