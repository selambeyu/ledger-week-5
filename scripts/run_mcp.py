from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

import uvicorn

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.mcp.server import create_default_app


async def _amain() -> None:
    host = os.environ.get("MCP_HOST", "127.0.0.1")
    port = int(os.environ.get("MCP_PORT", "8765"))
    launch = await create_default_app()
    daemon_task = asyncio.create_task(launch.daemon.run_forever())
    app = launch.mcp.http_app(path="/mcp")
    config = uvicorn.Config(app, host=host, port=port, log_level="info")
    server = uvicorn.Server(config)
    try:
        await server.serve()
    finally:
        launch.daemon.stop()
        daemon_task.cancel()
        try:
            await daemon_task
        except asyncio.CancelledError:
            pass
        await launch.store.pool.close()


def main() -> None:
    asyncio.run(_amain())


if __name__ == "__main__":
    main()
