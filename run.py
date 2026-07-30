"""
Windows-compatible app launcher.

Why this exists
---------------
psycopg 3 async is incompatible with the Windows ProactorEventLoop
(the platform default). It requires SelectorEventLoop.

uvicorn 0.39 on Windows hardcodes `ProactorEventLoop` in its internal
`asyncio_loop_factory()` (see uvicorn/loops/asyncio.py) — it does NOT
consult `asyncio.set_event_loop_policy()`, so setting the policy from
the app side has no effect. To force the selector loop we bypass
`Server.run()` (which would call uvicorn's loop factory) and instead
call `Server.serve()` directly inside an `asyncio.run(...)` that we
construct ourselves with `loop_factory=asyncio.SelectorEventLoop`.

The `loop_factory` parameter on `asyncio.run` (Python 3.12+) is the
modern replacement for the deprecated event-loop-policy machinery
(deprecated in 3.14, removal scheduled for 3.16).

Trade-off
---------
SelectorEventLoop on Windows has limited subprocess support compared
to ProactorEventLoop. This app does only network I/O (psycopg + httpx)
— no asyncio subprocesses — so the limitation is irrelevant.

Deployment constraint
---------------------
workers=1 is mandatory per app/main.py's lifespan docstring. Multiple
workers would race on in-process drawdown state and the OutcomeTracker
cache, producing duplicated trades.

Usage
-----
    python run.py                    # 127.0.0.1:8001 default
    python run.py --port 8002        # override port
    python run.py --host 0.0.0.0     # all interfaces (dev only)
"""
from __future__ import annotations

import argparse
import asyncio
import sys

from uvicorn import Config, Server


async def _serve(*, host: str, port: int) -> None:
    config = Config(
        "app.main:app",
        host=host,
        port=port,
        workers=1,
    )
    server = Server(config)
    await server.serve()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Launch the ETrader AutoTrader FastAPI app.",
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8001)
    args = parser.parse_args()

    loop_factory = (
        asyncio.SelectorEventLoop if sys.platform == "win32" else None
    )
    asyncio.run(
        _serve(host=args.host, port=args.port),
        loop_factory=loop_factory,
    )


if __name__ == "__main__":
    main()
