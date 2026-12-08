import argparse
import asyncio

import asyncpg
import uvicorn

from .app import migrate
from .config import get_settings


async def _migrate() -> None:
    settings = get_settings()
    connection = await asyncpg.connect(settings.database_url)
    try:
        await migrate(_SingleConnectionPool(connection))
    finally:
        await connection.close()


class _SingleConnectionPool:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    def acquire(self):
        return _ConnectionContext(self.connection)


class _ConnectionContext:
    def __init__(self, connection: asyncpg.Connection) -> None:
        self.connection = connection

    async def __aenter__(self) -> asyncpg.Connection:
        return self.connection

    async def __aexit__(self, *args: object) -> None:
        return None


def main() -> None:
    parser = argparse.ArgumentParser(prog="c6-trace")
    subcommands = parser.add_subparsers(dest="command", required=True)
    subcommands.add_parser("migrate")
    serve = subcommands.add_parser("serve")
    serve.add_argument("--host", default="0.0.0.0")
    serve.add_argument("--port", type=int, default=8090)
    args = parser.parse_args()
    if args.command == "migrate":
        asyncio.run(_migrate())
    else:
        uvicorn.run("iqe_c6_trace.app:app", host=args.host, port=args.port)


if __name__ == "__main__":
    main()
