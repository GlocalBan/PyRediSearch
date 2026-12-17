import argparse
import asyncio
import signal
from pathlib import Path

from pyredisearch.persistence.journal import Journal
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store


async def serve(args: argparse.Namespace) -> None:
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    journal = None if args.no_aof else Journal(args.aof, args.fsync)
    server = Server(Database(Store(args.maxmemory), journal))
    port = await server.start(args.host, args.port)
    print(f"READY {args.host} {port}", flush=True)
    try:
        await stop.wait()
    finally:
        await server.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="PyRediSearch RESP2 server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("--maxmemory", type=int, default=256 << 20, help="Logical byte budget")
    parser.add_argument("--aof", type=Path, default=Path("data/appendonly.aof"))
    parser.add_argument("--no-aof", action="store_true")
    parser.add_argument("--fsync", choices=["always", "everysec", "no"], default="everysec")
    args = parser.parse_args()
    if args.maxmemory <= 0:
        parser.error("maxmemory must be positive")
    asyncio.run(serve(args))


if __name__ == "__main__":
    main()
