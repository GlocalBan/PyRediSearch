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
    journal = None if args.no_aof or args.replicaof else Journal(args.aof, args.fsync)
    server = Server(Database(Store(args.maxmemory), journal))
    port = await server.start(args.host, args.port, replication_port=args.replication_port)
    if args.replicaof:
        server.db.replication.follow(args.replicaof[0], int(args.replicaof[1]))
    print(f"READY {args.host} {port}", flush=True)
    try:
        await stop.wait()
    finally:
        await server.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="PyRediSearch RESP2 server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument(
        "--replication-port",
        type=int,
        help="Serve PY.SYNC exclusively on this loopback port",
    )
    parser.add_argument("--maxmemory", type=int, default=256 << 20, help="Logical byte budget")
    parser.add_argument("--aof", type=Path, default=Path("data/appendonly.aof"))
    parser.add_argument("--no-aof", action="store_true")
    parser.add_argument("--fsync", choices=["always", "everysec", "no"], default="everysec")
    parser.add_argument(
        "--replicaof",
        nargs=2,
        metavar=("HOST", "PORT"),
        help="Read-only, resumable replication, no local AOF",
    )
    args = parser.parse_args()
    if args.replicaof and (
        not args.replicaof[1].isascii()
        or not args.replicaof[1].isdigit()
        or len(args.replicaof[1]) > 5
        or not 1 <= int(args.replicaof[1]) <= 65535
    ):
        parser.error("invalid upstream port")
    if not 0 <= args.port <= 65535:
        parser.error("invalid server port")
    if args.replication_port is not None:
        if not 1 <= args.replication_port <= 65535 or args.replication_port == args.port:
            parser.error("choose a separate replication port from 1 to 65535")
        if args.replicaof:
            parser.error("a read replica cannot serve replication")
    if args.maxmemory <= 0:
        parser.error("maxmemory must be positive")
    asyncio.run(serve(args))


if __name__ == "__main__":
    main()
