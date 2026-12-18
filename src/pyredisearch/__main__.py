import argparse
import asyncio
import signal
from pathlib import Path

from pyredisearch.access import Access, read_token
from pyredisearch.persistence.journal import Journal
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store


async def serve(args: argparse.Namespace, access: Access | None, upstream: bytes | None) -> None:
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    journal = None if args.no_aof or args.replicaof else Journal(args.aof, args.fsync)
    server = Server(Database(Store(args.maxmemory), journal, access=access))
    port = await server.start(args.host, args.port, replication_port=args.replication_port)
    if args.replicaof:
        server.db.replication.follow(args.replicaof[0], int(args.replicaof[1]), upstream)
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
    parser.add_argument("--acl-file", type=Path, help="Require AUTH with a private account file")
    parser.add_argument("--upstream-token-file", type=Path, help="Replica token for --replicaof")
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
    if args.acl_file and args.host not in ("127.0.0.1", "::1"):
        parser.error("authenticated plaintext connections require a loopback address")
    if args.upstream_token_file and (
        not args.acl_file or not args.replicaof or args.replicaof[0] not in ("127.0.0.1", "::1")
    ):
        parser.error("upstream credentials require --acl-file and a loopback --replicaof")
    try:
        access = Access.load(args.acl_file) if args.acl_file else None
        upstream = read_token(args.upstream_token_file) if args.upstream_token_file else None
    except (OSError, ValueError):
        parser.error("could not load private credentials")
    asyncio.run(serve(args, access, upstream))


if __name__ == "__main__":
    main()
