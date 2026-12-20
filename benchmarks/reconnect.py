"""Measure TCP bytes and time to recover after missing a single transaction."""

import argparse
import asyncio
import hashlib
import json
from collections.abc import Callable
from time import perf_counter

from redis.asyncio import Redis

from pyredisearch.persistence.codec import encode
from pyredisearch.protocol.resp import Parser
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Store, Value


def digest(store: Store) -> bytes:
    check = hashlib.sha256()
    for item in sorted(store.items()):
        check.update(encode((item,)))
    return check.digest()


async def measure(size: int) -> dict[str, int | float]:
    primary, replica = Server(Database()), Server(Database())
    for i in range(size):
        primary.db.store.put(str(i).encode(), Value(f"dữ liệu {i}".encode(), True), replay=True)
    port = await primary.start()
    await replica.start()
    link = replica.db.replication
    received = 0

    async def relay(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal received
        upstream, sender = await asyncio.open_connection("127.0.0.1", port)
        try:
            # One handshake request, then one-way traffic until disconnect.
            parser = Parser()
            while data := await reader.read(1024):
                parser.feed(data)
                sender.write(data)
                await sender.drain()
                if parser.pop():
                    break
            else:
                return
            while chunk := await upstream.read(65536):
                received += len(chunk)
                writer.write(chunk)
                await writer.drain()
        finally:
            sender.close()
            writer.close()

    async def wait_for(online: bool) -> None:
        for _ in range(15000):
            if link.online == online:
                return
            await asyncio.sleep(0.001)
        raise TimeoutError("replica state did not change")

    proxy = await asyncio.start_server(relay, "127.0.0.1", 0)
    try:
        async with (
            asyncio.timeout(30),
            Redis(host="127.0.0.1", port=port, protocol=2) as client,
        ):
            sync_start = perf_counter()
            link.follow("127.0.0.1", int(proxy.sockets[0].getsockname()[1]))
            await wait_for(True)
            first = received
            sync_ms = round((perf_counter() - sync_start) * 1000, 2)
            next(iter(primary.db.replication.feeds)).writer.transport.abort()
            await wait_for(False)
            start = perf_counter()
            async with client.pipeline() as pipe:
                send: Callable[..., object] = pipe.execute_command
                send("FT.ADD", "1", "tài liệu mới")
                pipe.delete("2")
                pipe.set("3", "updated")
                if await pipe.execute() != [b"OK", 1, True]:
                    raise RuntimeError("failed transaction")
            await wait_for(True)
            elapsed = perf_counter() - start
            total = received
            if digest(replica.db.store) != digest(primary.db.store):
                raise RuntimeError("replica diverged")
            if replica.db.store.index.search("mới".encode())[0] != 1:
                raise RuntimeError("index diverged")
            return {
                "documents": size,
                "initial_bytes": first,
                "initial_ms": sync_ms,
                "reconnect_bytes": total - first,
                "offline_ms": round(elapsed * 1000, 2),
                "snapshots": link.syncs,
                "deltas": link.deltas,
            }
    finally:
        proxy.close()
        await replica.close()
        await primary.close()
        await proxy.wait_closed()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("runs must be positive")
    for _ in range(args.runs):
        print(json.dumps(asyncio.run(measure(100 if args.quick else 20000))), flush=True)


if __name__ == "__main__":
    main()
