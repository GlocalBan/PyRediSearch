import argparse
import asyncio
import signal

from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server


async def serve(args: argparse.Namespace) -> None:
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    server = Server(Database())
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
    asyncio.run(serve(parser.parse_args()))


if __name__ == "__main__":
    main()
