import asyncio

from pyredisearch.protocol.resp import encode
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server


async def test_order_and_protocol_error() -> None:
    server = Server(Database())
    port = await server.start()
    try:
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(encode((b"ping",)) * 70 + encode((b"ECHO", b"a\r\nb")) + b"?")
        async with asyncio.timeout(3):
            assert await r.read() == b"+PONG\r\n" * 70 + b"$4\r\na\r\nb\r\n-ERR Protocol error\r\n"
        w.close()
        await w.wait_closed()
    finally:
        await server.close()
