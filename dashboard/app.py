"""Read-only local UI, isolated from the database process and dependencies."""

import asyncio
import json
import os
from collections.abc import AsyncGenerator, Callable
from pathlib import Path

from fastapi import Body, FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from redis import Redis
from redis.backoff import NoBackoff
from redis.exceptions import RedisError, ResponseError
from redis.retry import Retry

from pyredisearch.access import read_token

app = FastAPI(title="PyRediSearch", docs_url=None, redoc_url=None, openapi_url=None)
NO_STORE = {"Cache-Control": "no-store"}


def connect() -> Redis:
    host = os.getenv("PYREDIS_HOST", "127.0.0.1")
    path = os.getenv("PYREDIS_TOKEN_FILE")
    ca = os.getenv("PYREDIS_TLS_CA")
    if path and not ca and host not in ("127.0.0.1", "::1"):
        raise ValueError("dashboard credentials need TLS outside loopback")
    return Redis(
        host=host,
        port=int(os.getenv("PYREDIS_PORT", "6379")),
        protocol=2,
        password=read_token(Path(path)).decode("ascii") if path else None,
        ssl=bool(ca),
        ssl_ca_certs=ca,
        ssl_check_hostname=True,
        socket_timeout=2,
        socket_connect_timeout=1,
        retry=Retry(NoBackoff(), 0),
    )


@app.get("/")
def index() -> FileResponse:
    return FileResponse(Path(__file__).with_name("index.html"))


async def events() -> AsyncGenerator[str]:
    while True:
        try:
            # Keep file reads, certificate loading and socket I/O off the event loop.
            client = await asyncio.to_thread(connect)
            try:
                while True:
                    status = await asyncio.to_thread(client.info)
                    yield f"data: {json.dumps(status)}\n\n"
                    await asyncio.sleep(1)
            finally:
                await asyncio.to_thread(client.close)
        except (OSError, ValueError, RedisError):
            yield 'data: {"offline": 1}\n\n'
            await asyncio.sleep(1)


@app.get("/events")
async def status() -> StreamingResponse:
    return StreamingResponse(events(), media_type="text/event-stream", headers=NO_STORE)


def _query(*args: str | int) -> list[bytes]:
    with connect() as client:
        call: Callable[..., list[bytes]] = client.execute_command
        return call(*args)


async def _request(command: str, q: str, noaccents: bool, *args: str | int) -> list[bytes]:
    options = ("NOACCENTS",) if noaccents else ()
    try:
        return await asyncio.to_thread(_query, command, q, *options, *args)
    except (OSError, ValueError, RedisError) as exc:
        if isinstance(exc, ResponseError) and str(exc) == "search work limit exceeded":
            raise HTTPException(422, "Truy vấn quá rộng. Hãy thu hẹp điều kiện tìm kiếm.") from None
        if isinstance(exc, ResponseError) and str(exc).startswith(
            ("invalid ", "expected UTF-8", "accent expansion too broad")
        ):
            raise HTTPException(400, "Truy vấn không hợp lệ.") from None
        raise HTTPException(503, "Máy chủ chưa sẵn sàng.") from None


@app.post("/suggest")
async def suggest(
    q: str = Body(min_length=1, max_length=512), noaccents: bool = Body(False)
) -> JSONResponse:
    words = await _request("FT.SUGGEST", q, noaccents, 5)
    return JSONResponse({"words": [word.decode() for word in words]}, headers=NO_STORE)


async def search(q: str, noaccents: bool = False) -> dict[str, object]:
    data = await _request("FT.SEARCH", q, noaccents, "WITHSCORES", "LIMIT", 0, 10)
    return {
        "total": int(data[0]),
        "hits": [
            {
                "id": data[i].decode("utf8", "backslashreplace"),
                "id_hex": data[i].hex(),
                "score": float(data[i + 1]),
            }
            for i in range(1, len(data), 2)
        ],
    }


@app.get("/search")
async def get_search(
    q: str = Query(min_length=1, max_length=512), noaccents: bool = False
) -> JSONResponse:
    return JSONResponse(await search(q, noaccents), headers=NO_STORE)


@app.post("/search")
async def post_search(
    q: str = Body(min_length=1, max_length=512), noaccents: bool = Body(False)
) -> JSONResponse:
    return JSONResponse(await search(q, noaccents), headers=NO_STORE)
