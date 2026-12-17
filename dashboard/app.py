"""Read-only local UI, isolated from the database process and dependencies."""

import asyncio
import json
import os
from collections.abc import AsyncGenerator, Awaitable, Callable
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, StreamingResponse
from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

app = FastAPI(title="PyRediSearch", docs_url=None, redoc_url=None, openapi_url=None)


def connect() -> Redis:
    return Redis(
        host=os.getenv("PYREDIS_HOST", "127.0.0.1"),
        port=int(os.getenv("PYREDIS_PORT", "6379")),
        protocol=2,
        socket_timeout=2,
        socket_connect_timeout=1,
    )


@app.get("/")
def index() -> FileResponse:
    return FileResponse(Path(__file__).with_name("index.html"))


async def events() -> AsyncGenerator[str]:
    async with connect() as client:
        while True:
            try:
                status = await client.info()
            except RedisError:
                status = {"offline": 1}
            yield f"data: {json.dumps(status)}\n\n"
            await asyncio.sleep(1)


@app.get("/events")
async def status() -> StreamingResponse:
    return StreamingResponse(
        events(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"}
    )


@app.get("/search")
async def search(q: str = Query(min_length=1, max_length=512)) -> dict[str, object]:
    async with connect() as client:
        try:
            call: Callable[..., Awaitable[list[bytes]]] = client.execute_command
            data = await call("FT.SEARCH", q, "WITHSCORES", "LIMIT", 0, 10)
        except ResponseError as exc:
            raise HTTPException(400, "Truy vấn không hợp lệ.") from exc
        except RedisError as exc:
            raise HTTPException(503, "Máy chủ chưa sẵn sàng.") from exc
    return {
        "total": int(data[0]),
        "hits": [
            {"id": data[i].decode("utf8", "backslashreplace"), "score": float(data[i + 1])}
            for i in range(1, len(data), 2)
        ],
    }
