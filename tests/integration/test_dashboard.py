import asyncio
import json

import pytest

from dashboard.app import events, search
from pyredisearch.server.commands import Database
from pyredisearch.server.tcp import Server
from pyredisearch.storage.store import Value


async def test_dashboard_reads_real_data(monkeypatch: pytest.MonkeyPatch) -> None:
    db = Database()
    server = Server(db)
    port = await server.start()
    monkeypatch.setenv("PYREDIS_PORT", str(port))
    try:
        db.store.put(b"x", Value(b"data store", True))
        db.store.take_changes()
        async with asyncio.timeout(3):
            feed = events()
            try:
                assert json.loads((await anext(feed)).removeprefix("data: "))["documents"] == 1
            finally:
                await feed.aclose()
            assert (await search("data"))["total"] == 1
    finally:
        await server.close()
