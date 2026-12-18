import asyncio
import json
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from dashboard.app import app, connect, events, search
from pyredisearch.access import Access, generate
from pyredisearch.persistence.journal import Journal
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


async def test_local_dashboard_uses_only_the_read_token_and_optional_accent_folding(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    root = tmp_path / "auth"
    generate(root)
    db = Database(access=Access.load(root / "users.acl"))
    db.store.put(b"doc:1", Value("Điện toán".encode(), True), replay=True)
    server = Server(db)
    port = await server.start()
    monkeypatch.setenv("PYREDIS_PORT", str(port))
    monkeypatch.setenv("PYREDIS_HOST", "127.0.0.1")
    monkeypatch.delenv("PYREDIS_TLS_CA", raising=False)
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as http:
            monkeypatch.setenv("PYREDIS_TOKEN_FILE", str(root / "default.token"))
            response = await http.get("/search", params={"q": "dien toan"})
            assert response.status_code == 200 and response.json()["total"] == 0
            response = await http.post("/search", json={"q": "dien toan", "noaccents": True})
            assert response.status_code == 200 and response.json()["total"] == 1
            assert response.json()["hits"][0]["id"] == "doc:1"
            assert "no-store" in response.headers["cache-control"]
            assert (await http.post("/search", json={"q": ""})).status_code == 422
            assert (await http.get("/search", params={"q": "("})).status_code == 400
            assert b"noaccents" in (await http.get("/")).content
            for path in [root / "writer.token", root / "missing"]:
                monkeypatch.setenv("PYREDIS_TOKEN_FILE", str(path))
                response = await http.post("/search", json={"q": "dien"})
                assert response.status_code == 503 and str(root) not in response.text
                assert (root / "writer.token").read_bytes().strip() not in response.content
                feed = events()
                try:
                    assert json.loads((await anext(feed)).removeprefix("data: ")) == {"offline": 1}
                finally:
                    await feed.aclose()
    finally:
        await server.close()


async def test_nonlocal_plaintext_dashboard_rejects_credentials(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("PYREDIS_HOST", "example.invalid")
    monkeypatch.setenv("PYREDIS_TOKEN_FILE", str(tmp_path / "unused"))
    monkeypatch.delenv("PYREDIS_TLS_CA", raising=False)
    with pytest.raises(ValueError, match="loopback"):
        connect()


async def test_dashboard_reports_journal_failure_as_unavailable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    journal = Journal(tmp_path / "journal", "always")
    server = Server(Database(journal=journal))
    port = await server.start()
    monkeypatch.setenv("PYREDIS_HOST", "127.0.0.1")
    monkeypatch.setenv("PYREDIS_PORT", str(port))
    monkeypatch.delenv("PYREDIS_TOKEN_FILE", raising=False)
    monkeypatch.delenv("PYREDIS_TLS_CA", raising=False)
    try:
        journal.failed = True
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as http:
            response = await http.post("/search", json={"q": "dữ liệu"})
            assert response.status_code == 503
    finally:
        await server.close()


async def test_dashboard_distinguishes_over_budget_from_backend_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = Database(max_search_work=1)
    for key in (b"a", b"b"):
        db.store.put(key, Value(b"common", True), replay=True)
    server = Server(db)
    port = await server.start()
    monkeypatch.setenv("PYREDIS_HOST", "127.0.0.1")
    monkeypatch.setenv("PYREDIS_PORT", str(port))
    monkeypatch.delenv("PYREDIS_TOKEN_FILE", raising=False)
    monkeypatch.delenv("PYREDIS_TLS_CA", raising=False)
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as http:
            response = await http.post("/search", json={"q": "common"})
            assert response.status_code == 422 and "quá rộng" in response.json()["detail"]
            assert (await http.post("/search", json={"q": "other"})).status_code == 200
    finally:
        await server.close()


async def test_dashboard_suggestions_follow_live_terms_and_distinguish_binary_ids(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    root = tmp_path / "private"
    generate(root)
    db = Database(access=Access.load(root / "users.acl"))
    keys = [b"\\xff", b"\xff"]
    db.store.put(keys[0], Value("điện đèn".encode(), True), replay=True)
    db.store.put(keys[1], Value("điện diễn".encode(), True), replay=True)
    server = Server(db)
    port = await server.start()
    monkeypatch.setenv("PYREDIS_HOST", "127.0.0.1")
    monkeypatch.setenv("PYREDIS_PORT", str(port))
    monkeypatch.setenv("PYREDIS_TOKEN_FILE", str(root / "default.token"))
    monkeypatch.delenv("PYREDIS_TLS_CA", raising=False)
    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as http:
            assert (await http.get("/suggest", params={"q": "di"})).status_code == 405
            assert (await http.post("/suggest", json={"q": "di"})).json() == {"words": ["diễn"]}
            query = {"q": "di", "noaccents": True}
            response = await http.post("/suggest", json=query)
            assert response.json() == {"words": ["diễn", "điện"]}
            assert response.headers["cache-control"] == "no-store"
            assert (await http.post("/suggest", json={"q": "a b"})).status_code == 400
            assert (await http.post("/suggest", json={"q": ""})).status_code == 422
            hits = (await http.post("/search", json={"q": "điện"})).json()["hits"]
            assert [hit["id"] for hit in hits] == ["\\xff", "\\xff"]
            assert [bytes.fromhex(hit["id_hex"]) for hit in hits] == keys
            db.store.delete(keys[1])
            assert (await http.post("/suggest", json=query)).json() == {"words": ["điện"]}
            db.store.put(b"many", Value(b"di1 di2 di3 di4 di5 di6 di7 di8", True), replay=True)
            assert (await http.post("/suggest", json=query)).json() == {
                "words": ["di1", "di2", "di3", "di4", "di5"]
            }
            monkeypatch.setenv("PYREDIS_TOKEN_FILE", str(root / "writer.token"))
            response = await http.post("/suggest", json=query)
            assert response.status_code == 503 and str(root) not in response.text
    finally:
        await server.close()
