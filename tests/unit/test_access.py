import hashlib
import stat
from pathlib import Path

import pytest

from pyredisearch.access import Access, generate, read_token
from pyredisearch.server.commands import ARITIES, Database
from pyredisearch.server.sessions import Session


def test_private_initialization_never_overwrites_files(tmp_path: Path) -> None:
    root = tmp_path / "access"
    generate(root)
    acl = root / "users.acl"
    original = acl.read_bytes()
    assert stat.S_IMODE(root.stat().st_mode) == 0o700
    access = Access.load(acl)
    for name in (b"default", b"writer", b"admin", b"replica"):
        path = root / f"{name.decode()}.token"
        token = read_token(path)
        assert token not in original
        assert hashlib.sha256(token).hexdigest().encode() in original
        assert access.authenticate((name, token)) == name
        assert access.authenticate((name, b"invalid")) is None
        assert access.authenticate((b"unknown", token)) is None
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
    with pytest.raises(FileExistsError):
        generate(root)
    assert acl.read_bytes() == original


@pytest.mark.parametrize("raw", [b"", b"admin x", b"unknown " + b"0" * 64, b"writer " + b"z" * 64])
def test_invalid_acl_never_echoes_input(tmp_path: Path, raw: bytes) -> None:
    path = tmp_path / "users.acl"
    path.write_bytes(raw)
    path.chmod(0o600)
    with pytest.raises(ValueError) as error:
        Access.load(path)
    if raw:
        assert raw not in str(error.value).encode()


def test_missing_unsafe_or_duplicate_credentials_are_rejected(tmp_path: Path) -> None:
    root = tmp_path / "access"
    generate(root)
    path = root / "users.acl"
    first = path.read_bytes().splitlines()[0]
    for entry in (first, first.replace(b"default", b"admin")):
        path.write_bytes(first + b"\n" + entry)
        with pytest.raises(ValueError):
            Access.load(path)
    path.write_bytes(first)
    path.chmod(0o644)
    with pytest.raises(ValueError):
        Access.load(path)
    path.chmod(0o600)
    access = Access.load(path)
    assert access.authenticate((b"admin", read_token(root / "admin.token"))) is None
    token = root / "writer.token"
    token.write_bytes(b"invalid")
    with pytest.raises(ValueError):
        read_token(token)
    token.write_bytes(b"x" * 65537)
    with pytest.raises(ValueError):
        read_token(token)


def test_permissions_cover_every_command_and_fail_closed(tmp_path: Path) -> None:
    root = tmp_path / "access"
    generate(root)
    db = Database(access=Access.load(root / "users.acl"))
    client = Session()
    read = {
        b"CLIENT",
        b"DBSIZE",
        b"ECHO",
        b"EXISTS",
        b"EXPIRETIME",
        b"PEXPIRETIME",
        b"FT.SEARCH",
        b"FT.SUGGEST",
        b"GET",
        b"MGET",
        b"INFO",
        b"PING",
        b"PTTL",
        b"QUIT",
        b"SELECT",
        b"TTL",
    }
    for who in (b"default", b"writer", b"admin"):
        token = read_token(root / f"{who.decode()}.token")
        assert db.execute(client, (b"AUTH", who, token)) == b"+OK\r\n"
        for cmd in ARITIES.keys() - {b"AUTH"}:
            allowed = (
                who == b"admin"
                or cmd in read
                or (who == b"writer" and cmd not in {b"REPLICAOF", b"CONFIG", b"BGREWRITEAOF"})
            )
            # Deliberately wrong arity. Authorization must run before validation.
            reply = db.execute(client, (cmd,) + (b"x",) * 256)
            assert reply.startswith(b"-ERR" if allowed else b"-NOPERM")
    assert not db.store.nodes and db.replication.task is None
