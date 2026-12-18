"""Generate private bearer tokens and load a small read-only account file."""

import argparse
import hashlib
import os
import re
import secrets
import stat
from pathlib import Path

from pyredisearch.protocol.resp import Request, error

ACCOUNTS = (b"default", b"writer", b"admin", b"replica")
NOAUTH = error("NOAUTH Authentication required")
WRONGPASS = error("WRONGPASS invalid credentials")
NOPERM = error("NOPERM command not allowed")
TOKEN = re.compile(rb"pyrs_[a-zA-Z0-9_-]{43}")


def _read(path: Path) -> bytes:
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as file:
        mode = os.fstat(fd).st_mode
        if not stat.S_ISREG(mode) or mode & 0o077:
            raise ValueError("expected a private regular file")
        data = file.read(4097)
    if not data or len(data) > 4096:
        raise ValueError("invalid credential file size")
    return data


def read_token(path: Path) -> bytes:
    token = _read(path).removesuffix(b"\n")
    if not TOKEN.fullmatch(token):
        raise ValueError("invalid token file")
    return token


def _write(path: Path, data: bytes) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as file:
        file.write(data)


def generate(directory: Path) -> None:
    directory.mkdir(mode=0o700)
    lines = []
    for name in ACCOUNTS:
        token = b"pyrs_" + secrets.token_urlsafe(32).encode()
        _write(directory / f"{name.decode()}.token", token + b"\n")
        lines.append(name + b" " + hashlib.sha256(token).hexdigest().encode() + b"\n")
    _write(directory / "users.acl", b"".join(lines))


class Access:
    def __init__(self, digests: dict[bytes, bytes]) -> None:
        self._digests = digests

    @classmethod
    def load(cls, path: Path) -> "Access":
        digests: dict[bytes, bytes] = {}
        for line in _read(path).splitlines():
            name, _, raw = line.partition(b" ")
            if name not in ACCOUNTS or name in digests or not re.fullmatch(rb"[a-f0-9]{64}", raw):
                raise ValueError("invalid account file")
            digest = bytes.fromhex(raw.decode("ascii"))
            if digest in digests.values():
                raise ValueError("each account requires a distinct token")
            digests[name] = digest
        return cls(digests)

    def authenticate(self, args: Request) -> bytes | None:
        if len(args) not in (1, 2) or not TOKEN.fullmatch(args[-1]):
            return None
        name = b"default" if len(args) == 1 else args[0]
        if len(name) > 32:
            return None
        expected = self._digests.get(name)
        supplied = hashlib.sha256(args[-1]).digest()
        if secrets.compare_digest(supplied, expected or bytes(32)) and expected is not None:
            return name
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="New directory outside the repository")
    args = parser.parse_args()
    try:
        generate(args.directory)
    except OSError:
        parser.exit(1, "could not initialize a new private directory\n")


if __name__ == "__main__":
    main()
