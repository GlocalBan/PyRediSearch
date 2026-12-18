"""Incremental bounded RESP2 request parser and reply encoders."""

from collections.abc import Iterable

type Request = tuple[bytes, ...]
MAX_BULK = 1 << 20
MAX_FRAME = 2 << 20
MAX_ARGS = 256
OK = b"+OK\r\n"
PONG = b"+PONG\r\n"
NIL = b"$-1\r\n"
NULL_ARRAY = b"*-1\r\n"


class ProtocolError(ValueError):
    """An invalid stream cannot be resynchronized safely."""


def integer(value: int) -> bytes:
    return b":%d\r\n" % value


def bulk(value: bytes | None) -> bytes:
    if value is None:
        return NIL
    return b"$%d\r\n" % len(value) + value + b"\r\n"


def array(encoded: Iterable[bytes]) -> bytes:
    items = list(encoded)
    return b"*%d\r\n" % len(items) + b"".join(items)


def encode(request: Request) -> bytes:
    return array(map(bulk, request))


def error(message: str) -> bytes:
    assert "\r" not in message and "\n" not in message
    return f"-{message}\r\n".encode()


class Parser:
    """The buffer contains at most one incomplete frame plus the latest read."""

    def __init__(self) -> None:
        self.buf = bytearray()
        self.pos = 0
        self.start = 0
        self.remaining = 0
        self.size = -1
        self.args: list[bytes] = []

    def compact(self) -> bool:
        """Discard completed requests before waiting. Return whether bytes remain."""
        if self.start:
            del self.buf[: self.start]
            self.pos -= self.start
            self.start = 0
        return bool(self.buf)

    def feed(self, chunk: bytes) -> None:
        if self.start:
            self.compact()
        self.buf.extend(chunk)

    def _length(self, marker: int) -> int | None:
        pos = self.pos
        if pos == len(self.buf):
            return None
        if self.buf[pos] != marker:
            raise ProtocolError
        end = self.buf.find(b"\r\n", pos + 1, pos + 12)
        if end < 0:
            partial = self.buf[pos + 1 :]
            if len(partial) > 10 or b"\n" in partial or b"\r" in partial[:-1]:
                raise ProtocolError
            return None
        digits = self.buf[pos + 1 : end]
        if not digits.isdigit():
            raise ProtocolError
        self.pos = end + 2
        return int(digits)

    def pop(self) -> Request | None:
        if not self.remaining:
            # redis-cli --pipe sends an empty CRLF before its final ECHO.
            while self.pos < len(self.buf) and self.buf[self.pos] == 13:
                if len(self.buf) == self.pos + 1:
                    return None
                if self.buf[self.pos + 1] != 10:
                    raise ProtocolError
                self.pos += 2
                self.start = self.pos
            count = self._length(42)  # '*'
            if count is None:
                return None
            if not 1 <= count <= MAX_ARGS:
                raise ProtocolError
            self.remaining = count
        while self.remaining:
            if self.size == -1:
                length = self._length(36)  # '$'
                if length is None:
                    return None
                if length > MAX_BULK or self.pos + length + 2 - self.start > MAX_FRAME:
                    raise ProtocolError
                self.size = length
            end = self.pos + self.size
            if len(self.buf) < end + 2:
                return None
            if self.buf[end] != 13 or self.buf[end + 1] != 10:
                raise ProtocolError
            with memoryview(self.buf) as view:
                self.args.append(bytes(view[self.pos : end]))
            self.size = -1
            self.pos = end + 2
            self.remaining -= 1
        self.start = self.pos
        result = tuple(self.args)
        self.args.clear()
        return result
