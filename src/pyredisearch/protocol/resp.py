"""Incremental bounded RESP2 request parser and reply encoders."""

from collections.abc import Iterable, Iterator

type Request = tuple[bytes, ...]
type Reply = bytes | tuple[bytes, ...]
WRITE_CHUNK = 64 << 10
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


def bulk_reply(value: bytes | None) -> Reply:
    if value is None or len(value) < WRITE_CHUNK:
        return bulk(value)
    return b"$%d\r\n" % len(value), value, b"\r\n"


def bulk_array(values: list[bytes | None], payload_size: int) -> Reply:
    if payload_size < WRITE_CHUNK:
        return array(map(bulk, values))
    parts = [b"*%d\r\n" % len(values)]
    for data in values:
        if data is None:
            parts.append(NIL)
        else:
            parts.extend((b"$%d\r\n" % len(data), data, b"\r\n"))
    return tuple(parts)


def transaction_reply(items: list[Reply]) -> Reply:
    parts = [b"*%d\r\n" % len(items)]
    size = 0
    for item in items:
        if isinstance(item, bytes):
            size += len(item)
            parts.append(item)
        else:
            size = WRITE_CHUNK
            parts.extend(item)
    return tuple(parts) if size >= WRITE_CHUNK else b"".join(parts)


def chunks(parts: tuple[bytes, ...]) -> Iterator[bytes | memoryview]:
    """Coalesce small headers and slice immutable payloads without copying them."""
    small = bytearray()
    for part in parts:
        if small and len(small) + len(part) > WRITE_CHUNK:
            yield bytes(small)
            small.clear()
        if len(part) < WRITE_CHUNK:
            small.extend(part)
        else:
            view = memoryview(part)
            for start in range(0, len(part), WRITE_CHUNK):
                yield view[start : start + WRITE_CHUNK]
    if small:
        yield bytes(small)


def encode(request: Request) -> bytes:
    return array(map(bulk, request))


def error(message: str) -> bytes:
    assert "\r" not in message and "\n" not in message
    return f"-{message}\r\n".encode()


class Parser:
    """The buffer contains at most one incomplete frame plus the latest read."""

    def __init__(self) -> None:
        self.buf: bytes | bytearray = b""
        self.pos = 0
        self.start = 0
        self.consumed = 0
        self.remaining = 0
        self.size = -1
        self.args: list[bytes] = []

    def compact(self) -> bool:
        """Drop parsed bytes while counting them towards the current frame limit."""
        if self.pos:
            # Bulk arguments already own their bytes. Only a partial header or
            # unfinished payload needs to survive until the next read.
            self.consumed += self.pos - self.start
            if self.pos == len(self.buf):
                self.buf = b""
            elif isinstance(self.buf, bytes):
                self.buf = self.buf[self.pos :]
            else:
                del self.buf[: self.pos]
            self.pos = self.start = 0
        return bool(self.remaining or self.buf)

    def feed(self, chunk: bytes) -> None:
        if self.pos:
            self.compact()
        # Most reads contain whole requests. Reuse the transport bytes until
        # a split header or payload actually needs a growable buffer.
        if not self.buf:
            self.buf = chunk
        else:
            if isinstance(self.buf, bytes):
                self.buf = bytearray(self.buf)
            self.buf.extend(chunk)

    def _length(self, marker: int) -> int | None:
        pos = self.pos
        if pos == len(self.buf):
            return None
        if self.buf[pos] != marker:
            raise ProtocolError
        # Most array counts and short keys have a single decimal digit.
        if pos + 4 <= len(self.buf) and self.buf[pos + 2] == 13 and self.buf[pos + 3] == 10:
            digit = self.buf[pos + 1] - 48
            if not 0 <= digit <= 9:
                raise ProtocolError
            self.pos = pos + 4
            return digit
        end = self.buf.find(b"\r\n", pos + 1, pos + 12)
        if end < 0:
            # Never wait for a terminator once no suffix can make the count valid.
            if len(self.buf) == pos + 1:
                return None
            if len(self.buf) > pos + 11:
                raise ProtocolError
            digits = self.buf[pos + 1 :].removesuffix(b"\r")
            if len(digits) > 9 or not digits.isdigit():
                raise ProtocolError
            value = int(digits)
            if marker == 42:
                final = len(digits) == 9 or self.buf[-1] == 13
                if value > MAX_ARGS or (final and not value):
                    raise ProtocolError
            elif value > MAX_BULK:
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
                if (
                    length > MAX_BULK
                    or self.consumed + self.pos - self.start + length + 2 > MAX_FRAME
                ):
                    raise ProtocolError
                self.size = length
            end = self.pos + self.size
            if len(self.buf) < end + 2:
                if len(self.buf) == end + 1 and self.buf[end] != 13:
                    raise ProtocolError
                return None
            if self.buf[end] != 13 or self.buf[end + 1] != 10:
                raise ProtocolError
            if isinstance(self.buf, bytes):
                self.args.append(self.buf[self.pos : end])
            elif self.size <= 256:
                self.args.append(bytes(self.buf[self.pos : end]))
            else:
                with memoryview(self.buf) as view:
                    self.args.append(bytes(view[self.pos : end]))
            self.size = -1
            self.pos = end + 2
            self.remaining -= 1
        self.start = self.pos
        self.consumed = 0
        result = tuple(self.args)
        self.args.clear()
        return result
