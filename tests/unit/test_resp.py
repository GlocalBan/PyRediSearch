import pytest
from hypothesis import given
from hypothesis import strategies as st

from pyredisearch.protocol.resp import Parser, ProtocolError, Request, encode


def chunks(wire: bytes, width: int) -> list[Request]:
    parser = Parser()
    result: list[Request] = []
    for offset in range(0, len(wire), width):
        parser.feed(wire[offset : offset + width])
        while (req := parser.pop()) is not None:
            result.append(req)
    return result


def test_cli_pipe_terminator() -> None:
    cmds = [(b"PING",), (b"ECHO", b"01234567890123456789")]
    assert chunks(b"\r\n".join(map(encode, cmds)), 1) == cmds
    with pytest.raises(ProtocolError):
        chunks(b"\r!", 1)


def test_one_byte_and_sticky_packets() -> None:
    commands = [(b"SET", b"x", b"\r\n\x00"), (b"PING",), (b"ECHO", b"")]
    wire = b"".join(map(encode, commands))
    for width in range(1, len(wire) + 1):
        assert chunks(wire, width) == commands


@given(
    st.lists(st.lists(st.binary(max_size=40), min_size=1, max_size=6), max_size=8),
    st.integers(min_value=1, max_value=80),
)
def test_binary_roundtrip(parts: list[list[bytes]], width: int) -> None:
    commands = list(map(tuple, parts))
    assert chunks(b"".join(map(encode, commands)), width) == commands


@pytest.mark.parametrize(
    "wire",
    [
        b"PING\r\n",
        b"*0\r\n",
        b"*257\r\n",
        b"*1\r\n$-1\r\n",
        b"*1\r\n$1048577\r\n",
        b"*1\r\n$1\r\nz!?",
        b"*0000000001\r\n",
        b"*2\r\n+OK\r\n",
    ],
)
def test_reject(wire: bytes) -> None:
    with pytest.raises(ProtocolError):
        chunks(wire, 1)


def test_read_boundary_retains_only_the_incomplete_frame() -> None:
    parser = Parser()
    request = encode((b"SET", b"key", b"x" * (1 << 20)))
    for partial in (b"", b"\r", b"*1\r\n", b"*1\r\n$4\r\nPI"):
        parser.feed(request + b"\r\n" + partial)
        assert parser.pop() is not None
        assert parser.pop() is None
        assert parser.compact() == bool(partial)
        assert bytes(parser.buf) == partial
        if partial:
            wire = encode((b"PING",))
            parser.feed(b"\n" + wire if partial == b"\r" else wire[len(partial) :])
            assert parser.pop() == (b"PING",)
            assert parser.pop() is None
