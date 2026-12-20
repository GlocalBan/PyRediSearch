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
        assert bytes(parser.buf) == partial.split(b"\r\n")[-1]
        if partial:
            wire = encode((b"PING",))
            parser.feed(b"\n" + wire if partial == b"\r" else wire[len(partial) :])
            assert parser.pop() == (b"PING",)
            assert parser.pop() is None


def test_release_decoded_bulk_without_losing_pending_request() -> None:
    parser = Parser()
    large = b"x" * (1 << 20)
    parser.feed(b"*2\r\n$1048576\r\n" + large + b"\r\n")
    assert parser.pop() is None
    assert parser.compact() and parser.compact()
    assert len(parser.buf) == 0
    parser.feed(b"$4\r\nGE")
    assert parser.pop() is None and parser.compact()
    assert parser.buf == b"GE"
    parser.feed(b"T!\r\n" + encode((b"PING",)))
    assert parser.pop() == (large, b"GET!")
    assert parser.pop() == (b"PING",)
    assert not parser.compact()


def test_compacting_mid_frame_preserves_exact_limit() -> None:
    parser = Parser()
    first = b"x" * (1 << 20)
    prefix = b"*2\r\n$1048576\r\n" + first + b"\r\n"
    for extra in (0, 1):
        parser.feed(encode((b"PING",)) + prefix)
        assert parser.pop() == (b"PING",)
        assert parser.pop() is None and parser.compact()
        length = (2 << 20) - len(prefix) - len(b"$1048576\r\n\r\n") + extra
        parser.feed(b"$%d\r\n" % length)
        if extra:
            with pytest.raises(ProtocolError):
                parser.pop()
        else:
            assert parser.pop() is None and parser.compact()
            parser.feed(b"y" * length + b"\r\n")
            assert parser.pop() == (first, b"y" * length)
            assert not parser.compact()


@pytest.mark.parametrize("width", [0, 1, 65535, 65536, 65537, 262144])
def test_segmented_bulk_arrays_match_contiguous_encoding(width: int) -> None:
    from pyredisearch.protocol import resp

    body = b"x" * width
    values = [None, body, b"", body]
    result = resp.transaction_reply(
        [
            resp.bulk_reply(body),
            resp.bulk_array(values, width * 2),
            resp.OK,
        ]
    )
    expected = resp.array([resp.bulk(body), resp.array(map(resp.bulk, values)), resp.OK])
    if isinstance(result, bytes):
        assert result == expected
    else:
        blocks = list(resp.chunks(result))
        assert max(map(len, blocks)) <= resp.WRITE_CHUNK
        assert b"".join(blocks) == expected
        if width >= resp.WRITE_CHUNK:
            assert any(isinstance(block, memoryview) and block.obj is body for block in blocks)


@pytest.mark.parametrize("size", [0, 9, 10, 255, 256, 257])
def test_short_headers_and_bulk_boundary_at_every_split(size: int) -> None:
    commands = [(b"ECHO", bytes(i % 256 for i in range(size))), (b"PING",)]
    wire = b"".join(map(encode, commands))
    for split in range(1, len(wire)):
        parser = Parser()
        parsed = []
        for block in (wire[:split], wire[split:]):
            parser.feed(block)
            while (request := parser.pop()) is not None:
                parsed.append(request)
            parser.compact()
        assert parsed == commands


@pytest.mark.parametrize("digit", [b"/", b":", b" ", b"\xff"])
def test_single_digit_header_rejects_non_decimal_bytes(digit: bytes) -> None:
    for prefix in (b"*", b"*1\r\n$"):
        wire = prefix + digit + b"\r\n"
        for width in (1, len(wire)):
            with pytest.raises(ProtocolError):
                chunks(wire, width)


def test_complete_read_reuses_immutable_chunk_until_compaction() -> None:
    parser = Parser()
    wire = encode((b"GET", b"k")) * 16
    parser.feed(wire)
    assert parser.buf is wire
    assert [parser.pop() for _ in range(16)] == [(b"GET", b"k")] * 16
    assert not parser.compact()
    assert not parser.buf


def test_fragmented_bulk_switches_to_growable_buffer_once() -> None:
    parser = Parser()
    parser.feed(b"*1\r\n$4096\r\na")
    assert parser.pop() is None
    parser.feed(b"a")
    buffer = parser.buf
    for _ in range(4094):
        assert parser.pop() is None
        parser.feed(b"a")
        assert parser.buf is buffer
    parser.feed(b"\r\n")
    assert parser.pop() == (b"a" * 4096,)


@pytest.mark.parametrize(
    "wire",
    [
        b"*x",
        b"*\r",
        b"*0000000001",
        b"*257",
        b"*0\r",
        b"*000000000",
        b"*1\r\n$-",
        b"*1\r\n$1048577",
        b"*1\r\n$0\r\n!",
        b"*1\r\n$1\r\nx!",
    ],
)
def test_impossible_prefix_fails_without_waiting_for_more_bytes(wire: bytes) -> None:
    for width in (1, len(wire)):
        with pytest.raises(ProtocolError):
            chunks(wire, width)


def test_maximum_width_headers_split_before_crlf() -> None:
    wire = b"*000000002\r\n$000000004\r\nECHO\r\n$000000000\r\n\r\n"
    for width in range(1, len(wire) + 1):
        assert chunks(wire, width) == [(b"ECHO", b"")]
