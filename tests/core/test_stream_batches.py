import asyncio
from collections.abc import AsyncIterator
from contextlib import aclosing, asynccontextmanager
from datetime import datetime
from typing import Any
from unittest.mock import patch

import pytest

from aiochlite import AsyncChClient, ChArgumentError, ChProtocolError, ChServerError
from aiochlite.converters import rowbinary

_UINT8 = b"\x01\x01n\x05UInt8"
_STRING = b"\x01\x01s\x06String"


class Response:
    """Track reads and response lifetime independently of the parser."""

    def __init__(self, chunks: AsyncIterator[bytes]):
        self.chunks = chunks
        self.opened = False
        self.closed = False

    @asynccontextmanager
    async def stream(self, url, params, *, data):
        self.opened = True
        try:
            yield "Europe/Sofia", self.chunks
        finally:
            self.closed = True


async def _chunks(*parts: bytes) -> AsyncIterator[bytes]:
    for part in parts:
        yield part


@asynccontextmanager
async def _client(chunks: AsyncIterator[bytes], *, lazy: bool = False) -> AsyncIterator[tuple[AsyncChClient, Response]]:
    client = AsyncChClient(lazy_decode=lazy)
    response = Response(chunks)
    try:
        with patch.object(client._http_client, "stream", response.stream):
            yield client, response
    finally:
        await client.close()


@pytest.mark.parametrize("size", [0, -1, True, False, 1.5, "2", None])
async def test_batch_size_checked_before_io(size: Any):
    async with _client(_chunks()) as (client, response):
        with pytest.raises(ChArgumentError, match="batch_size"):
            await anext(client.stream_batches("SELECT 1", batch_size=size))
        assert not response.opened


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("length", [0, 1, 4, 5])
async def test_batches_across_single_byte_chunks(length: int, lazy: bool):
    body = _UINT8 + bytes(range(length))
    async with _client(_chunks(*(bytes([b]) for b in body)), lazy=lazy) as (client, response):
        batches = [batch async for batch in client.stream_batches("SELECT n", batch_size=2)]
        assert response.closed
    expected = list(range(length))
    assert [[r.n for r in batch] for batch in batches] == [expected[i : i + 2] for i in range(0, length, 2)]


async def test_default_size_splits_many_fixed_rows_in_one_chunk():
    async with _client(_chunks(_UINT8 + b"\x01" * 2048 + b"\x02")) as (client, _):
        batches = [batch async for batch in client.stream_batches("SELECT n")]
    assert [len(batch) for batch in batches] == [1024, 1024, 1]
    assert batches[-1][0].n == 2


@pytest.mark.parametrize("lazy", [False, True])
async def test_batches_keep_the_response_timezone(lazy: bool):
    body = b"\x01\x02dt\x08DateTime" + (1_734_170_400).to_bytes(4, "little")
    async with _client(_chunks(body), lazy=lazy) as (client, _):
        batches = [batch async for batch in client.stream_batches("SELECT dt")]
    assert batches[0][0].dt == datetime(2024, 12, 14, 12, 0)


@pytest.mark.parametrize(("lazy", "fallback"), [(False, False), (False, True), (True, False)])
async def test_string_batches_are_independent_across_all_splits(monkeypatch, lazy: bool, fallback: bool):
    if fallback:
        monkeypatch.setattr(rowbinary, "_compiled_row_decoder", lambda *_, **__: None)
    body = _STRING + b"\x01a\x02bb\x03ccc\x01d\x01e"
    for split in range(len(body) + 1):
        async with _client(_chunks(body[:split], body[split:]), lazy=lazy) as (client, _):
            batches = [batch async for batch in client.stream_batches("SELECT s", batch_size=2)]
        assert [[row.s for row in batch] for batch in batches] == [["a", "bb"], ["ccc", "d"], ["e"]]
        batches[0].clear()
        assert batches[1][0].s == "ccc"


async def test_decode_stops_at_requested_row_even_if_more_bytes_are_ready():
    async with _client(_chunks(_STRING + b"\x01a\x01b\x01\xff")) as (client, response):
        batches = client.stream_batches("SELECT s", batch_size=2)
        assert [row.s for row in await anext(batches)] == ["a", "b"]
        with pytest.raises(ChProtocolError, match="UTF-8"):
            await anext(batches)
        assert response.closed


async def test_lazy_invalid_value_fails_only_on_access_after_close():
    async with _client(_chunks(_STRING + b"\x01a\x01\xff"), lazy=True) as (client, _):
        batches = [batch async for batch in client.stream_batches("SELECT s")]
    assert batches[0][0].s == "a"
    with pytest.raises(ChProtocolError, match="UTF-8"):
        _ = batches[0][1].s


@pytest.mark.parametrize("lazy", [False, True])
async def test_truncation_drops_pending_rows(lazy: bool):
    async with _client(_chunks(_STRING + b"\x01a\x01b\x01c\x02d"), lazy=lazy) as (client, response):
        batches = client.stream_batches("SELECT s", batch_size=2)
        assert [row.s for row in await anext(batches)] == ["a", "b"]
        with pytest.raises(ChProtocolError, match="Unexpected end"):
            await anext(batches)
        assert response.closed


async def test_server_error_discards_unfinished_batch():
    async def chunks():
        yield _UINT8 + b"\x01\x02\x03"
        raise ChServerError("late failure", code=395)

    async with _client(chunks()) as (client, response):
        batches = client.stream_batches("SELECT n", batch_size=2)
        assert [row.n for row in await anext(batches)] == [1, 2]
        with pytest.raises(ChServerError, match="late failure") as error:
            await anext(batches)
        assert error.value.code == 395
        assert response.closed


async def test_no_read_ahead_while_consumer_pauses_or_closes():
    async def chunks():
        yield _UINT8 + b"\x01\x02"
        pytest.fail("read past a complete batch")

    async with _client(chunks()) as (client, response):
        async with aclosing(client.stream_batches("SELECT n", batch_size=2)) as batches:
            assert [row.n for row in await anext(batches)] == [1, 2]
            await asyncio.sleep(0)
            assert not response.closed
        assert response.closed


async def test_cancel_during_incomplete_batch_releases_response():
    started = asyncio.Event()

    async def chunks():
        yield _UINT8 + b"\x01"
        started.set()
        await asyncio.Event().wait()

    async with _client(chunks()) as (client, response):
        batches = client.stream_batches("SELECT n", batch_size=2)
        task = asyncio.create_task(anext(batches))
        await asyncio.wait_for(started.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert response.closed


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("header", [b"\x00", b"\x01\x01t\x07Tuple()", b"\x01\x01t\x07Nothing"])
async def test_zero_width_streams_stop_at_eof(header: bytes, lazy: bool):
    async with _client(_chunks(header, b""), lazy=lazy) as (client, response):
        async with aclosing(client.stream_batches("SELECT t", batch_size=2)) as batches:
            assert await anext(batches, None) is None
        assert response.closed
    async with _client(_chunks(header), lazy=lazy) as (client, _), aclosing(client.stream("SELECT t")) as rows:
        assert await anext(rows, None) is None


@pytest.mark.parametrize("lazy", [False, True])
async def test_zero_width_row_with_trailing_bytes_is_invalid(lazy: bool):
    async with _client(_chunks(b"\x01\x01t\x07Tuple()", b"x"), lazy=lazy) as (client, _):
        with pytest.raises(ChProtocolError):
            await anext(client.stream_batches("SELECT t", batch_size=1))


@pytest.mark.parametrize("method", ["stream", "stream_batches"])
async def test_consumer_value_error_is_not_a_protocol_error(method: str):
    async with _client(_chunks(_UINT8 + b"\x01")) as (client, response):
        stream = getattr(client, method)("SELECT n")
        await anext(stream)
        error = ValueError("consumer error")
        with pytest.raises(ValueError, match="consumer error") as caught:
            await stream.athrow(error)
        assert caught.value is error
        assert response.closed


@pytest.mark.parametrize(("ch_type", "body", "end"), [("UInt8", b"ab", 1), ("String", b"\x01a\x01b", 2)])
def test_decode_limit_is_effective_for_every_batch_decoder(ch_type: str, body: bytes, end: int):
    decode = rowbinary._batch_decoder([ch_type], None)
    assert decode is not None
    rows, pos = decode(body, 0, len(body), limit=1)
    assert len(rows) == 1
    assert pos == end
    assert len(decode(body, 0, len(body))[0]) == 2


@pytest.mark.parametrize("lazy", [False, True])
async def test_previous_batch_released_before_next_read(lazy: bool):
    import tracemalloc

    from tests.core.test_rowbinary import _encode_varuint

    size = 2**21
    waiting = asyncio.Event()
    release = asyncio.Event()

    async def chunks():
        yield _STRING + _encode_varuint(size) + b"x" * size + b"\x01b"
        waiting.set()
        await release.wait()
        yield b"\x01z"

    tracing = tracemalloc.is_tracing()
    if not tracing:
        tracemalloc.start()
    try:
        async with _client(chunks(), lazy=lazy) as (client, _):
            batches = client.stream_batches("SELECT s", batch_size=2)
            async with aclosing(batches):
                batch = await anext(batches)
                before = tracemalloc.get_traced_memory()[0]
                del batch
                async with asyncio.TaskGroup() as group:
                    task = group.create_task(anext(batches))
                    await asyncio.wait_for(waiting.wait(), timeout=2)
                    during = tracemalloc.get_traced_memory()[0]
                    release.set()
                assert task.result()[0].s == "z"
                assert before - during >= size // 2
    finally:
        if not tracing:
            tracemalloc.stop()
