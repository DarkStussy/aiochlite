import asyncio
import tracemalloc
from collections.abc import AsyncIterator
from contextvars import ContextVar
from unittest.mock import AsyncMock

import pytest
from aiohttp import ClientSession

from aiochlite import AsyncChClient, ChArgumentError, ChServerError
from aiochlite.core.insert_data import _BATCH_BYTES, build_format_body


@pytest.fixture
async def client() -> AsyncIterator[AsyncChClient]:
    async with ClientSession() as session:
        yield AsyncChClient(session=session)


@pytest.mark.parametrize("name", ["", " CSV", "CSV\n", "CSV SETTINGS x=1", "CSV; SELECT 1", "CSV--", "9CSV"])
async def test_bad_format_rejected_before_reading_source(client: AsyncChClient, name: str):
    async def source() -> AsyncIterator[bytes]:
        raise AssertionError("source consumed")
        yield b""  # pragma: no cover

    with pytest.raises(ChArgumentError, match="format name"):
        await client.insert_format("t", source(), name)


async def test_empty_input_skips_request(client: AsyncChClient, monkeypatch: pytest.MonkeyPatch):
    async def empty() -> AsyncIterator[bytes]:
        yield b""
        yield b""

    post = AsyncMock()
    monkeypatch.setattr(client._http_client, "post", post)
    await client.insert_format("t", b"", "Native")
    await client.insert_format("t", empty(), "Native")
    post.assert_not_awaited()


async def test_raw_body_preserves_every_byte():
    data = b"\n\t\x00" + bytes(range(256)) * 3000
    async with build_format_body("INSERT\n", data) as body:
        assert body is not None
        assert await anext(body) == b"INSERT\n"
        chunks = [chunk async for chunk in body]
        assert max(map(len, chunks)) <= _BATCH_BYTES
        assert b"".join(chunks) == data


async def test_stream_is_pulled_one_chunk_at_a_time():
    produced = 0

    async def source() -> AsyncIterator[bytes]:
        nonlocal produced
        for _ in range(3):
            produced += 1
            yield b"x"

    async with build_format_body("INSERT\n", source()) as body:
        assert body is not None
        assert produced == 1
        assert await anext(body) == b"INSERT\n"
        for consumed in range(1, 4):
            assert await anext(body) == b"x"
            assert produced == consumed
        assert await anext(body, None) is None


async def test_rejects_non_byte_chunks(client: AsyncChClient):
    async def source() -> AsyncIterator[bytes]:
        yield "not bytes"  # type: ignore[misc]

    with pytest.raises(TypeError, match="bytes"):
        await client.insert_format("t", source(), "CSV")


async def test_stream_keeps_source_context_and_task():
    marker = ContextVar("marker", default="caller")
    owner = asyncio.current_task()

    async def source() -> AsyncIterator[bytes]:
        task = asyncio.current_task()
        token = marker.set("source")
        try:
            yield b"one"
            assert asyncio.current_task() is task
            yield b"two"
        finally:
            marker.reset(token)

    async def write(body: AsyncIterator[bytes]):
        assert asyncio.current_task() is not owner
        return [chunk async for chunk in body]

    async with build_format_body("INSERT\n", source()) as body:
        assert body is not None
        assert await asyncio.create_task(write(body)) == [b"INSERT\n", b"one", b"two"]
    assert marker.get() == "caller"


async def test_close_failure_does_not_replace_server_error():
    closed = asyncio.Event()

    async def source() -> AsyncIterator[bytes]:
        try:
            yield b"first"
        finally:
            closed.set()
            raise RuntimeError("close failed")

    with pytest.raises(ChServerError, match="rejected"):
        async with build_format_body("INSERT\n", source()):
            raise ChServerError("rejected")
    assert closed.is_set()


async def test_upload_does_not_retain_earlier_chunks():
    count = 256

    async def source() -> AsyncIterator[bytes]:
        for _ in range(count):
            yield b"x" * _BATCH_BYTES

    tracing = tracemalloc.is_tracing()
    if not tracing:
        tracemalloc.start()
    try:
        baseline = tracemalloc.get_traced_memory()[0]
        async with build_format_body("INSERT\n", source()) as body:
            assert body is not None
            await anext(body)
            total = 0
            async for chunk in body:
                total += len(chunk)
                assert tracemalloc.get_traced_memory()[0] - baseline < 8 * 1024 * 1024
            assert total == count * _BATCH_BYTES
    finally:
        if not tracing:
            tracemalloc.stop()


async def test_cancel_during_first_read_discards_a_final_chunk(client: AsyncChClient):
    started = asyncio.Event()
    closed = asyncio.Event()

    async def source() -> AsyncIterator[bytes]:
        try:
            started.set()
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            yield b"final"
        finally:
            closed.set()

    upload = asyncio.create_task(client.insert_format("t", source(), "CSV"))
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        upload.cancel()
        done, _ = await asyncio.wait({upload}, timeout=2)
        assert upload in done
        assert upload.cancelled()
        assert closed.is_set()
    finally:
        upload.cancel()
        await asyncio.gather(upload, return_exceptions=True)


async def test_stream_reader_without_aclose():
    source = asyncio.StreamReader()
    source.feed_data(b"first\nsecond")
    source.feed_eof()

    async with build_format_body("INSERT\n", source) as body:
        assert body is not None
        assert b"".join([chunk async for chunk in body]) == b"INSERT\nfirst\nsecond"
    assert source.at_eof()


async def test_single_pass_source_is_opened_and_closed_once():
    class Source:
        def __init__(self) -> None:
            self.opened = False
            self.closed = False
            self.data = iter([b"first", b"second"])

        def __aiter__(self):
            if self.opened:
                raise RuntimeError("source reopened")
            self.opened = True
            return self

        async def __anext__(self) -> bytes:
            try:
                return next(self.data)
            except StopIteration:
                raise StopAsyncIteration from None

        async def aclose(self):
            assert not self.closed
            self.closed = True

    source = Source()
    async with build_format_body("INSERT\n", source) as body:
        assert body is not None
        assert await anext(body) == b"INSERT\n"
        assert await anext(body) == b"first"
        assert await anext(body) == b"second"
        assert await anext(body, None) is None
    assert source.closed


async def test_cancellation_waits_for_close_already_in_progress(client: AsyncChClient):
    closing = asyncio.Event()
    release = asyncio.Event()
    closed = asyncio.Event()

    class Empty:
        def __aiter__(self):
            return self

        async def __anext__(self) -> bytes:
            raise StopAsyncIteration

        async def aclose(self):
            closing.set()
            await release.wait()
            closed.set()

    async with asyncio.timeout(2), asyncio.TaskGroup() as tasks:
        upload = tasks.create_task(client.insert_format("t", Empty(), "CSV"))
        await closing.wait()
        upload.cancel()
        release.set()
    assert upload.cancelled()
    assert closed.is_set()


async def test_grouped_source_failure_reaches_caller_before_upload(client: AsyncChClient):
    error = BaseExceptionGroup("source failed", [asyncio.CancelledError(), ValueError("invalid input")])

    async def source() -> AsyncIterator[bytes]:
        raise error
        yield b""  # pragma: no cover

    with pytest.raises(BaseExceptionGroup, match="source failed") as exc:
        await asyncio.wait_for(client.insert_format("t", source(), "CSV"), timeout=2)
    assert exc.value is error
