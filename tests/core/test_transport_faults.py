import asyncio
from typing import Any, AsyncIterator, Awaitable, Callable

import pytest
from aiohttp import ClientSession, ClientTimeout

from aiochlite import AsyncChClient, ChServerError, ChTransportError

# RowBinaryWithNamesAndTypes: one `UInt8` column named `n`, then two rows.
_BODY = b"\x01" + b"\x01n" + b"\x05UInt8" + b"\x01\x02"

Handler = Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]


async def _read_request(reader: asyncio.StreamReader):
    """Take the request headers off the socket so the client is not left writing into a full buffer."""
    await reader.readuntil(b"\r\n\r\n")


async def _cut_mid_body(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    """Promise more than is sent, then hang up: a response truncated on the wire."""
    await _read_request(reader)
    writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 4096\r\n\r\n" + _BODY)
    await writer.drain()


async def _hang_up(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    """Close before answering at all."""
    await _read_request(reader)


async def _never_answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    """Read the request and go quiet, leaving the client to hit its own timeout."""
    await _read_request(reader)
    await asyncio.Event().wait()


@pytest.fixture
async def faulty_client() -> AsyncIterator[Callable[..., Awaitable[AsyncChClient]]]:
    """Hand out clients pointed at a local server that misbehaves in a chosen way."""
    servers: list[asyncio.Server] = []
    sessions: list[ClientSession] = []
    handlers: set[asyncio.Task[None]] = set()

    def _tracked(handler: Handler) -> Handler:
        """Keep hold of the handler task: waiting for one to end on its own can wait forever."""

        async def _run(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            task = asyncio.current_task()
            if task is not None:
                handlers.add(task)
            try:
                await handler(reader, writer)
            finally:
                writer.close()

        return _run

    async def _make(handler: Handler, total: float | None = None) -> AsyncChClient:
        server = await asyncio.start_server(_tracked(handler), "127.0.0.1", 0)
        servers.append(server)
        session = ClientSession(timeout=ClientTimeout(total=total))
        sessions.append(session)
        port: Any = server.sockets[0].getsockname()[1]
        return AsyncChClient(f"http://127.0.0.1:{port}", session=session)

    try:
        yield _make
    finally:
        for session in sessions:
            await session.close()
        for task in handlers:
            task.cancel()
        for server in servers:
            server.close()
            await server.wait_closed()


async def test_truncated_body_is_a_transport_error(faulty_client: Callable[..., Awaitable[AsyncChClient]]):
    """A short read must not pass for a complete result."""
    client = await faulty_client(_cut_mid_body)

    with pytest.raises(ChTransportError):
        await client.fetch("SELECT n FROM t")


async def test_truncated_stream_is_a_transport_error(faulty_client: Callable[..., Awaitable[AsyncChClient]]):
    """Rows already handed over do not turn a cut-off stream into a success."""
    client = await faulty_client(_cut_mid_body)
    seen: list[Any] = []

    async def consume():
        async for row in client.stream("SELECT n FROM t"):
            # One by one: a comprehension would drop whatever arrived before the failure.
            seen.append(row["n"])  # noqa: PERF401

    with pytest.raises(ChTransportError):
        await consume()

    assert seen == [1, 2]


async def test_disconnect_before_the_response_is_a_transport_error(
    faulty_client: Callable[..., Awaitable[AsyncChClient]],
):
    client = await faulty_client(_hang_up)

    with pytest.raises(ChTransportError):
        await client.fetch("SELECT n FROM t")


async def test_timeout_is_a_transport_error(faulty_client: Callable[..., Awaitable[AsyncChClient]]):
    client = await faulty_client(_never_answer, 0.2)

    with pytest.raises(ChTransportError):
        await client.fetch("SELECT n FROM t")


async def _read_until_disconnect(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
    await reader.read()


async def _blocked_source(started: asyncio.Event, closed: asyncio.Event) -> AsyncIterator[bytes]:
    try:
        yield b"first\n"
        started.set()
        await asyncio.Event().wait()
    finally:
        closed.set()


async def test_insert_format_closes_blocked_source_on_cancellation(
    faulty_client: Callable[..., Awaitable[AsyncChClient]],
):
    started = asyncio.Event()
    closed = asyncio.Event()

    client = await faulty_client(_read_until_disconnect)
    async with asyncio.timeout(5):
        upload = asyncio.create_task(client.insert_format("t", _blocked_source(started, closed), "CSV"))
        await started.wait()
        upload.cancel()
        with pytest.raises(asyncio.CancelledError):
            await upload
        assert closed.is_set()


async def test_insert_format_preserves_source_exception(faulty_client: Callable[..., Awaitable[AsyncChClient]]):
    failure = OSError("source failed")

    async def source() -> AsyncIterator[bytes]:
        yield b"1\n"
        raise failure

    client = await faulty_client(_read_until_disconnect, total=5)
    with pytest.raises(OSError, match="source failed") as exc:
        await client.insert_format("t", source(), "CSV")
    assert exc.value is failure


async def test_insert_format_propagates_close_failure_after_eof(faulty_client: Callable[..., Awaitable[AsyncChClient]]):
    failure = OSError("close failed")

    class Source(asyncio.StreamReader):
        async def aclose(self):
            assert self.at_eof()
            raise failure

    source = Source()
    source.feed_data(b"1\n")
    source.feed_eof()
    client = await faulty_client(_read_until_disconnect, total=5)
    with pytest.raises(OSError, match="close failed") as exc:
        await client.insert_format("t", source, "CSV")
    assert exc.value is failure


async def test_insert_format_reports_late_error(faulty_client: Callable[..., Awaitable[AsyncChClient]]):
    async def reject(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        await _read_request(reader)
        await reader.readuntil(b"\r\n0\r\n\r\n")
        writer.write(
            b"HTTP/1.1 200 OK\r\nX-ClickHouse-Exception-Tag: tag\r\nConnection: close\r\n\r\n"
            b"\r\n__exception__\r\ntag\r\nCode: 27. Invalid data\n22 tag\r\n__exception__\r\n"
        )
        await writer.drain()

    client = await faulty_client(reject, total=5)
    with pytest.raises(ChServerError, match="Invalid data") as exc:
        await client.insert_format("t", b"1\n", "CSV")
    assert exc.value.code == 27


async def test_insert_format_rejects_success_before_upload_finishes(
    faulty_client: Callable[..., Awaitable[AsyncChClient]],
):
    waiting = asyncio.Event()
    closed = asyncio.Event()

    async def respond_early(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        await _read_request(reader)
        await waiting.wait()
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        await writer.drain()

    client = await faulty_client(respond_early, total=5)
    with pytest.raises(ChTransportError, match="upload"):
        await client.insert_format("t", _blocked_source(waiting, closed), "CSV")
    assert closed.is_set()


@pytest.mark.parametrize("delayed", [False, True])
async def test_insert_format_propagates_source_cancellation(
    faulty_client: Callable[..., Awaitable[AsyncChClient]], delayed: bool
):
    async def source() -> AsyncIterator[bytes]:
        yield b"first\n"
        if delayed:
            await asyncio.sleep(0)
        raise asyncio.CancelledError("source cancelled")

    client = await faulty_client(_read_until_disconnect, total=5)
    with pytest.raises(asyncio.CancelledError, match="source cancelled"):
        await client.insert_format("t", source(), "CSV")
