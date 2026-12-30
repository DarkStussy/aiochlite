import asyncio
from contextlib import asynccontextmanager
from itertools import chain
from typing import Any, AsyncIterable, AsyncIterator, Callable, Iterable, Iterator

from aiochlite.converters import to_json
from aiochlite.exceptions import ChTransportError, _SourceError

# Bounds how much of an insert is held in memory at once. A single row above the limit is still
# sent whole, so it is a batching threshold rather than a hard cap.
_BATCH_BYTES = 256 * 1024

InsertRow = dict[str, Any] | tuple[Any, ...]
InsertData = Iterable[InsertRow] | AsyncIterable[InsertRow]


async def take_first_row(data: InsertData) -> tuple[InsertRow, Iterator[InsertRow] | AsyncIterator[InsertRow]] | None:
    """Pull one row to pick the format by. Returns None when there is nothing to insert."""
    if isinstance(data, AsyncIterable):
        rest = aiter(data)
        try:
            return await anext(rest), rest
        except StopAsyncIteration:
            return None

    rows = iter(data)
    for first in rows:
        return first, rows

    return None


def _to_json_row(row: InsertRow) -> str:
    """`JSONCompactEachRow` takes each row as a JSON array."""
    return to_json(list(row))


def serialize_rows(
    first: InsertRow,
    rest: Iterator[InsertRow] | AsyncIterator[InsertRow],
) -> tuple[str, Iterable[str] | AsyncIterable[str]]:
    """Pick the format from the row already taken, then put it back in front of the others."""
    format_name: str
    serialize: Callable[[InsertRow], str]
    if isinstance(first, dict):
        format_name, serialize = "JSONEachRow", to_json
    else:
        format_name, serialize = "JSONCompactEachRow", _to_json_row

    if isinstance(rest, AsyncIterator):
        return format_name, _serialize_async(serialize, first, rest)

    return format_name, map(serialize, chain((first,), rest))


async def _serialize_async(
    serialize: Callable[[InsertRow], str],
    first: InsertRow,
    rest: AsyncIterator[InsertRow],
) -> AsyncIterator[str]:
    yield serialize(first)
    async for row in rest:
        yield serialize(row)


async def build_insert_body(statement: str, rows: Iterable[str] | AsyncIterable[str]) -> AsyncIterator[bytes]:
    """Stream an insert payload in batches; rows are serialized as the request is sent."""
    yield statement.encode()

    batch: list[bytes] = []
    size = 0

    # Two loops rather than one over an async wrapper: wrapping doubles the cost of this step for
    # the common case, a list of rows already in memory.
    try:
        if isinstance(rows, AsyncIterable):
            async for row in rows:
                # Encoded upfront: the threshold is in bytes, and one character is not one byte.
                encoded = row.encode("utf-8", "surrogateescape")
                batch.append(encoded)
                size += len(encoded) + 1
                if size >= _BATCH_BYTES:
                    yield b"\n".join(batch) + b"\n"
                    batch.clear()
                    size = 0
        else:
            for row in rows:
                encoded = row.encode("utf-8", "surrogateescape")
                batch.append(encoded)
                size += len(encoded) + 1
                if size >= _BATCH_BYTES:
                    yield b"\n".join(batch) + b"\n"
                    batch.clear()
                    size = 0
    except Exception as error:
        raise _SourceError(error) from error

    if batch:
        yield b"\n".join(batch) + b"\n"


class _FormatStream:
    """Pass one chunk at a time between the source task and aiohttp's writer."""

    def __init__(self) -> None:
        # Reserve a second slot for a terminal error if the source is cancelled
        # while its last chunk is still waiting for the writer.
        self._chunks: asyncio.Queue[bytes | BaseException | None] = asyncio.Queue(maxsize=2)
        self._resume = asyncio.Event()
        self.complete = False
        self.stopping = False

    async def read(self, data: AsyncIterable[bytes]) -> None:
        """Keep the iterator in one task, from the first read through aclose()."""
        failure: BaseException | None = None
        source = None
        try:
            source = aiter(data)
            while True:
                try:
                    chunk = await anext(source)
                except StopAsyncIteration:
                    break
                # A source can catch cancellation and yield a final chunk when
                # there is no writer left to signal resume.
                if self.stopping:
                    break
                if not isinstance(chunk, bytes):
                    failure = TypeError("insert_format() expects bytes chunks.")
                    break
                if chunk:
                    self._chunks.put_nowait(chunk)
                    await self._resume.wait()
                    self._resume.clear()
                else:
                    # Even a run of empty chunks must remain cancellable.
                    await asyncio.sleep(0)
        except BaseException as error:
            failure = error

        # Do not interrupt aclose() if the upload is cancelled during cleanup.
        self.stopping = True
        try:
            if close := getattr(source, "aclose", None):
                await close()
        except BaseException as error:
            if failure is None:
                failure = error

        # Every exit must wake the consumer, including grouped cancellations.
        self._chunks.put_nowait(failure)

    async def first(self) -> bytes | None:
        chunk = await self._chunks.get()
        if isinstance(chunk, BaseException):
            raise chunk
        return chunk

    async def body(self, statement: str, chunk: bytes, *, streaming: bool) -> AsyncIterator[bytes]:
        yield statement.encode()
        while True:
            for start in range(0, len(chunk), _BATCH_BYTES):
                yield chunk[start : start + _BATCH_BYTES]
            if not streaming:
                break
            self._resume.set()
            item = await self._chunks.get()
            if item is None:
                break
            if isinstance(item, BaseException):
                # Even a CancelledError from the source must cross aiohttp as a
                # regular exception, distinct from cancellation of its writer.
                raise _SourceError(item) from item
            chunk = item
        self.complete = True


@asynccontextmanager
async def build_format_body(
    statement: str, data: bytes | AsyncIterable[bytes]
) -> AsyncIterator[AsyncIterator[bytes] | None]:
    stream = _FormatStream()
    first: bytes | None
    reader = None
    try:
        if isinstance(data, bytes):
            first = data
        else:
            reader = asyncio.create_task(stream.read(data))
            first = await stream.first()
        if not first:
            yield None
            return

        body = stream.body(statement, first, streaming=reader is not None)
        del first
        yield body
        # A server can send HTTP 200 while aiohttp is still writing the request.
        if not stream.complete:
            raise ChTransportError("Server responded before the insert upload finished.")
    finally:
        if reader is not None:
            if not stream.stopping:
                stream.stopping = True
                reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)
