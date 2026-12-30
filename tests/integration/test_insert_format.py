import asyncio
from collections.abc import AsyncIterator

import pytest
from aiohttp import ClientSession, ClientTimeout, TCPConnector, TraceConfig, TraceRequestChunkSentParams

from aiochlite import AsyncChClient, ChServerError, ChTransportError, ExportFormat

from ._types import ChConfig, TableFactory

pytestmark = [pytest.mark.asyncio, pytest.mark.clickhouse]


@pytest.mark.parametrize("format_name", ["Parquet", "CSVWithNames", "Native"])
async def test_insert_format_round_trip(ch_client: AsyncChClient, make_table: TableFactory, format_name: ExportFormat):
    table = await make_table(id="UInt64", name="String")
    query = "SELECT number AS id, concat('a,β', toString(number)) AS name FROM numbers(2)"
    payload = await ch_client.fetch_format(query, format_name)

    async def split() -> AsyncIterator[bytes]:
        yield b""
        for byte in payload:
            yield bytes([byte])
        yield b""

    await ch_client.insert_format(table, payload, format_name)
    await ch_client.insert_format(table, split(), format_name)

    assert await ch_client.fetch_rows(f"SELECT * FROM {table} ORDER BY id") == [(0, "a,β0")] * 2 + [(1, "a,β1")] * 2


async def test_insert_format_columns_and_settings(ch_client: AsyncChClient, make_table: TableFactory):
    table = await make_table(id="UInt64", **{"`a b`": "String"})
    await ch_client.insert_format(
        table,
        b"name|42\n",
        "CSV",
        database=await ch_client.fetchval("SELECT currentDatabase()"),
        column_names=["a b", "id"],
        settings={"format_csv_delimiter": "|", "param__table": "wrong_table"},
    )
    assert await ch_client.fetch_rows(f"SELECT * FROM {table}") == [(42, "name")]


async def test_insert_input_only_format(ch_client: AsyncChClient, make_table: TableFactory):
    table = await make_table(line="String")
    await ch_client.insert_format(table, b"a\tb\nc\n", "LineAsString")
    assert await ch_client.fetch_rows(f"SELECT * FROM {table} ORDER BY line") == [("a\tb",), ("c",)]


async def test_insert_format_server_error(ch_client: AsyncChClient, make_table: TableFactory):
    table = await make_table(id="UInt64")
    with pytest.raises(ChServerError):
        await ch_client.insert_format(table, b"wrong\n", "CSV")


async def test_pipe_native_with_one_connection_per_client(clickhouse_config: ChConfig, make_table: TableFactory):
    table = await make_table(id="UInt64")
    async with (
        asyncio.timeout(10),
        ClientSession(connector=TCPConnector(limit=1)) as reads,
        ClientSession(connector=TCPConnector(limit=1)) as writes,
    ):
        source = AsyncChClient(**clickhouse_config, session=reads)
        destination = AsyncChClient(**clickhouse_config, session=writes)
        chunks = source.stream_format("SELECT number AS id FROM numbers(500000)", "Native")
        await destination.insert_format(table, chunks, "Native")
        assert await source.ping()
        assert await destination.fetch_rows(f"SELECT count(), sum(id) FROM {table}") == [(500000, 124999750000)]


async def test_pipe_releases_shared_slot_after_timeout(clickhouse_config: ChConfig, make_table: TableFactory):
    table = await make_table(id="UInt64")
    async with ClientSession(connector=TCPConnector(limit=1), timeout=ClientTimeout(connect=0.5)) as session:
        client = AsyncChClient(**clickhouse_config, session=session)
        chunks = client.stream_format("SELECT number AS id FROM numbers(10000000)", "Native")
        with pytest.raises(ChTransportError):
            await client.insert_format(table, chunks, "Native")
        assert await client.ping(raise_on_error=True)


async def test_pipe_reports_late_source_failure(ch_client: AsyncChClient, make_table: TableFactory):
    table = await make_table(id="UInt64", payload="String", bad="UInt8")
    query = """
        SELECT number AS id, repeat('x', 500) AS payload, throwIf(number = 5000) AS bad
        FROM numbers(10000) SETTINGS max_block_size = 100
    """
    # ClickHouse can truncate the Native response instead of sending a tagged exception.
    with pytest.raises((ChTransportError, ChServerError)) as exc:
        await ch_client.insert_format(table, ch_client.stream_format(query, "Native"), "Native")
    if isinstance(exc.value, ChServerError):
        assert "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO" in str(exc.value)
    assert await ch_client.ping(raise_on_error=True)


async def test_cancel_active_copy_releases_both_connections(clickhouse_config: ChConfig, make_table: TableFactory):
    table = await make_table(id="UInt64")
    sending = asyncio.Event()
    trace = TraceConfig()

    async def pause_upload(session: ClientSession, context: object, params: TraceRequestChunkSentParams):
        if not sending.is_set() and params.chunk and not params.chunk.startswith(b"INSERT"):
            sending.set()
            await asyncio.Event().wait()

    trace.on_request_chunk_sent.append(pause_upload)
    async with (
        asyncio.timeout(10),
        ClientSession(connector=TCPConnector(limit=1)) as reads,
        ClientSession(connector=TCPConnector(limit=1), trace_configs=[trace]) as writes,
    ):
        source = AsyncChClient(**clickhouse_config, session=reads)
        destination = AsyncChClient(**clickhouse_config, session=writes)
        chunks = source.stream_format("SELECT number AS id FROM numbers(10000000)", "Native")
        async with asyncio.TaskGroup() as tasks:
            upload = tasks.create_task(destination.insert_format(table, chunks, "Native"))
            await sending.wait()
            upload.cancel()
        assert upload.cancelled()
        assert await source.ping(raise_on_error=True)
        assert await destination.ping(raise_on_error=True)
