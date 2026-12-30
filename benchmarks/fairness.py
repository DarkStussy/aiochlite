"""Measure one large query alongside short requests. Run with python -m benchmarks.fairness."""

import argparse
import asyncio
import csv
import gc
import platform
import resource
import sys
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from importlib.metadata import version
from itertools import product
from math import ceil, isfinite
from multiprocessing import get_context
from time import perf_counter
from typing import Final, NamedTuple

from aiohttp import ClientSession, TCPConnector

from aiochlite import AsyncChClient
from aiochlite.converters.rowbinary import _BinaryReader, _row_decoder
from aiochlite.core import ClientCoreOptions
from aiochlite.http_client import _CHUNK_SIZE, HttpClient
from benchmarks import fetch_rows as io_bench

SCHEMAS = {schema.label.split()[0]: schema for schema in io_bench.SCHEMAS}
METHODS = ("fetch_rows", "fetch", "stream", "cooperative")
COMPETITORS = ("aiochclient", "clickhouse-connect")
SMALL = "SELECT number AS id, toString(number) AS s FROM numbers(1)"
FORMAT: Final = "RowBinaryWithNamesAndTypes"
PROBE_SECONDS = 0.001
WINDOW = 16 * 1024


async def cooperative(data: bytes, budget: float) -> list:
    """Prototype for the three compiled, variable-width schemas only."""
    reader = _BinaryReader(data)
    columns = reader.read_varuint()
    for _ in range(columns):
        reader.read_string()
    types = [reader.read_string() for _ in range(columns)]
    decode = _row_decoder(types, None, as_tuple=True)
    if decode is None:
        raise ValueError(f"No compiled decoder for {types}")

    # The compiled decoder commits only complete rows. Keep its caches across windows.
    pos = reader.pos
    rows = []
    deadline = perf_counter() + budget
    while pos < len(data):
        batch, end = decode(data, pos, min(pos + WINDOW, len(data)))
        if end == pos:
            raise ValueError("Truncated row or row exceeds benchmark window")
        rows.extend(batch)
        pos = end
        if pos < len(data) and perf_counter() >= deadline:
            await asyncio.sleep(0)
            deadline = perf_counter() + budget
    return rows


class Replay(HttpClient):
    """Replace only the transport so the public methods run their normal decoders."""

    def __init__(self, payloads: dict[str, bytes]):
        self.payloads = payloads

    async def read(self, url, params, *, data):
        await asyncio.sleep(0)  # Simulate one pending response, including for small requests.
        return self.payloads[data], None

    @asynccontextmanager
    async def stream(self, url, params, *, data):
        body, timezone = await self.read(url, params, data=data)

        async def chunks():
            for offset in range(0, len(body), _CHUNK_SIZE):
                yield body[offset : offset + _CHUNK_SIZE]

        yield timezone, chunks()


class Result(NamedTuple):
    row_count: int
    finished: float
    first: float | None = None


type Request = Callable[[str], Awaitable[Result]]


def aiochlite_request(client: AsyncChClient, method: str, budget: float) -> Request:
    async def request(query: str) -> Result:
        if method == "stream":
            first = None
            count = 0
            async for _ in client.stream(query):
                if not count:
                    first = perf_counter()
                count += 1
            return Result(count, perf_counter(), first)
        if method == "cooperative":
            rows = await cooperative(await client.fetch_format(query, FORMAT), budget)
        elif method == "fetch":
            rows = await client.fetch(query)
        else:
            rows = await client.fetch_rows(query)
        return Result(len(rows), perf_counter())

    return request


@asynccontextmanager
async def requests(args, query: str) -> AsyncIterator[tuple[Request, str]]:
    auth = ClientCoreOptions(
        user=io_bench.CLICKHOUSE_USER, password=io_bench.CLICKHOUSE_PASSWORD, database=io_bench.CLICKHOUSE_DATABASE
    )
    url = io_bench._get_url()
    async with ClientSession(connector=TCPConnector(limit=args.pool, limit_per_host=args.pool)) as session:
        client = AsyncChClient(url, session=session, **auth)
        server = await client.fetchval("SELECT version()")
        if args.mode == "local":
            client._http_client = Replay(
                {f"{sql} FORMAT {FORMAT}": await client.fetch_format(sql, FORMAT) for sql in (query, SMALL)}
            )

        if args.method == "aiochclient":
            import aiochclient

            other = aiochclient.ChClient(session, url=url, **auth)

            async def fetch_records(sql):
                records = await other.fetch(sql)
                for record in records:
                    # First access converts all fields of this lazy record.
                    _ = record[0]
                return Result(len(records), perf_counter())

            yield fetch_records, server
        elif args.method == "clickhouse-connect":
            import clickhouse_connect

            connect = await clickhouse_connect.get_async_client(
                host=io_bench.CLICKHOUSE_HOST,
                port=io_bench.CLICKHOUSE_PORT,
                secure=url.startswith("https"),
                username=io_bench.CLICKHOUSE_USER,
                password=io_bench.CLICKHOUSE_PASSWORD,
                database=io_bench.CLICKHOUSE_DATABASE,
                connector_limit=args.pool,
                connector_limit_per_host=args.pool,
                compress=False,
            )

            async def fetch_results(sql):
                rows = (await connect.query(sql)).result_rows
                return Result(len(rows), perf_counter())

            try:
                yield fetch_results, server
            finally:
                await connect.close()
        else:
            yield aiochlite_request(client, args.method, args.budget_ms / 1000), server


@dataclass
class Samples:
    full: list[float] = field(default_factory=list)
    first: list[float] = field(default_factory=list)
    small: list[float] = field(default_factory=list)
    lag: list[float] = field(default_factory=list)


async def measure(request: Request, query: str, rows: int, concurrency: int, samples: Samples) -> None:
    loop = asyncio.get_running_loop()
    done = False

    async def small_queries():
        while not done:
            start = perf_counter()
            result = await request(SMALL)
            samples.small.append(result.finished - start)
            if result.row_count != 1:
                raise ValueError(f"Expected 1 small row, got {result.row_count}")

    def tick():
        nonlocal due, timer
        now = loop.time()
        samples.lag.append(max(0, now - due))
        due = now + PROBE_SECONDS
        timer = loop.call_at(due, tick)

    async with asyncio.TaskGroup() as group:
        for _ in range(concurrency - 1):
            group.create_task(small_queries())
        await asyncio.sleep(0)  # Put short requests in flight before starting the large one.
        due = loop.time() + PROBE_SECONDS
        timer = loop.call_at(due, tick)
        try:
            start = perf_counter()
            result = await request(query)
            samples.full.append(result.finished - start)
            if result.first is not None:
                samples.first.append(result.first - start)
            if result.row_count != rows:
                raise ValueError(f"Expected {rows} large rows, got {result.row_count}")
        finally:
            done = True
            timer.cancel()
            # A synchronous decode can span the whole round without letting tick run.
            if (late := loop.time() - due) >= 0:
                samples.lag.append(late)


def distribution(seconds: list[float]) -> list:
    if not seconds:
        return ["", "", ""]
    ordered = sorted(seconds)
    return [round(ordered[ceil(len(ordered) * p / 100) - 1] * 1000, 6) for p in (50, 95, 99)]


async def run(args) -> None:
    query = f"SELECT {SCHEMAS[args.schema].generate} FROM numbers({args.rows})"
    samples = Samples()
    async with requests(args, query) as (request, server):
        for i in range(-args.warmup, args.rounds):
            gc.collect()
            gc.disable()
            try:
                await measure(request, query, args.rows, args.concurrency, samples if i >= 0 else Samples())
            finally:
                gc.enable()

    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1024**2 if sys.platform == "darwin" else 1024)
    package = args.method if args.method in COMPETITORS else "aiochlite"
    csv.writer(sys.stdout, lineterminator="\n").writerow(
        [
            args.mode,
            args.schema,
            args.method,
            args.concurrency,
            args.rows,
            args.warmup,
            args.rounds,
            args.budget_ms if args.method == "cooperative" else "",
            args.pool if args.mode == "http" else "",
            platform.python_version(),
            server,
            version("aiohttp"),
            version(package),
            round(args.rows * args.rounds / sum(samples.full)),
            round(rss, 2),
            *distribution(samples.full),
            *distribution(samples.first),
            len(samples.small),
            *distribution(samples.small),
            len(samples.lag),
            *distribution(samples.lag),
            round(max(samples.lag) * 1000, 6) if samples.lag else "",
        ]
    )


def worker(args):
    asyncio.run(run(args))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--modes", nargs="+", choices=("http", "local"), default=["http", "local"])
    parser.add_argument("--schemas", nargs="+", choices=SCHEMAS, default=list(SCHEMAS))
    parser.add_argument("--methods", nargs="+", choices=METHODS + COMPETITORS, default=METHODS)
    parser.add_argument("--concurrencies", nargs="+", type=int, default=[1, 10, 50, 100])
    parser.add_argument("--rows", type=int, default=io_bench.BENCH_ROWS)
    parser.add_argument("--warmup", type=int, default=io_bench.BENCH_WARMUP)
    parser.add_argument("--rounds", type=int, default=io_bench.BENCH_ROUNDS)
    parser.add_argument("--pool", type=int, default=100)
    parser.add_argument("--budget-ms", type=float, default=1.0)
    args = parser.parse_args()
    if min(*args.concurrencies, args.rows, args.rounds, args.pool, args.budget_ms) <= 0 or args.warmup < 0:
        parser.error("Expected positive values (warmup may be zero)")
    if not isfinite(args.budget_ms):
        parser.error("Expected a finite time budget")
    if set(args.modes) == {"local"} and not set(args.methods).intersection(METHODS):
        parser.error("Competitors require HTTP")

    header = (
        "mode schema method concurrency rows warmup rounds budget_ms pool python server aiohttp client_version "
        "rows_s peak_mib full_p50_ms full_p95_ms full_p99_ms first_p50_ms first_p95_ms first_p99_ms "
        "small_n small_p50_ms small_p95_ms small_p99_ms lag_n lag_p50_ms lag_p95_ms lag_p99_ms lag_max_ms"
    )
    csv.writer(sys.stdout, lineterminator="\n").writerow(header.split())
    cases = product(args.modes, args.schemas, args.concurrencies, args.methods)
    for args.mode, args.schema, args.concurrency, args.method in cases:
        if args.mode == "local" and args.method in COMPETITORS:
            continue
        process = get_context("spawn").Process(target=worker, args=(args,))
        process.start()
        process.join()
        if process.exitcode:
            raise SystemExit(f"Failed: {args.mode} {args.schema} {args.method} concurrency={args.concurrency}")


if __name__ == "__main__":
    main()
