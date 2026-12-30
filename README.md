<p align="center"><img src="https://raw.githubusercontent.com/darkstussy/aiochlite/main/docs/static/aiochlite.png" alt="aiochlite" width="360"></p>

<p align="center">
  <a href="https://aiochlite.readthedocs.io/en/latest/installation.html"><img alt="Python 3.12+" src="https://img.shields.io/badge/Python-3.12%2B-624BD3?style=flat-square&amp;logo=python&amp;logoColor=white&amp;labelColor=27253B"></a>
  <a href="https://pypi.org/project/aiochlite/"><img alt="PyPI version" src="https://img.shields.io/pypi/v/aiochlite?label=PyPI&amp;color=624BD3&amp;style=flat-square&amp;logo=pypi&amp;logoColor=white&amp;labelColor=27253B"></a>
  <a href="https://pypistats.org/packages/aiochlite"><img alt="Monthly PyPI downloads" src="https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fshieldcn.dev%2Fpypi%2Fdm%2Faiochlite.json&amp;query=%24.value&amp;label=Downloads&amp;color=624BD3&amp;style=flat-square&amp;logo=pypi&amp;logoColor=white&amp;labelColor=27253B"></a>
  <a href="https://github.com/darkstussy/aiochlite/blob/main/LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/License-MIT-624BD3?style=flat-square&amp;logo=opensourceinitiative&amp;logoColor=white&amp;labelColor=27253B"></a>
  <a href="https://github.com/darkstussy/aiochlite/actions/workflows/tests.yml"><img alt="Test status" src="https://img.shields.io/github/actions/workflow/status/darkstussy/aiochlite/tests.yml?branch=main&amp;label=Tests&amp;style=flat-square&amp;logo=githubactions&amp;logoColor=white&amp;labelColor=27253B"></a>
  <a href="https://aiochlite.readthedocs.io/en/latest/"><img alt="Documentation build" src="https://img.shields.io/readthedocs/aiochlite/latest?label=Docs&amp;style=flat-square&amp;logo=readthedocs&amp;logoColor=white&amp;labelColor=27253B"></a>
  <a href="https://codecov.io/gh/darkstussy/aiochlite"><img alt="Code coverage" src="https://img.shields.io/codecov/c/github/darkstussy/aiochlite/main?label=Coverage&amp;style=flat-square&amp;logo=codecov&amp;logoColor=white&amp;labelColor=27253B"></a>
</p>

<p align="center"><strong>aiochlite is an asyncio client for ClickHouse over HTTP.</strong></p>

Run queries with `aiohttp`, read results as named rows or tuples, and insert
data from Python iterators. For large results, you can stream rows as they
arrive or write a Parquet file directly from the response.

- [Quickstart](#quickstart)
- [Documentation](https://aiochlite.readthedocs.io/en/latest/)
- [API reference](https://aiochlite.readthedocs.io/en/latest/api.html)
- [Type conversion](https://aiochlite.readthedocs.io/en/latest/types.html)
- [Benchmarks](#benchmarks)
- [Contributing](https://aiochlite.readthedocs.io/en/latest/contributing.html)
- [Changelog](https://aiochlite.readthedocs.io/en/latest/changelog.html)

## Installation

aiochlite requires Python 3.12 or later. CI runs against ClickHouse 26.8 LTS
and checks compatibility with 25.8 LTS.

```bash
pip install aiochlite
```

The client uses `aiohttp` and, on Windows, `tzdata`. To install the optional
DNS and compression libraries that `aiohttp` supports, run
`pip install "aiochlite[aiohttp-speedups]"`. Row decoding runs in pure Python
with either installation.

## Quickstart

This example uses ClickHouse’s built-in `numbers()` function, so you can run
it without creating a table. Save it as `app.py` and run `python app.py` with
ClickHouse listening on `http://localhost:8123`.

```python
import asyncio

from aiochlite import AsyncChClient


async def main():
    async with AsyncChClient() as client:
        rows = await client.fetch(
            """
            SELECT number, number * number AS square
            FROM numbers(6)
            WHERE number >= {start:UInt64}
            ORDER BY number
            """,
            params={"start": 3},
        )
        for row in rows:
            print(row.number, row.square)


asyncio.run(main())
```

```text
3 9
4 16
5 25
```

By default, the client connects to the `default` database as user `default`
with an empty password. Pass `url`, `user`, `password` and `database` to
`AsyncChClient` to change those defaults.

Entering `async with` checks the connection with `SELECT 1`. Reuse the client
for the examples below. On exit, the client closes the session it created.

## Reading rows

| Method | Result |
| --- | --- |
| `await client.fetch(sql)` | A list of `Row` objects |
| `await client.fetch_rows(sql)` | A list of tuples in column order |
| `await client.fetchone(sql)` | The first `Row`, or `None` if there are no rows |
| `await client.fetchval(sql)` | The first value in the first row, or `None` if there are no rows |
| `client.stream(sql)` | An async iterator of `Row` objects |
| `client.stream_batches(sql, batch_size=1024)` | An async iterator of lists of `Row` objects |
| `client.stream_rows(sql)` | An async iterator of tuples |

For large results, process rows as they arrive.

```python
total = 0
async for row in client.stream("SELECT number FROM numbers(1000)"):
    total += row.number
print(total)  # 499500
```

## Inserting rows

Use `execute()` for statements that return no rows. The next examples use
a small in-memory table. Run the inserts once to match the sample output.

```python
await client.execute("""
    CREATE TABLE IF NOT EXISTS demo_users (
        id UInt32,
        name String
    ) ENGINE = Memory
""")

await client.insert("demo_users", [{"id": 1, "name": "Ada"}])
await client.insert("demo_users", [(2, "Lin"), (3, "Sam")], column_names=["id", "name"])

users = await client.fetch_rows("SELECT id, name FROM demo_users ORDER BY id")
print(users)  # [(1, 'Ada'), (2, 'Lin'), (3, 'Sam')]
```

`insert()` accepts iterators and async iterators. See [inserting rows](https://aiochlite.readthedocs.io/en/latest/inserts.html)
and [query parameters](https://aiochlite.readthedocs.io/en/latest/parameters.html) for more examples.

## Benchmarks

Average time to fetch and decode 100,000 rows over 10 rounds on August 18, 2026.
The client and ClickHouse 26.3.17.110 ran on the same machine with Python 3.14.5.

| Client | Flat columns | Wide strings | Nested containers |
| --- | ---: | ---: | ---: |
| `clickhouse-connect` (async) | 154.70 ms | 76.89 ms | 128.84 ms |
| `aiochlite` (tuples) | 161.16 ms | 120.31 ms | 169.77 ms |
| `aiochlite` (`Row`) | 181.37 ms | 156.67 ms | 194.29 ms |
| `aiochclient` | 346.65 ms | 271.90 ms | 359.80 ms |

Each client used its default wire format. The run compared aiochlite on
`main` after 1.7.0, clickhouse-connect 1.7.1 and aiochclient 2.7.0.
See the [benchmark guide](https://github.com/darkstussy/aiochlite/tree/main/benchmarks)
for the schemas, environment and commands to reproduce the measurements.

The [event loop benchmark](https://github.com/darkstussy/aiochlite/tree/main/benchmarks#event-loop-fairness)
measures how a large result affects short queries sharing the same asyncio loop
at up to 100 concurrent requests. The [streaming benchmark](https://github.com/darkstussy/aiochlite/tree/main/benchmarks#streaming-batches)
compares `stream_batches()` with grouping rows from `stream()` in the application.

## License

[MIT](https://github.com/darkstussy/aiochlite/blob/main/LICENSE)
