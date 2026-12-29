<p align="center"><img src="https://raw.githubusercontent.com/darkstussy/aiochlite/main/docs/static/aiochlite.png" alt="aiochlite" width="360"></p>

<p align="center">
  <a href="#installation"><img alt="Python 3.12+" src="https://img.shields.io/badge/Python-3.12%2B-624BD3?style=flat-square&amp;logo=python&amp;logoColor=white&amp;labelColor=27253B"></a>
  <a href="https://pypi.org/project/aiochlite/"><img alt="PyPI version" src="https://img.shields.io/pypi/v/aiochlite?label=PyPI&amp;color=624BD3&amp;style=flat-square&amp;logo=pypi&amp;logoColor=white&amp;labelColor=27253B"></a>
  <a href="https://pypistats.org/packages/aiochlite"><img alt="Monthly PyPI downloads" src="https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fshieldcn.dev%2Fpypi%2Fdm%2Faiochlite.json&amp;query=%24.value&amp;label=Downloads&amp;color=624BD3&amp;style=flat-square&amp;logo=pypi&amp;logoColor=white&amp;labelColor=27253B"></a>
  <a href="https://github.com/darkstussy/aiochlite/blob/main/LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/License-MIT-624BD3?style=flat-square&amp;logo=opensourceinitiative&amp;logoColor=white&amp;labelColor=27253B"></a>
  <a href="https://github.com/darkstussy/aiochlite/actions/workflows/tests.yml"><img alt="Test status" src="https://img.shields.io/github/actions/workflow/status/darkstussy/aiochlite/tests.yml?branch=main&amp;label=Tests&amp;style=flat-square&amp;logo=githubactions&amp;logoColor=white&amp;labelColor=27253B"></a>
  <a href="https://codecov.io/gh/darkstussy/aiochlite"><img alt="Code coverage" src="https://img.shields.io/codecov/c/github/darkstussy/aiochlite/main?label=Coverage&amp;style=flat-square&amp;logo=codecov&amp;logoColor=white&amp;labelColor=27253B"></a>
</p>

**aiochlite is an asyncio client for ClickHouse over HTTP.**

Run queries with `aiohttp`, read results as named rows or tuples, and insert
data from Python iterators. For large results, you can stream rows as they
arrive or write a Parquet file directly from the response.

[Quickstart](#quickstart) · [Reading rows](#reading-rows) ·
[Inserts](#inserting-rows) · [Parameters](#query-parameters-and-settings) ·
[Exports](#export-formats) · [Connections](#connections-and-compression) ·
[Errors](#error-handling) ·
[Type conversion](#type-conversion) · [Benchmarks](#benchmarks) ·
[Changelog](https://github.com/darkstussy/aiochlite/blob/main/CHANGELOG.md)

## Installation

aiochlite requires Python 3.12 or later. CI runs against ClickHouse 26.8 LTS
and checks compatibility with 25.8 LTS.

```bash
pip install aiochlite
```

This guide follows `main`. If you installed 1.8.2, see the
[1.8.2 README](https://github.com/darkstussy/aiochlite/blob/1.8.2/README.md)
or check the [unreleased changes](https://github.com/darkstussy/aiochlite/blob/main/CHANGELOG.md#unreleased).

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

Entering `async with` checks the connection with `SELECT 1`. Run the following query examples inside the same
`async with` block. On exit, the client closes the session it created.
If you manage the client yourself, call `await client.close()` in a `finally` block.

## Reading rows

Choose a method based on how much of the result you need.

| Method | Result |
| --- | --- |
| `await client.fetch(sql)` | A list of `Row` objects |
| `await client.fetch_rows(sql)` | A list of tuples in column order |
| `await client.fetchone(sql)` | The first `Row`, or `None` if there are no rows |
| `await client.fetchval(sql)` | The first value in the first row, or `None` if there are no rows |
| `client.stream(sql)` | An async iterator of `Row` objects |
| `client.stream_rows(sql)` | An async iterator of tuples |

Leave the `FORMAT` clause out of your SQL. The client appends
`FORMAT RowBinaryWithNamesAndTypes` and [decodes the values](#type-conversion).

A `Row` is a mapping. Use brackets for column names that contain spaces or
match a method such as `items`.

```python
row = await client.fetchone("SELECT 'Ada' AS name, 3 AS items")
if row is not None:
    print(row.name, row["items"])  # Ada 3
    print(dict(row))  # {'name': 'Ada', 'items': 3}
```

Use `async for` to process rows without collecting the entire result in memory.
If you might stop early, `aclosing` releases the HTTP response when you leave the block.

```python
from contextlib import aclosing

async with aclosing(client.stream_rows("SELECT number FROM numbers(1000000)")) as rows:
    async for (number,) in rows:
        if number > 10:
            break
        print(number)
```

By default, the client decodes every column. If you only read a few fields
from wide rows, try `AsyncChClient(lazy_decode=True)`. Each `Row` then decodes
a field on first access. This adds overhead when you read every field.
Tuple results always decode eagerly.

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

The first row determines how the client reads the batch. Use dictionaries
throughout or tuples throughout. For tuples, `column_names` specifies the
order of the values.

`insert()` also accepts generators and async generators. It sends rows as
the source produces them. If the source raises an exception, the client
propagates it and ClickHouse may already have stored some rows.

## Query parameters and settings

This example filters the rows [inserted into `demo_users`](#inserting-rows).

Use `{name:Type}` in SQL and pass the values in `params`. ClickHouse binds
them on the server. Use `settings` to change how ClickHouse runs this query.

```python
names = await client.fetch_rows(
    "SELECT name FROM demo_users WHERE id IN {ids:Array(UInt32)} ORDER BY id",
    params={"ids": [1, 3]},
    settings={"max_execution_time": 10},
)
print(names)  # [('Ada',), ('Sam',)]
```

### External tables

To join [`demo_users`](#inserting-rows) with local data, send an `ExternalTable` with the query.
The table exists only for that request.

```python
from aiochlite import ExternalTable

teams = ExternalTable(
    structure=[("id", "UInt32"), ("team", "String")],
    data=[(1, "Support"), (3, "Sales")],
)
rows = await client.fetch_rows(
    "SELECT name, team FROM demo_users INNER JOIN teams USING (id) ORDER BY id",
    external_tables={"teams": teams},
)
print(rows)  # [('Ada', 'Support'), ('Sam', 'Sales')]
```

## Export formats

`fetch_format()` returns the entire response as `bytes`. For larger files,
`stream_format()` yields chunks of bytes. Pass the format as the second
argument. Both methods accept `params`, `settings` and `external_tables`.

Here’s how to export [`demo_users`](#inserting-rows) to CSV and Parquet.

```python
query = "SELECT id, name FROM demo_users ORDER BY id"
csv = await client.fetch_format(query, "CSVWithNames")
print(csv.decode())

with open("users.parquet", "wb") as file:
    async for chunk in client.stream_format(query, "Parquet"):
        file.write(chunk)
```

The `ExportFormat` type hint covers the following formats. Other formats
work if the server accepts them, though a type checker may flag the name.

| Group | Formats |
|-------|---------|
| Columnar / binary | `Parquet`, `Arrow`, `ArrowStream`, `ORC`, `Avro`, `Native`, `RowBinary`, `RowBinaryWithNames`, `RowBinaryWithNamesAndTypes` |
| Separated values | `CSV`, `CSVWithNames`, `CSVWithNamesAndTypes`, `TSV`, `TSVWithNames`, `TSVWithNamesAndTypes`, `TabSeparated`, `TabSeparatedWithNames`, `TabSeparatedWithNamesAndTypes`, `TSKV`, `Values` |
| JSON | `JSON`, `JSONStrings`, `JSONCompact`, `JSONColumns`, `JSONEachRow`, `JSONStringsEachRow`, `JSONObjectEachRow`, `JSONCompactEachRow`, `JSONCompactEachRowWithNames`, `JSONCompactEachRowWithNamesAndTypes` |
| Human-readable | `XML`, `Markdown`, `Vertical`, `Pretty`, `PrettyCompact` |

## Connections and compression

Set `enable_compression=True` to request HTTP response compression.
To control timeouts or share a connection pool, pass an `aiohttp` session.

```python
from aiohttp import ClientSession, ClientTimeout

async with ClientSession(timeout=ClientTimeout(total=30)) as session:
    async with AsyncChClient(session=session, enable_compression=True) as client:
        print(await client.fetchval("SELECT version()"))
```

Your session controls TLS verification and stays open when the client closes.
The client sends credentials with each request and leaves the session headers unchanged.

## Error handling

Catch `ChClientError` to handle client errors together. For server errors,
`ChServerError` exposes `status`, `code`, `query_id` and `exception_tag`.

```python
from aiochlite import ChClientError, ChServerError

try:
    await client.fetch("SELECT * FROM missing_table")
except ChServerError as exc:
    print(f"Query {exc.query_id} failed with ClickHouse code {exc.code}: {exc}")
except ChClientError as exc:
    print(f"Request failed: {exc}")
```

| Exception | When it occurs |
| --- | --- |
| `ChServerError` | ClickHouse reports an error, even in a `200 OK` response. |
| `ChTransportError` | The connection fails, the request times out or the response ends early. |
| `ChProtocolError` | The client cannot decode the response. |
| `ChArgumentError` | A query option is invalid, such as a missing column in `binary_columns`. Also a `ValueError`. |

An explicit `FORMAT` clause in a fetch or stream query raises a plain
`ValueError`. The `ChClientError` handler above won’t catch it.

After a transport error, the server may already have run the query.
Only retry operations that are safe to repeat.

## Type conversion

**Unreleased.** Decoding for `Nested`, `Variant`, `Dynamic`, geometry types,
intervals, `BFloat16` and 512-bit numbers is available on `main`.

### ClickHouse to Python

| ClickHouse Type | Python Type | Notes |
|----------------|-------------|-------|
| **Numeric** | | |
| `UInt8`, `UInt16`, `UInt32`, `UInt64` | `int` | |
| `Int8`, `Int16`, `Int32`, `Int64` | `int` | |
| `UInt128`, `UInt256`, `UInt512`, `Int128`, `Int256`, `Int512` | `int` | |
| `BFloat16`, `Float32`, `Float64` | `float` | |
| `Decimal(P, S)` | `Decimal` | Precision preserved |
| `Decimal32(S)`, `Decimal64(S)`, `Decimal128(S)`, `Decimal256(S)`, `Decimal512(S)` | `Decimal` | Precision preserved |
| **String** | | |
| `String` | `str` | `bytes` via [`binary_columns`](#binary-columns) |
| `FixedString(N)` | `str` | Null padding stripped, `bytes` via [`binary_columns`](#binary-columns) |
| **Date/Time** | | |
| `Date` | `date` | |
| `Date32` | `date` | A year-0 date, which ClickHouse 26.8 allows and `date` cannot hold, raises `ChProtocolError` |
| `DateTime` | `datetime` | `tzinfo` only if the type includes a timezone |
| `DateTime64(P)` | `datetime` | Same timezone rules as `DateTime`. For `P > 6`, the client truncates to microseconds toward zero. |
| `Time` | `timedelta` | Signed seconds, supports values beyond 24h |
| `Time64(P)` | `timedelta` | `timedelta` is microsecond-precision, so `P > 6` is truncated |
| `IntervalNanosecond` through `IntervalYear` | `int` | Signed count in the declared unit |
| **Special** | | |
| `UUID` | `UUID` | |
| `IPv4` | `ipaddress.IPv4Address` | |
| `IPv6` | `ipaddress.IPv6Address` | |
| `Enum8`, `Enum16` | `str` | Enum value name |
| `Bool` | `bool` | |
| **Composite** | | |
| `Array(T)` | `list` | Elements converted recursively |
| `Tuple(T1, T2, ...)` | `tuple` | Elements converted recursively, field names of a named tuple are dropped |
| `Variant(T1, T2, ...)` | Value of the selected type or `None` | Each row can hold a different type |
| `Dynamic` | Value of the type encoded with each value or `None` | Works inside containers such as `Map(String, Dynamic)` |
| `Nested(...)` | `list[tuple]` | `list[dict[str, Any]]` with [`nested_as_dict=True`](#nested-columns) |
| `Map(K, V)` | `dict` | Keys and values converted |
| `Point` | `tuple[float, float]` | Coordinates in stored order |
| `Ring`, `LineString` | `list` | Points |
| `Polygon`, `MultiLineString` | `list` | Rings or lines |
| `MultiPolygon` | `list` | Polygons |
| **Modifiers** | | |
| `Nullable(T)` | `T \| None` | Nulls become `None` |
| `LowCardinality(T)` | `T` | Transparent wrapper |
| `SimpleAggregateFunction(f, T)` | `T` | Transparent wrapper |
| **Other** | | |
| `JSON` | `Any` | `json.loads()` result |
| `Nothing` | `None` | A bare `NULL` has type `Nullable(Nothing)`. Inside `Dynamic`, `Nothing` represents NULL. |

Each `Dynamic` type descriptor can contain up to 64 levels, counting the outer type and the innermost
element. For example, 63 nested arrays around a scalar use all 64 levels.

For custom types inside `Dynamic`, the decoder supports the geo types listed above.
Other custom types such as `MultiPoint` and `Geometry` can appear in typed JSON paths
because ClickHouse sends the entire JSON value as text.

If a map key contains `Dynamic`, each decoded key must be hashable and unique in Python.
For example, `true` and `1` compare equal as dictionary keys. The client raises `ChProtocolError`
for either a collision or an unhashable key. Use `mapKeys` and `mapValues` to retrieve such maps
as two arrays.

Selecting an `AggregateFunction` or `QBit` column raises `ChProtocolError`.

### Nested columns

**Unreleased.** When ClickHouse returns a `Nested(x UInt8, y String)` column, the default result is a list of
tuples such as `[(1, "a"), (2, "b")]`. Set `nested_as_dict=True` on the client to keep the field names.

```python
async with AsyncChClient("http://localhost:8123", nested_as_dict=True) as client:
    items = await client.fetchval(
        "SELECT [(1, 'a'), (2, 'b')]::Nested(x UInt8, y String)",
        settings={"flatten_nested": 0},
    )
    print(items)  # [{'x': 1, 'y': 'a'}, {'x': 2, 'y': 'b'}]
```

This option only affects decoding. It leaves ordinary `Tuple` values and separate arrays
from flattened columns unchanged.

### Binary columns

ClickHouse strings can contain arbitrary bytes. To read a binary column,
pass its result name in `binary_columns`.

```python
payload = await client.fetchval(
    "SELECT unhex('00FF') AS payload",
    binary_columns="payload",
)
print(payload)  # b'\x00\xff'
```

Pass a list such as `["payload", "signature"]` for several columns.
The option applies to every `String` and `FixedString` in the selected columns,
including map keys, array elements and strings inside `Dynamic`. It preserves
null padding in `FixedString`. Without it, invalid UTF-8 raises `ChProtocolError`.

Use `binary_columns` only with the [row methods](#reading-rows). Omit it
from exports because the client returns the server’s bytes without decoding them.

### Python to ClickHouse

Pass Python values directly to `params` and `insert()`. For a `JSON` column,
you can insert a dictionary and read it back as a Python object.

```python
await client.execute("CREATE TABLE IF NOT EXISTS demo_docs (doc JSON) ENGINE = Memory")
await client.insert("demo_docs", [{"doc": {"name": "Ada", "tags": ["admin"]}}])
print(await client.fetchval("SELECT doc FROM demo_docs LIMIT 1"))
```

For query parameters, use the Python type that matches the placeholder.

| Python value | ClickHouse representation |
| --- | --- |
| `datetime`, `date` | `YYYY-MM-DD HH:MM:SS[.ffffff]` or `YYYY-MM-DD` |
| `timedelta` | Signed `HH:MM:SS[.ffffff]` for `Time` or `Time64` |
| `UUID`, `Decimal` | String representation |
| `enum.Enum` | The underlying value |
| `list` | Array in list order |
| `set`, `frozenset` | **Unreleased.** Array in iteration order. Use a list when order matters. |
| `tuple`, `dict` | Tuple or map literal |
| `bytes` | Raw bytes, including invalid UTF-8 |
| `None` | `NULL` |
| `bool` | `1` or `0` for scalar parameters, `true` or `false` inside containers |

Use `DateTime64` for timestamps with microseconds. For `DateTime`, clear
the fractional part with `.replace(microsecond=0)`.

Scalar float parameters must be finite. For `nan`, `inf` or `-inf`, use a SQL
literal or pass the value in a row to `insert()`.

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

## License

[MIT](https://github.com/darkstussy/aiochlite/blob/main/LICENSE)
