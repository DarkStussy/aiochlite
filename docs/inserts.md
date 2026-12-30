# Inserting rows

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

## Insert from an iterator

This example adds ten rows to the same table. The generator produces one
tuple at a time.

```python
data = ((i, f"user_{i}") for i in range(4, 14))
await client.insert("demo_users", data, column_names=["id", "name"])
```

To target a different database, pass `database="analytics"` to `insert()`.
Use `settings` for ClickHouse settings that apply to this insert.

## Insert encoded data

When the data is already in a ClickHouse input format, pass it to
`insert_format()` as bytes or an async iterable of bytes. For example,
load a CSV with a header into the same table.

```python
await client.insert_format("demo_users", b"id,name\n14,Mira\n", "CSVWithNames")
```

The method accepts the same `database`, `column_names` and `settings`
options as `insert()`. Pass a single format name such as `Parquet` or
`LineAsString`. ClickHouse checks whether it supports that input format.

### Copy a query result

Pipe [an export](exports.md) straight into a table with matching columns.
This example uses the same server for both connections. To copy between
servers, point `destination` at the second server instead.

```python
from aiochlite import AsyncChClient

async with AsyncChClient() as source, AsyncChClient() as destination:
    await destination.execute("""
        CREATE TABLE IF NOT EXISTS demo_users_copy (
            id UInt32,
            name String
        ) ENGINE = Memory
    """)
    chunks = source.stream_format("SELECT id, name FROM demo_users", "Native")
    await destination.insert_format("demo_users_copy", chunks, "Native")
```

Each copy can hold two HTTP connections at once. With a shared pool of
one, the upload can time out waiting for the connection held by the read.
Use separate pools as above or leave room for both requests per copy.

Chunks can split any value. The client skips empty chunks and sends no
INSERT if the whole input is empty. It reads the first nonempty chunk
before opening the upload, then pulls more as the connection allows.
For bounded memory, have the source yield bounded chunks.

The client reads and closes the async iterator in one dedicated task. It
calls `aclose()` when available, including on errors and cancellation.
Source exceptions propagate to the caller. If the server responds with
success before the upload finishes, the client raises `ChTransportError`.
ClickHouse may have stored some rows before a failure, so check the
destination before retrying.

Continue with [query parameters](parameters.md) or
[join the table with local data](external-tables.md).
