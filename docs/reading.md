# Reading rows

Choose a method based on how much of the result you need.

| Method | Result |
| --- | --- |
| `await client.fetch(sql)` | A list of `Row` objects |
| `await client.fetch_rows(sql)` | A list of tuples in column order |
| `await client.fetchone(sql)` | The first `Row`, or `None` if there are no rows |
| `await client.fetchval(sql)` | The first value in the first row, or `None` if there are no rows |
| `client.stream(sql)` | An async iterator of `Row` objects |
| `client.stream_batches(sql, batch_size=1024)` | An async iterator of lists of `Row` objects |
| `client.stream_rows(sql)` | An async iterator of tuples |

Leave the `FORMAT` clause out of your SQL. The client appends
`FORMAT RowBinaryWithNamesAndTypes` and [decodes the values](types.md).

A `Row` is a mapping. Use brackets for column names that contain spaces or
match a method such as `items`.

```python
row = await client.fetchone("SELECT 'Ada' AS name, 3 AS items")
if row is not None:
    print(row.name, row["items"])  # Ada 3
    print(dict(row))  # {'name': 'Ada', 'items': 3}
```

## Single values and empty results

```python
count = await client.fetchval("SELECT count() FROM numbers(10)")
print(count)  # 10

row = await client.fetchone("SELECT number FROM numbers(0)")
print(row)  # None
```

`fetchval()` returns `None` both for an empty result and for SQL `NULL`.
Use `fetchone()` when you need to distinguish the two. Add `ORDER BY` and
`LIMIT 1` to select a specific row on the server.

For large results, [stream the rows](streaming.md). For queries with many
columns, see [lazy decoding](performance.md).

## Access the first column

Use `row.first()` for the first value of a row you already have. If the
query only needs to return one value, `fetchval()` reads it directly.
