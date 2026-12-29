# Export formats

`fetch_format()` returns the entire response as `bytes`. For larger files,
`stream_format()` yields chunks of bytes. Pass the format as the second
argument. Both methods accept `params`, `settings` and `external_tables`.

Here’s how to export [`demo_users`](inserts.md) to CSV and Parquet.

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

## Migrating from the Parquet shortcuts

`fetch_parquet(query)` and `stream_parquet(query)` are deprecated and will
be removed in 2.0.0. Use `fetch_format(query, "Parquet")` and
`stream_format(query, "Parquet")` with the same query options.
