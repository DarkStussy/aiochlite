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

Continue with [query parameters](parameters.md) or
[join the table with local data](external-tables.md).
