# Query parameters and settings

This example filters the rows [inserted into `demo_users`](inserts.md).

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

## Bind a single value

```python
name = await client.fetchval(
    "SELECT name FROM demo_users WHERE id = {id:UInt32}",
    params={"id": 1},
)
print(name)  # Ada
```

Use a placeholder for each value. The placeholder name must match the key in
`params`. ClickHouse parses the value according to the type after the colon.
See [Python to ClickHouse](types.md#python-to-clickhouse) for arrays, timestamps
and other supported values.
