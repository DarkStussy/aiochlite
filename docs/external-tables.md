# External tables

To join [`demo_users`](inserts.md) with local data, send an `ExternalTable` with the query.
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

The key in `external_tables` becomes the table name in SQL. Each pair in
`structure` gives a column name and its ClickHouse type. For tuples, values
must follow that order. You can also supply dictionaries keyed by column name.

The client builds the external table in memory for each request.
For a large dataset you plan to reuse, [insert the rows](inserts.md) once.
