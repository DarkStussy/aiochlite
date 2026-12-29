# Nested, Variant and Dynamic

## Nested columns

When ClickHouse returns a `Nested(x UInt8, y String)` column, the default result is a list of
tuples such as `[(1, "a"), (2, "b")]`. Set `nested_as_dict=True` on the client to keep the field names.

```python
async with AsyncChClient(nested_as_dict=True) as nested_client:
    items = await nested_client.fetchval(
        "SELECT [(1, 'a'), (2, 'b')]::Nested(x UInt8, y String)",
        settings={"flatten_nested": 0},
    )
    print(items)  # [{'x': 1, 'y': 'a'}, {'x': 2, 'y': 'b'}]
```

This option only affects decoding. It leaves ordinary `Tuple` values and separate arrays
from flattened columns unchanged.

## Variant and Dynamic

A `Variant` column stores one of its declared types in each row. A `Dynamic`
column carries type information with each value. The client decodes the
selected value into its [Python type](types.md) and returns `None` for NULL.

This query uses the `client` from the quickstart with its default settings.

```python
values = await client.fetch_rows(
    "SELECT 42::Variant(UInt64, String), 'Ada'::Dynamic, NULL::Dynamic"
)
print(values)  # [(42, 'Ada', None)]
```

Each `Dynamic` type descriptor can contain up to 64 levels, counting the outer type and the innermost
element. For example, 63 nested arrays around a scalar use all 64 levels.

For custom types inside `Dynamic`, the decoder supports the [geometry types](types.md#clickhouse-to-python)
listed in the type conversion table.
Other custom types such as `MultiPoint` and `Geometry` can appear in typed JSON paths
because ClickHouse sends the entire JSON value as text.

If a map key contains `Dynamic`, each decoded key must be hashable and unique in Python.
For example, `true` and `1` compare equal as dictionary keys. The client raises `ChProtocolError`
for either a collision or an unhashable key. Use `mapKeys` and `mapValues` to retrieve such maps
as two arrays.
