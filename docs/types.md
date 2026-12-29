# Type conversion

Version 1.9.0 adds support for `Nested`, `Variant`, `Dynamic`, geometry types,
intervals, `BFloat16` and 512-bit numbers.

## ClickHouse to Python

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
| `String` | `str` | `bytes` via [`binary_columns`](binary.md) |
| `FixedString(N)` | `str` | Null padding stripped, `bytes` via [`binary_columns`](binary.md) |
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
| `Nested(...)` | `list[tuple]` | `list[dict[str, Any]]` with [`nested_as_dict=True`](nested.md) |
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

Selecting an `AggregateFunction` or `QBit` column raises `ChProtocolError`.

See [Nested, Variant and Dynamic](nested.md) for mixed data and
[binary columns](binary.md) for non-UTF-8 strings.

## Python to ClickHouse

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
| `set`, `frozenset` | Array in iteration order. Use a list when order matters. |
| `tuple`, `dict` | Tuple or map literal |
| `bytes` | Raw bytes, including invalid UTF-8 |
| `None` | `NULL` |
| `bool` | `1` or `0` for scalar parameters, `true` or `false` inside containers |

Use `DateTime64` for timestamps with microseconds. For `DateTime`, clear
the fractional part with `.replace(microsecond=0)`.

Scalar float parameters must be finite. For `nan`, `inf` or `-inf`, use a SQL
literal or pass the value in a row to `insert()`.
