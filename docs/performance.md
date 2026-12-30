# Performance

For predictable memory use, [stream large results](streaming.md). When column
order is enough, `fetch_rows()` and `stream_rows()` skip the named row wrapper.

## Lazy decoding

By default, the client decodes every column. If you only read a few fields
from wide rows, try `AsyncChClient(lazy_decode=True)`. Each `Row` then decodes
a field on first access. This adds overhead when you read every field.
Tuple results always decode eagerly.

```python
async with AsyncChClient(lazy_decode=True) as lazy_client:
    rows = await lazy_client.fetch("SELECT number, toString(number) AS label FROM numbers(5)")
    for row in rows:
        if row.number == 2:
            print(row.label)
```

Only one label is decoded here. If you always skip a column, leave it out
of the query to reduce the amount of data sent over HTTP.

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

## Event loop latency

A large decode can delay other coroutines. Streaming can deliver the first
row early and still keep the event loop busy while it processes buffered data.
For example, with one 50,000-row flat query and nine workers running short
queries, `stream()` returned its first row in 17.5 ms at the median. Short
queries took 65.5 ms at p99 in that run.

The [event loop benchmark](https://github.com/darkstussy/aiochlite/tree/main/benchmarks#event-loop-fairness)
includes the full latency distributions and a replay from memory to isolate
the cost of decoding. Run it with a pool size and concurrency close to your
application's before choosing how to consume a large result.

## Processing lists of rows

If the next step already needs a list, try [streaming batches](streaming.md#streaming-batches).
With 1024 rows per list and one HTTP request, `stream_batches()` delivered
14.5–18.8% more rows per second than grouping rows from `stream()` by hand
across the three [benchmark schemas](https://github.com/darkstussy/aiochlite/tree/main/benchmarks#streaming-batches).
The gain varied with concurrency. Smaller lists reduce the wait for the first
batch when rows arrive slowly. The row limit still allows a single large value.
