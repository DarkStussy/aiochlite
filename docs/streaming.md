# Streaming rows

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

Use `stream()` when you need column names. This loop keeps a running total
and consumes the entire response.

```python
total = 0
async for row in client.stream("SELECT number FROM numbers(1000)"):
    total += row.number
print(total)  # 499500
```

ClickHouse can report an error after the first rows have arrived. If you write
the result to a file, publish it only after the loop finishes successfully.
See [error handling](errors.md) and [streaming exports](exports.md).

## Streaming batches

Use `stream_batches()` when the next step can process a list of rows at once.
It accepts the same query options as `stream()` and respects lazy decoding.

```python
from contextlib import aclosing

query = "SELECT number FROM numbers(5) ORDER BY number"
async with aclosing(client.stream_batches(query, batch_size=2)) as batches:
    async for batch in batches:
        print([row.number for row in batch])
# [0, 1]
# [2, 3]
# [4]
```

Each list is independent and follows the order of the response. The default
is 1024 rows. Pass a positive integer as `batch_size`. The client checks it
before sending the query. An empty result yields no lists.

RowBinary carries no row count. If every column takes zero bytes, as in
`SELECT tuple() FROM numbers(2)`, the response looks exactly like an empty
result. Streams yield no rows in this case. Include a column such as
`number` in the query to preserve the row count.

A full batch is ready as soon as its last row decodes, even when the network
splits a row across chunks. The parser waits for the consumer to ask for the
next batch before decoding it. Smaller batches can deliver the first results
sooner. The limit counts rows, so a single large value can still use substantial
memory. Retaining past batches also retains their rows.

Only a successful end of the stream flushes a short final batch. If the
server, transport or decoder fails, the exception propagates and any rows
in the unfinished batch are discarded. Previously returned batches remain
available. With lazy decoding a cell can still raise when you access it.

Use `aclosing` as above if the loop might exit early. See the
[batch measurements](https://github.com/darkstussy/aiochlite/tree/main/benchmarks#streaming-batches)
for throughput, first-batch latency and peak memory.
