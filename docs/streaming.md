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
