# Error handling

Catch `ChClientError` to handle client errors together. For server errors,
`ChServerError` exposes `status`, `code`, `query_id` and `exception_tag`.

```python
from aiochlite import ChClientError, ChServerError

try:
    await client.fetch("SELECT * FROM missing_table")
except ChServerError as exc:
    print(f"Query {exc.query_id} failed with ClickHouse code {exc.code}: {exc}")
except ChClientError as exc:
    print(f"Request failed: {exc}")
```

| Exception | When it occurs |
| --- | --- |
| `ChServerError` | ClickHouse reports an error, even in a `200 OK` response. |
| `ChTransportError` | The connection fails, the request times out or the response ends early. |
| `ChProtocolError` | The client cannot decode the response. |
| `ChArgumentError` | A query option is invalid, such as a missing column in `binary_columns`. Also a `ValueError`. |

An explicit `FORMAT` clause in a fetch or stream query raises a plain
`ValueError`. The `ChClientError` handler above won’t catch it.

After a transport error, the server may already have run the query.
Only retry operations that are safe to repeat.
