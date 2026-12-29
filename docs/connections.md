# Connections and compression

By default, the client connects to the `default` database as user `default`
with an empty password. Pass `url`, `user`, `password` and `database` to
`AsyncChClient` to change those defaults.

Create the client inside a running event loop. This example reads the connection
details from environment variables and prints the server version.

```python
import asyncio
import os

from aiochlite import AsyncChClient


async def main():
    async with AsyncChClient(
        url=os.environ["CLICKHOUSE_URL"],
        user=os.environ["CLICKHOUSE_USER"],
        password=os.environ["CLICKHOUSE_PASSWORD"],
        database=os.environ.get("CLICKHOUSE_DATABASE", "default"),
    ) as client:
        print(await client.fetchval("SELECT version()"))


asyncio.run(main())
```

Use the HTTP or HTTPS endpoint of your server. TLS certificate verification
is enabled by default. Entering the context runs `SELECT 1` and raises
a [client error](errors.md) if the check fails.

## Client lifetime

Reuse the client across queries to reuse HTTP connections. If you create it
without a context manager, call `await client.close()` in a `finally` block.
For a health check, `await client.ping()` returns a boolean. Pass
`raise_on_error=True` to see why a check failed.

## Sharing an aiohttp session

Set `enable_compression=True` to request HTTP response compression.
To control timeouts or share a connection pool, pass an `aiohttp` session.

```python
from aiohttp import ClientSession, ClientTimeout

async with ClientSession(timeout=ClientTimeout(total=30)) as session:
    async with AsyncChClient(session=session, enable_compression=True) as shared_client:
        print(await shared_client.fetchval("SELECT version()"))
```

Your session controls TLS verification and stays open when the client closes.
The client sends credentials with each request and leaves the session headers unchanged.
