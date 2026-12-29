# Installation

aiochlite requires Python 3.12 or later. CI runs against ClickHouse 26.8 LTS
and checks compatibility with 25.8 LTS.

```bash
pip install aiochlite
```

The client uses `aiohttp` and, on Windows, `tzdata`. To install the optional
DNS and compression libraries that `aiohttp` supports, run
`pip install "aiochlite[aiohttp-speedups]"`. Row decoding runs in pure Python
with either installation.

Run the quickstart against a local server. If you have a
remote instance, configure the [connection](connections.md) first.
