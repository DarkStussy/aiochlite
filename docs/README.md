# aiochlite user guide

Browse the [documentation](https://aiochlite.readthedocs.io/en/latest/) and [API reference](https://aiochlite.readthedocs.io/en/latest/api.html) on Read the Docs.

Start with [installation](installation.md) and the [quickstart](../README.md#quickstart).
Run the examples inside the quickstart’s `async with` block unless they create
their own client.

## Working with ClickHouse

- [Connections, timeouts and compression](connections.md)
- [Reading rows, tuples and single values](reading.md)
- [Inserting rows from a batch or iterator](inserts.md)
- [Query parameters and settings](parameters.md)
- [Joining a query with an external table](external-tables.md)
- [Streaming rows](streaming.md)
- [Exporting data to Parquet, CSV and other formats](exports.md)
- [Handling errors](errors.md)

## Reference

- [ClickHouse and Python types](types.md)
- [Reading binary columns](binary.md)
- [Nested, Variant and Dynamic](nested.md)
- [Lazy decoding and benchmarks](performance.md)
- [Changelog](../CHANGELOG.md)

## Build the documentation

From the repository root, run the same command as the Docs workflow.

```bash
uv run --locked --python 3.12 --isolated --no-dev \
  --with-requirements docs/requirements.txt \
  sphinx-build -W --keep-going -b html docs docs/_build/html
```

Open `docs/_build/html/index.html`. The build includes an API reference
generated from the package, the quickstart from the project README
and the changelog from the same checkout.

## Read the Docs

Read the Docs builds `latest` from `main` using the root `.readthedocs.yaml` file.
For future releases, add an [automation rule](https://docs.readthedocs.com/platform/stable/automation-rules.html)
to activate tags matching `^[0-9]+\.[0-9]+\.[0-9]+$`. The first release tag
containing the documentation can serve as `stable`. For 1.9.0, use the
[README at the tag](https://github.com/darkstussy/aiochlite/blob/1.9.0/README.md).
