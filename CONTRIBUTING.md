# Contributing

For a documentation change, start with [building the docs](#build-the-documentation).
You only need ClickHouse for integration tests and examples that run queries.

## Report a bug

Search [existing issues](https://github.com/DarkStussy/aiochlite/issues) first.
For a [new report](https://github.com/DarkStussy/aiochlite/issues/new/choose),
include a minimal query, the expected result and the actual output or traceback.
List your Python, aiochlite, aiohttp and ClickHouse versions. Replace credentials
and private data with sample values.

## Set up a checkout

Fork the repository, clone your fork and run these commands from its root.
Use [uv](https://docs.astral.sh/uv/) to install the locked dependencies.

```bash
git switch -c my-change
uv sync --locked --python 3.14
uv run pytest -q tests/core
```

The client supports Python 3.12 and later. The core suite runs without a server.
For a bug fix, add a test that reproduces the failure before changing the code.

## Run integration tests

Use a disposable ClickHouse instance. The tests create and drop tables.
If ClickHouse is already listening on `http://localhost:8123` with the default
user and an empty password, run `uv run pytest -q -rs tests/integration`.

To start a separate instance with Docker, use a free local port.

```bash
docker run --detach --rm --name aiochlite-tests \
  --publish 127.0.0.1:18123:8123 \
  --env CLICKHOUSE_USER=test --env CLICKHOUSE_PASSWORD=test \
  clickhouse/clickhouse-server:26.8
```

Run these commands in the same shell. `curl` retries for up to 30 seconds
while ClickHouse starts. The full suite runs only if `/ping` succeeds.

```bash
export CLICKHOUSE_URL=http://127.0.0.1:18123
export CLICKHOUSE_USER=test
export CLICKHOUSE_PASSWORD=test

curl -fsS --max-time 2 --retry 30 --retry-delay 1 --retry-max-time 30 \
  --retry-all-errors "$CLICKHOUSE_URL/ping" && \
  uv run pytest -q -rs --cov --cov-report=term
```

Check the skip summary. If the client cannot reach the server, integration
tests skip. To stop the container and clear the overrides, run the following.

```bash
docker stop aiochlite-tests
unset CLICKHOUSE_URL CLICKHOUSE_USER CLICKHOUSE_PASSWORD
```

## Check code and types

```bash
uv run ruff check aiochlite tests
uv run ruff format --check aiochlite tests
uv run basedpyright aiochlite tests
uv run mypy
```

## Build the documentation

Edit guides in `docs/`. The quickstart comes from `README.md`, the changelog
from `CHANGELOG.md` and the API reference from Python docstrings. Edit this
guide in `CONTRIBUTING.md`. Sphinx includes it on Read the Docs.

```bash
uv run --locked --python 3.12 --isolated --no-dev \
  --with-requirements docs/requirements.txt \
  sphinx-build -W --keep-going -b html docs docs/_build/html
```

Open `docs/_build/html/index.html` and check the pages you changed.
The build treats warnings as errors. Run related examples in order to check
that they can reuse the same client.

## Which checks run?

- Changes to this guide, the README, the changelog or `docs/` build the docs.
- Changes limited to `project.urls`, `project.description` or `project.keywords`
  in `pyproject.toml` also run a small check that skips the test matrix.
- Changes to the client, tests or build configuration run the test matrix.
  The client also feeds the API reference, so changes there rebuild the docs.
- If you change dependencies, run `uv lock` and commit the updated `uv.lock`.
  CI checks that the lockfile is current and audits the locked packages when it changes.

## Open a pull request

Target `main`. Describe the change, how to reproduce it and which checks you ran.
For user-visible changes, add a short entry under `Unreleased` in `CHANGELOG.md`.
Include benchmark results when making a performance claim.
