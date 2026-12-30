import re
import warnings
from collections.abc import AsyncGenerator, AsyncIterable, AsyncIterator, Collection
from contextlib import aclosing, asynccontextmanager, contextmanager, suppress
from typing import Any, Generator, Literal, Mapping, Self, Sequence, TypedDict, Unpack, cast

from aiohttp import ClientSession, FormData, TCPConnector

from .converters import quote_identifier
from .converters.rowbinary import (
    RowBinaryWithNamesAndTypesStreamParser,
    parse_rowbinary_with_names_and_types,
    parse_rowbinary_with_names_and_types_lazy,
)
from .core import (
    ChClientCore,
    ClientCoreOptions,
    ExternalTable,
    InsertData,
    Row,
    build_external_data,
    build_format_body,
    build_insert_body,
    serialize_rows,
    take_first_row,
)
from .exceptions import ChArgumentError, ChClientError, ChProtocolError
from .http_client import HttpClient

_COMMENT_OR_LITERAL_RE = re.compile(
    r"'(?:\\.|[^'\\])*'"  # single-quoted string
    r'|"(?:\\.|[^"\\])*"'  # double-quoted identifier
    r"|`[^`]*`"  # backquoted identifier
    r"|--[^\n]*"  # line comment
    r"|/\*.*?\*/",  # block comment
    re.DOTALL,
)

# The format the row-returning calls ask for and decode themselves.
_ROW_FORMAT = "RowBinaryWithNamesAndTypes"

_FORMAT_CLAUSE_RE = re.compile(
    r"\bformat\s+[a-z0-9_]+\s*(?:\bsettings\b.*)?;?\s*$",
    re.IGNORECASE | re.DOTALL,
)

ExportFormat = Literal[
    # Columnar / binary
    "Parquet",
    "Arrow",
    "ArrowStream",
    "ORC",
    "Avro",
    "Native",
    "RowBinary",
    "RowBinaryWithNames",
    "RowBinaryWithNamesAndTypes",
    # Separated values
    "CSV",
    "CSVWithNames",
    "CSVWithNamesAndTypes",
    "TSV",
    "TSVWithNames",
    "TSVWithNamesAndTypes",
    "TabSeparated",
    "TabSeparatedWithNames",
    "TabSeparatedWithNamesAndTypes",
    "TSKV",
    "Values",
    # JSON
    "JSON",
    "JSONStrings",
    "JSONCompact",
    "JSONColumns",
    "JSONEachRow",
    "JSONStringsEachRow",
    "JSONObjectEachRow",
    "JSONCompactEachRow",
    "JSONCompactEachRowWithNames",
    "JSONCompactEachRowWithNamesAndTypes",
    # Human-readable / markup
    "XML",
    "Markdown",
    "Vertical",
    "Pretty",
    "PrettyCompact",
]
"""ClickHouse output formats for `fetch_format()` / `stream_format()`."""


def _has_format_clause(query: str) -> bool:
    """Check whether the query ends with a `FORMAT <name>` clause, optionally followed by `SETTINGS ...`.

    Comments and string/identifier literals are stripped before matching.

    Args:
        query (str): Query to inspect.

    Returns:
        bool: True if a FORMAT clause is present.
    """
    return _FORMAT_CLAUSE_RE.search(_COMMENT_OR_LITERAL_RE.sub(" ", query)) is not None


@contextmanager
def _decoding() -> Generator[None, None, None]:
    """A payload that fails to decode is a bad response, not a bad call."""
    try:
        yield
    except ChArgumentError:
        # The one bad call raised from in here, and a `ValueError` like the rest of them.
        raise
    except UnicodeDecodeError as error:
        # A fallback: the parsers name the columns themselves where they know them.
        raise ChProtocolError(
            f"A String/FixedString column holds bytes that are not UTF-8: {error}."
            " Pass binary_columns={'<column>'} to read it as bytes."
        ) from error
    except ValueError as error:
        raise ChProtocolError(str(error)) from error


async def _decoded[T](items: AsyncIterator[T]) -> AsyncGenerator[T, None]:
    """Translate parser errors inside the producer, leaving consumer athrow() errors alone."""
    with _decoding():
        async for item in items:
            yield item
            del item


def _warn_deprecated(old: str, new: str):
    """Warn that `old` is deprecated in favor of `new`.

    Args:
        old (str): Deprecated method name.
        new (str): Replacement call to use instead.
    """
    warnings.warn(
        f"{old}() is deprecated and will be removed in 2.0.0, use {new} instead.",
        DeprecationWarning,
        stacklevel=3,
    )


class _RequestOptions(TypedDict, total=False):
    """The options that shape the request itself, as `build_query_params` takes them."""

    params: Mapping[str, Any] | None
    settings: Mapping[str, Any] | None
    external_tables: dict[str, ExternalTable] | None


class QueryOptions(_RequestOptions, total=False):
    """Options for ClickHouse query execution.

    Attributes:
        params (Mapping[str, Any] | None): Query parameters, bound as `{name:Type}`.
        settings (Mapping[str, Any] | None): ClickHouse settings for this query.
        external_tables (dict[str, ExternalTable] | None): Tables sent with the query.
        binary_columns (Collection[str] | str | None): Columns to decode as `bytes` instead of
            `str`, or one column name. Covers every `String`/`FixedString` in the column's type,
            however deeply nested.
    """

    binary_columns: Collection[str] | str | None


class AsyncChClient:
    """
    Asynchronous ClickHouse HTTP client.

    Args:
        url (str): ClickHouse server URL.
        user (str): ClickHouse username.
        password (str): ClickHouse password.
        database (str): Default database name.
        verify (bool): Verify SSL certificate. Ignored when `session` is given, which brings
            its own connector and with it its own SSL policy.
        lazy_decode (bool): If True, decode row values lazily per cell. Worth it only when a
            small share of the selected columns is read; where exactly it breaks even depends on
            how expensive the skipped columns are to decode.
        nested_as_dict (bool): Decode each Nested element as a dictionary keyed by field name
            instead of a tuple. Ordinary Tuple columns are unaffected.
        enable_compression (bool): Enable HTTP compression.
        session (ClientSession | None): Session to send requests through. A session passed here
            stays the caller's: `close()` leaves it open, and its headers are left untouched.
    """

    __slots__ = ("_core", "_database", "_http_client", "_lazy_decode", "_nested_as_dict", "_url")

    def __init__(
        self,
        url: str = "http://localhost:8123",
        *,
        verify: bool = True,
        session: ClientSession | None = None,
        lazy_decode: bool = False,
        nested_as_dict: bool = False,
        **kwargs: Unpack[ClientCoreOptions],
    ):
        self._url = url
        self._database = kwargs.get("database", "default")
        self._lazy_decode = lazy_decode
        self._nested_as_dict = nested_as_dict
        self._core = ChClientCore(**kwargs)

        self._http_client = HttpClient(
            session if session is not None else ClientSession(connector=TCPConnector(ssl=verify)),
            headers=self._core.build_headers(),
            owns_session=session is None,
        )

    async def __aenter__(self) -> Self:
        try:
            await self.ping(raise_on_error=True)
        except BaseException:
            with suppress(Exception):
                await self.close()
            raise

        return self

    async def __aexit__(self, *args):
        await self.close()

    async def close(self):
        """Close the session the client opened. A session passed to the constructor is left alone."""
        await self._http_client.close()

    async def ping(self, *, raise_on_error: bool = False) -> bool:
        """Check if ClickHouse server is reachable.

        Args:
            raise_on_error (bool): Whether to raise exception on connection failure.

        Returns:
            bool: True if server is alive, False otherwise.

        Raises:
            ChClientError: If raise_on_error is True and connection fails.
        """
        try:
            await self._http_client.get(self._url, params={**self._core.build_query_params(), "query": "SELECT 1"})
        except ChClientError:
            if raise_on_error:
                raise

            return False

        return True

    def _prepare_query(
        self,
        query: str,
        *,
        format_name: str | None = _ROW_FORMAT,
        **kwargs: Unpack[QueryOptions],
    ) -> tuple[dict[str, Any], str | FormData]:
        """Prepare query for execution by adding FORMAT clause (when needed) and building params."""
        if format_name is not None:
            if _has_format_clause(query):
                raise ValueError("The query must not contain a FORMAT clause.")

            query = f"{query} FORMAT {format_name}"

        # The other calls hand back the payload as the server wrote it: nothing to decode, so the
        # option would be silently dropped.
        if kwargs.get("binary_columns") and format_name != _ROW_FORMAT:
            raise ChArgumentError("binary_columns applies only to the calls that decode rows.")

        # Unpacked, so a misspelled option is still a TypeError.
        query_options = kwargs.copy()
        query_options.pop("binary_columns", None)
        params = self._core.build_query_params(**cast("_RequestOptions", query_options))

        data: str | FormData
        if external_tables := kwargs.get("external_tables"):
            data = FormData()
            for external_data in build_external_data(external_tables):
                data.add_field(
                    name=external_data.name,
                    value=external_data.content,
                    filename=external_data.filename,
                    content_type=external_data.content_type,
                )

            params["query"] = query
        else:
            data = query

        return params, data

    @asynccontextmanager
    async def _row_stream(
        self, query: str, options: QueryOptions
    ) -> AsyncIterator[tuple[RowBinaryWithNamesAndTypesStreamParser, list[str], dict[str, int]]]:
        params, data = self._prepare_query(query, **options)
        async with self._http_client.stream(self._url, params=params, data=data) as (tz, byte_chunks):
            parser = RowBinaryWithNamesAndTypesStreamParser(
                byte_chunks,
                lazy=self._lazy_decode,
                server_tz=tz,
                nested_as_dict=self._nested_as_dict,
                binary_columns=options.get("binary_columns"),
            )
            with _decoding():
                names, _ = await parser.read_header()
            yield parser, names, {name: idx for idx, name in enumerate(names)}

    async def _fetch(
        self,
        params: dict[str, Any],
        data: str | FormData,
        binary_columns: Collection[str] | str | None = None,
    ) -> list[Row]:
        payload, tz = await self._http_client.read(self._url, params=params, data=data)
        parse = parse_rowbinary_with_names_and_types_lazy if self._lazy_decode else parse_rowbinary_with_names_and_types
        with _decoding():
            names, _, rows = parse(payload, tz, binary_columns=binary_columns, nested_as_dict=self._nested_as_dict)

            index = {name: idx for idx, name in enumerate(names)}
            return [Row(names, values, index) for values in rows]

    async def execute(self, query: str, **kwargs: Unpack[QueryOptions]):
        """Execute query without returning results.

        Raises:
            ChClientError: If query execution fails.
        """
        params, data = self._prepare_query(query, format_name=None, **kwargs)
        await self._http_client.post(self._url, params=params, data=data)

    async def stream(self, query: str, **kwargs: Unpack[QueryOptions]) -> AsyncGenerator[Row, None]:
        """Execute query and iterate over results.

        Leaving the loop early keeps the response open until the generator is closed;
        `contextlib.aclosing` does that on the spot.

        Yields:
            Row: Query result rows.

        Raises:
            ChClientError: If query execution fails.
        """
        async with self._row_stream(query, kwargs) as (parser, names, index):
            async for values in _decoded(parser.rows()):
                yield Row(names, values, index)

    async def stream_batches(
        self, query: str, *, batch_size: int = 1024, **kwargs: Unpack[QueryOptions]
    ) -> AsyncGenerator[list[Row], None]:
        """Stream independent lists of rows in query order.

        Each batch contains ``batch_size`` rows except for a possible shorter last
        batch at successful EOF. Errors discard the unfinished batch. Use
        ``contextlib.aclosing`` to release the response when stopping early.
        """
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
            raise ChArgumentError("batch_size must be a positive integer")
        async with self._row_stream(query, kwargs) as (parser, names, index):
            async for batch in _decoded(parser.batches(batch_size)):
                yield [Row(names, values, index) for values in batch]
                del batch

    async def stream_rows(self, query: str, **kwargs: Unpack[QueryOptions]) -> AsyncGenerator[tuple[Any, ...], None]:
        """Execute query and iterate over results as raw tuples (no `Row` wrapper).

        Leaving the loop early keeps the response open until the generator is closed;
        `contextlib.aclosing` does that on the spot.

        Yields:
            tuple: Query result rows.

        Raises:
            ChClientError: If query execution fails.
        """
        params, data = self._prepare_query(query, **kwargs)
        async with self._http_client.stream(self._url, params=params, data=data) as (tz, byte_chunks):
            parser = RowBinaryWithNamesAndTypesStreamParser(
                byte_chunks,
                lazy=False,
                server_tz=tz,
                nested_as_dict=self._nested_as_dict,
                binary_columns=kwargs.get("binary_columns"),
            )
            with _decoding():
                await parser.read_header()

                async for values in parser.rows():
                    yield tuple(values)

    async def fetch(self, query: str, **kwargs: Unpack[QueryOptions]) -> list[Row]:
        """Execute query and fetch all results.

        Returns:
            list[Row]: List of all result rows.

        Raises:
            ChClientError: If query execution fails.
        """
        params, data = self._prepare_query(query, **kwargs)
        return await self._fetch(params, data, kwargs.get("binary_columns"))

    async def fetch_rows(self, query: str, **kwargs: Unpack[QueryOptions]) -> list[tuple[Any, ...]]:
        """Execute query and fetch all results as raw tuples (no `Row` wrapper).

        Returns:
            list[tuple]: List of all result rows.

        Raises:
            ChClientError: If query execution fails.
        """
        params, data = self._prepare_query(query, **kwargs)
        payload, tz = await self._http_client.read(self._url, params=params, data=data)
        with _decoding():
            _, _, rows = parse_rowbinary_with_names_and_types(
                payload,
                tz,
                as_tuple=True,
                nested_as_dict=self._nested_as_dict,
                binary_columns=kwargs.get("binary_columns"),
            )
            return list(rows)

    async def fetchone(self, query: str, **kwargs: Unpack[QueryOptions]) -> Row | None:
        """Execute query and fetch first result row.

        Returns:
            Row | None: First row or None if no results.

        Raises:
            ChClientError: If query execution fails.
        """
        async with aclosing(self.stream(query, **kwargs)) as rows:
            async for row in rows:
                return row

        return None

    async def fetchval(self, query: str, **kwargs: Unpack[QueryOptions]) -> Any:
        """Execute query and fetch first column of first row.

        Returns:
            Any: First column value or None if no results.

        Raises:
            ChClientError: If query execution fails.
        """
        if row := await self.fetchone(query, **kwargs):
            return row.first()

        return None

    async def fetch_format(self, query: str, format_name: ExportFormat, **kwargs: Unpack[QueryOptions]) -> bytes:
        """Execute query and fetch the whole result encoded in the given ClickHouse output format.

        Args:
            query (str): Query without a FORMAT clause.
            format_name (ExportFormat): ClickHouse output format, e.g. `"Parquet"`, `"CSVWithNames"`, `"JSONEachRow"`.

        Returns:
            bytes: Undecoded result payload as returned by the server.

        Raises:
            ValueError: If the query contains a FORMAT clause.
            ChClientError: If query execution fails.
        """
        params, data = self._prepare_query(query, format_name=format_name, **kwargs)
        payload, _ = await self._http_client.read(self._url, params=params, data=data)
        return payload

    async def stream_format(
        self,
        query: str,
        format_name: ExportFormat,
        **kwargs: Unpack[QueryOptions],
    ) -> AsyncIterator[bytes]:
        """Execute query and stream the result encoded in the given ClickHouse output format.

        If you stop reading early, use ``contextlib.aclosing`` to close the
        generator and release the HTTP response when you leave the block.

        Args:
            query (str): Query without a FORMAT clause.
            format_name (ExportFormat): ClickHouse output format, e.g. `"Parquet"`, `"CSVWithNames"`, `"JSONEachRow"`.

        Yields:
            bytes: Undecoded payload chunks as returned by the server.

        Raises:
            ValueError: If the query contains a FORMAT clause.
            ChClientError: If query execution fails.
        """
        params, data = self._prepare_query(query, format_name=format_name, **kwargs)
        async with self._http_client.stream(self._url, params=params, data=data) as (_, byte_chunks):
            async for chunk in byte_chunks:
                yield chunk

    async def fetch_parquet(self, query: str, **kwargs: Unpack[QueryOptions]) -> bytes:
        """Execute query and fetch all results as Parquet-encoded bytes.

        Deprecated:
            Use `fetch_format(query, "Parquet")` instead.

        Returns:
            bytes: Parquet-encoded result payload.

        Raises:
            ValueError: If the query contains a FORMAT clause.
            ChClientError: If query execution fails.
        """
        _warn_deprecated("fetch_parquet", 'fetch_format(query, "Parquet")')
        return await self.fetch_format(query, "Parquet", **kwargs)

    def stream_parquet(self, query: str, **kwargs: Unpack[QueryOptions]) -> AsyncIterator[bytes]:
        """Execute query and stream Parquet-encoded bytes in chunks.

        Deprecated:
            Use `stream_format(query, "Parquet")` instead.

        Returns:
            AsyncIterator[bytes]: Iterator over Parquet-encoded payload chunks.

        Raises:
            ValueError: If the query contains a FORMAT clause.
            ChClientError: If query execution fails.
        """
        _warn_deprecated("stream_parquet", 'stream_format(query, "Parquet")')
        return self.stream_format(query, "Parquet", **kwargs)

    async def insert(
        self,
        table: str,
        data: InsertData,
        *,
        database: str | None = None,
        column_names: Sequence[str] | None = None,
        settings: Mapping[str, Any] | None = None,
    ):
        """Insert data into a ClickHouse table.

        Rows are serialized and sent as the request goes out, so an iterator or async iterator
        can be inserted without holding all of it in memory. An exception from the source
        propagates unchanged, leaving the rows sent before it inserted.

        Args:
            table (str): Table name.
            data (InsertData): Rows to insert, as dicts or tuples; the first row decides how the
                rest are read.
            database (str | None): Database name (uses default if None).
            column_names (Sequence[str] | None): Column names for tuple data.
            settings (Mapping[str, Any] | None): ClickHouse settings.

        Raises:
            ChClientError: If insertion fails.
        """
        taken = await take_first_row(data)
        if taken is None:
            return

        format_name, rows = serialize_rows(*taken)

        params, statement = self._prepare_insert(
            table, format_name, database=database, column_names=column_names, settings=settings
        )
        await self._http_client.post(self._url, params=params, data=build_insert_body(statement, rows))

    async def insert_format(
        self,
        table: str,
        data: bytes | AsyncIterable[bytes],
        format_name: str,
        *,
        database: str | None = None,
        column_names: Sequence[str] | None = None,
        settings: Mapping[str, Any] | None = None,
    ) -> None:
        """Insert bytes already encoded in a ClickHouse input format.

        Pass a bytes object or an async iterable of byte chunks, such as the result
        of ``stream_format()``. Empty input sends no request. The client closes the
        source iterator if it has ``aclose()``. A failed upload may leave partial writes.

        Args:
            table (str): Destination table.
            data: Encoded data. Chunks may split a row or a binary value.
            format_name (str): ClickHouse input format, e.g. ``Parquet`` or ``Native``.
            database: Destination database. Defaults to the client's database.
            column_names: Destination columns in input order.
            settings: ClickHouse settings for this insert.

        Raises:
            ChArgumentError: If the format name is not a single identifier.
            TypeError: If a chunk is not bytes.
            ChClientError: If insertion fails.
        """
        if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", format_name):
            raise ChArgumentError("Expected a single ClickHouse input format name.")

        params, statement = self._prepare_insert(
            table, format_name, database=database, column_names=column_names, settings=settings
        )
        async with build_format_body(statement, data) as body:
            if body is not None:
                await self._http_client.post(self._url, params=params, data=body)

    def _prepare_insert(
        self,
        table: str,
        format_name: str,
        *,
        database: str | None,
        column_names: Sequence[str] | None,
        settings: Mapping[str, Any] | None,
    ) -> tuple[dict[str, Any], str]:
        columns_clause = f" ({', '.join(quote_identifier(name) for name in column_names)})" if column_names else ""
        statement = f"INSERT INTO {{_db:Identifier}}.{{_table:Identifier}}{columns_clause} FORMAT {format_name}\n"

        params = self._core.build_query_params(
            params={"_db": database or self._database, "_table": table},
            settings=settings,
        )
        return params, statement
