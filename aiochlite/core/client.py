import math
from collections.abc import Mapping
from typing import Any, TypedDict, Unpack

from aiochlite.converters import quote_identifier, to_clickhouse
from aiochlite.exceptions import ChArgumentError

from .models import ExternalTable


class ClientCoreOptions(TypedDict, total=False):
    """Configuration options for ChClientCore."""

    user: str
    password: str
    database: str
    enable_compression: bool


class ChClientCore:
    """
    Core client logic for building requests and parsing responses.

    Args:
        user (str): ClickHouse username.
        password (str): ClickHouse password.
        database (str): Default database name.
        enable_compression (bool): Enable HTTP compression.
    """

    __slots__ = ("_database", "_enable_compression", "_password", "_user")

    def __init__(self, **kwargs: Unpack[ClientCoreOptions]):
        self._user = kwargs.get("user", "default")
        self._password = kwargs.get("password", "")
        self._database = kwargs.get("database", "default")
        self._enable_compression = kwargs.get("enable_compression", False)

    def build_headers(self) -> dict[str, str]:
        # Sent even when empty, to override a credential a caller-supplied session already carries.
        return {"X-ClickHouse-User": self._user, "X-ClickHouse-Key": self._password}

    def build_query_params(
        self,
        *,
        params: Mapping[str, Any] | None = None,
        settings: Mapping[str, Any] | None = None,
        external_tables: dict[str, ExternalTable] | None = None,
    ) -> dict[str, Any]:
        url_params: dict[str, Any] = {
            "database": self._database,
            "output_format_binary_write_json_as_string": 1,
            # Servers before 25.8 quote 64-bit integers, which would decode a JSON number as a string.
            "output_format_json_quote_64bit_integers": 0,
        }

        if self._enable_compression:
            url_params["enable_http_compression"] = "1"

        if settings:
            url_params.update(settings)

        if params:
            for key, value in params.items():
                converted = to_clickhouse(value)
                if isinstance(converted, float) and not math.isfinite(converted):
                    raise ChArgumentError(
                        f"Query parameter {key!r} must be finite, got {converted}. "
                        "Use a SQL literal or pass the value to insert()."
                    )
                url_params[f"param_{key}"] = converted

        if external_tables:
            for name, external_table in external_tables.items():
                url_params[f"{name}_format"] = "JSONCompactEachRow"
                url_params[f"{name}_structure"] = ", ".join(
                    f"{quote_identifier(column)} {column_type}" for column, column_type in external_table.structure
                )

        return url_params
