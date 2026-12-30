import ipaddress
import json
import re
import struct
from collections.abc import AsyncIterator, Collection, Sequence
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from decimal import MAX_EMAX, MIN_EMIN, Context, Decimal
from functools import lru_cache
from types import CodeType
from typing import Any, Callable, Generator, Iterable, Literal, Protocol, overload
from uuid import UUID
from zoneinfo import ZoneInfo

from aiochlite.exceptions import ChArgumentError, ChProtocolError

from ._binary_types import read_binary_type
from ._type_parsing import (
    BINARY_TYPE,
    DECIMAL_PRECISIONS,
    DYNAMIC_OPTIONS,
    FIXED_BINARY_TYPE,
    GEO_TYPES,
    SIMPLE_AGGREGATE_PREFIX,
    decimal_size,
    extract_base_type,
    extract_timezone,
    holds_dynamic,
    holds_text,
    may_hold_nested,
    nested_as_tuples,
    parse_timezone,
    simple_aggregate_element,
    split_nested_field,
    split_tuple_elements,
    split_type_arguments,
    to_binary_type,
    unwrap_wrappers,
)


class _Reader(Protocol):
    def _read(self, size: int) -> memoryview: ...

    def read_int8(self) -> int: ...
    def read_int16(self) -> int: ...
    def read_int32(self) -> int: ...
    def read_int64(self) -> int: ...
    def read_uint8(self) -> int: ...
    def read_uint16(self) -> int: ...
    def read_uint32(self) -> int: ...
    def read_uint64(self) -> int: ...
    def read_float32(self) -> float: ...
    def read_float64(self) -> float: ...
    def read_varuint(self) -> int: ...
    def read_string(self) -> str: ...
    def read_bytes(self, size: int) -> bytes: ...
    def skip(self, size: int): ...

    @property
    def pos(self) -> int: ...


class _ShortData(ValueError):
    """A read past the end of the payload, as opposed to a payload that will not decode."""


class _BinaryReader:
    def __init__(self, data: bytes):
        # Two views of the same payload: memoryview for struct reads, bytes for string slicing,
        # which is much cheaper than slicing a memoryview and converting it back.
        self._raw = data
        self._data = memoryview(data)
        self._pos = 0

    def _read(self, size: int) -> memoryview:
        end = self._pos + size
        if end > len(self._data):
            raise _ShortData("Unexpected end of data")
        chunk = self._data[self._pos : end]
        self._pos = end
        return chunk

    def read_uint8(self) -> int:
        if self._pos >= len(self._data):
            raise _ShortData("Unexpected end of data")
        value = self._data[self._pos]
        self._pos += 1
        return int(value)

    def read_int8(self) -> int:
        if self._pos + 1 > len(self._data):
            raise _ShortData("Unexpected end of data")
        value = struct.unpack_from("<b", self._data, self._pos)[0]
        self._pos += 1
        return value

    def read_uint16(self) -> int:
        if self._pos + 2 > len(self._data):
            raise _ShortData("Unexpected end of data")
        value = struct.unpack_from("<H", self._data, self._pos)[0]
        self._pos += 2
        return value

    def read_int16(self) -> int:
        if self._pos + 2 > len(self._data):
            raise _ShortData("Unexpected end of data")
        value = struct.unpack_from("<h", self._data, self._pos)[0]
        self._pos += 2
        return value

    def read_uint32(self) -> int:
        if self._pos + 4 > len(self._data):
            raise _ShortData("Unexpected end of data")
        value = struct.unpack_from("<I", self._data, self._pos)[0]
        self._pos += 4
        return value

    def read_int32(self) -> int:
        if self._pos + 4 > len(self._data):
            raise _ShortData("Unexpected end of data")
        value = struct.unpack_from("<i", self._data, self._pos)[0]
        self._pos += 4
        return value

    def read_uint64(self) -> int:
        if self._pos + 8 > len(self._data):
            raise _ShortData("Unexpected end of data")
        value = struct.unpack_from("<Q", self._data, self._pos)[0]
        self._pos += 8
        return value

    def read_int64(self) -> int:
        if self._pos + 8 > len(self._data):
            raise _ShortData("Unexpected end of data")
        value = struct.unpack_from("<q", self._data, self._pos)[0]
        self._pos += 8
        return value

    def read_float32(self) -> float:
        if self._pos + 4 > len(self._data):
            raise _ShortData("Unexpected end of data")
        value = struct.unpack_from("<f", self._data, self._pos)[0]
        self._pos += 4
        return value

    def read_float64(self) -> float:
        if self._pos + 8 > len(self._data):
            raise _ShortData("Unexpected end of data")
        value = struct.unpack_from("<d", self._data, self._pos)[0]
        self._pos += 8
        return value

    def read_varuint(self) -> int:
        """Read LEB128 varuint."""
        shift = 0
        result = 0
        while True:
            byte = self.read_uint8()
            result |= (byte & 0x7F) << shift
            if byte < 0x80:
                break
            shift += 7
        return result

    def read_bytes(self, size: int) -> bytes:
        return self._read(size).tobytes()

    def read_string(self) -> str:
        length = self.read_varuint()
        end = self._pos + length
        if end > len(self._raw):
            raise _ShortData("Unexpected end of data")

        value = self._raw[self._pos : end].decode("utf-8")
        self._pos = end
        return value

    @property
    def eof(self) -> bool:
        return self._pos >= len(self._data)

    @property
    def pos(self) -> int:
        return self._pos

    @pos.setter
    def pos(self, value: int):
        self._pos = value

    def skip(self, size: int):
        end = self._pos + size
        if end > len(self._data):
            raise _ShortData("Unexpected end of data")
        self._pos = end


_DECIMAL_ALIASES = {f"Decimal{size * 8}": precision for size, precision in DECIMAL_PRECISIONS.items()}


def _decimal_meta(ch_type: str) -> tuple[int, int]:
    name, _, args = ch_type.partition("(")
    if name in _DECIMAL_ALIASES:
        return _DECIMAL_ALIASES[name], int(args[:-1])
    precision, scale = args[:-1].split(",")
    return int(precision), int(scale)


_EPOCH_DATE = date(1970, 1, 1)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _from_epoch(seconds: int, tz: ZoneInfo) -> datetime:
    """Windows rejects a negative timestamp, so before 1970 the offset is applied by hand."""
    if seconds < 0:
        return (_EPOCH + timedelta(seconds=seconds)).astimezone(tz)

    return datetime.fromtimestamp(seconds, tz=tz)


# Bound for converters shared across queries.
_VALUE_CACHE_SIZE = 4096

# Values kept per column for one query. Sized for a working set, not for a whole column.
_QUERY_VALUE_CACHE_SIZE = 65536


class _ValueCache(dict[Any, Any]):
    """Memoizes a converter for one query. A hit is a plain dict lookup, with no Python frame."""

    __slots__ = ("_convert",)

    def __init__(self, convert: Callable[[Any], Any]):
        super().__init__()
        self._convert = convert

    def __missing__(self, key: Any) -> Any:
        value = self._convert(key)
        # Once full, start over: freezing would miss a working set that moves, and evicting costs more.
        if len(self) >= _QUERY_VALUE_CACHE_SIZE:
            self.clear()

        self[key] = value
        return value


def _value_cache(convert: Callable[[Any], Any]) -> Callable[[Any], Any]:
    """Memoize a converter for one query.

    Bounded because `stream()` holds the cache for the whole result while dropping the rows.
    """
    return _ValueCache(convert).__getitem__


def _server_timezone(ch_type: str, server_tz: str | None) -> ZoneInfo:
    """The wall clock of a column without its own timezone is only knowable from the server's."""
    tz = parse_timezone(server_tz)
    if tz is None:
        raise ChProtocolError(
            f"{ch_type} has no timezone of its own and the response carried no X-ClickHouse-Timezone header."
        )

    return tz


def _datetime_converter(ch_type: str, server_tz: str | None) -> Callable[[int], datetime]:
    """Unix timestamp -> datetime."""
    explicit_tz = extract_timezone(ch_type)
    # An explicit timezone yields an aware datetime; otherwise the wall-clock time is computed
    # in the server timezone and returned naive.
    tz = explicit_tz or _server_timezone(ch_type, server_tz)
    strip_tz = explicit_tz is None

    def _convert(ts: int) -> datetime:
        dt = _from_epoch(ts, tz)
        return dt.replace(tzinfo=None) if strip_tz else dt

    return _convert


def _datetime_reader(ch_type: str, server_tz: str | None) -> Callable[[_Reader], datetime]:
    # Reached through `_reader_for_type`, so this converter outlives the query that built it.
    _dt = lru_cache(maxsize=_VALUE_CACHE_SIZE)(_datetime_converter(ch_type, server_tz))

    def _read_dt(reader: _Reader) -> datetime:
        return _dt(reader.read_uint32())

    return _read_dt


def _time64_converter(ch_type: str) -> Callable[[int], timedelta]:
    """Raw ticks -> timedelta."""
    inner = ch_type[ch_type.index("(") + 1 : ch_type.rindex(")")]
    scale = int(inner.strip())

    if scale <= 6:
        multiplier = 10 ** (6 - scale)

        def _convert(ticks: int) -> timedelta:
            return timedelta(microseconds=ticks * multiplier)
    else:
        divisor = 10 ** (scale - 6)

        def _convert(ticks: int) -> timedelta:
            # Truncated toward zero, as the server itself narrows: `//` would push a negative
            # value one microsecond further from it.
            return timedelta(microseconds=-(-ticks // divisor) if ticks < 0 else ticks // divisor)

    return _convert


def _time64_reader(ch_type: str) -> Callable[[_Reader], timedelta]:
    # Reached through `_reader_for_type`, so this converter outlives the query that built it.
    _td = lru_cache(maxsize=_VALUE_CACHE_SIZE)(_time64_converter(ch_type))

    def _read_time64(reader: _Reader) -> timedelta:
        return _td(reader.read_int64())

    return _read_time64


def _datetime64_converter(ch_type: str, server_tz: str | None) -> Callable[[int], datetime]:
    """Raw ticks -> datetime."""
    inner = ch_type[ch_type.index("(") + 1 : ch_type.rindex(")")]
    parts = [p.strip() for p in inner.split(",")]
    scale = int(parts[0])
    explicit_tz = extract_timezone(ch_type)
    # An explicit timezone yields an aware datetime; otherwise the wall-clock time is computed
    # in the server timezone and returned naive.
    tz = explicit_tz or _server_timezone(ch_type, server_tz)
    strip_tz = explicit_tz is None

    if scale <= 6:
        multiplier = 10 ** (6 - scale)

        def _to_micros(ticks: int) -> int:
            return ticks * multiplier
    else:
        divisor = 10 ** (scale - 6)

        def _to_micros(ticks: int) -> int:
            # Truncated toward zero, as the server itself narrows.
            return -(-ticks // divisor) if ticks < 0 else ticks // divisor

    def _convert(ticks: int) -> datetime:
        base_seconds, micros = divmod(_to_micros(ticks), 1_000_000)
        dt = _from_epoch(base_seconds, tz)
        if micros:
            dt = dt + timedelta(microseconds=micros)
        return dt.replace(tzinfo=None) if strip_tz else dt

    return _convert


def _datetime64_reader(ch_type: str, server_tz: str | None) -> Callable[[_Reader], datetime]:
    # Reached through `_reader_for_type`, so this converter outlives the query that built it.
    _dt64 = lru_cache(maxsize=_VALUE_CACHE_SIZE)(_datetime64_converter(ch_type, server_tz))

    def _read_dt64(reader: _Reader) -> datetime:
        return _dt64(reader.read_int64())

    return _read_dt64


def _decimal_converter(ch_type: str) -> Callable[[int], Decimal]:
    """Raw signed integer -> scaled Decimal."""
    precision, scale = _decimal_meta(ch_type)
    # ClickHouse can return the full signed storage range, even beyond the declared precision.
    # A private context keeps cached values independent of the caller's decimal settings.
    digits = DECIMAL_PRECISIONS[decimal_size(precision)] + 1
    scaleb = Context(prec=digits, Emin=MIN_EMIN, Emax=MAX_EMAX, clamp=0).scaleb
    exponent = Decimal(-scale)

    def _convert(raw: int) -> Decimal:
        return scaleb(raw, exponent)

    return _convert


def _decimal_reader(ch_type: str) -> Callable[[_Reader], Decimal]:
    precision, _ = _decimal_meta(ch_type)
    size = decimal_size(precision)
    # Reached through `_reader_for_type`, so this converter outlives the query that built it.
    _dec = lru_cache(maxsize=_VALUE_CACHE_SIZE)(_decimal_converter(ch_type))

    def _read_dec(reader: _Reader) -> Decimal:
        return _dec(int.from_bytes(reader._read(size), "little", signed=True))

    return _read_dec


def _fixedstring_size(ch_type: str) -> int:
    return int(ch_type[ch_type.index("(") + 1 : ch_type.rindex(")")].strip())


def _fixedstring_from_bytes(raw: bytes) -> str:
    # Strict, as `String` is: replacing bad bytes would hand back a mangled value that reads as
    # text. Binary columns go through `binary_columns`.
    return raw.decode("utf-8").rstrip("\x00")


def _fixedstring_reader(ch_type: str) -> Callable[[_Reader], str]:
    size = _fixedstring_size(ch_type)

    def _read_fixedstring(reader: _Reader) -> str:
        return _fixedstring_from_bytes(reader._read(size).tobytes())

    return _read_fixedstring


def _wide_int_reader(size: int, *, signed: bool) -> Callable[[_Reader], int]:
    """Wide integers, which `struct` has no code for."""

    def _read_wide_int(reader: _Reader) -> int:
        return int.from_bytes(reader._read(size), "little", signed=signed)

    return _read_wide_int


def _signed_int_from_bytes(raw: bytes) -> int:
    return int.from_bytes(raw, "little", signed=True)


def _unsigned_int_from_bytes(raw: bytes) -> int:
    return int.from_bytes(raw, "little", signed=False)


def _binary_reader(reader: _Reader) -> bytes:
    return reader.read_bytes(reader.read_varuint())


def _fixedbinary_reader(ch_type: str) -> Callable[[_Reader], bytes]:
    size = _fixedstring_size(ch_type)

    def _read_fixedbinary(reader: _Reader) -> bytes:
        return reader.read_bytes(size)

    return _read_fixedbinary


@lru_cache(maxsize=512)
def _enum_mapping(ch_type: str) -> dict[int, str]:
    """Parse an Enum8/Enum16 definition into {value: name}: Enum8('a' = 1) -> {1: "a"}."""
    inner = ch_type[ch_type.index("(") + 1 : ch_type.rindex(")")]
    pairs = re.findall(r"'((?:\\.|[^'])*)'\s*=\s*([+-]?\d+)", inner)
    if not pairs:
        raise ValueError(f"Invalid Enum definition: {ch_type}")

    mapping: dict[int, str] = {}
    for raw_name, raw_value in pairs:
        name = raw_name.replace("\\\\", "\\").replace("\\'", "'")
        mapping[int(raw_value)] = name

    return mapping


def _enum_converter(ch_type: str) -> Callable[[int], str]:
    """Raw value -> enum name, or its decimal string when the value is not in the definition."""
    mapping = _enum_mapping(ch_type)

    def _convert(value: int) -> str:
        return mapping.get(value, str(value))

    return _convert


def _enum_reader(ch_type: str) -> Callable[[_Reader], str]:
    base = extract_base_type(ch_type)
    convert = _enum_converter(ch_type)

    if base == "Enum8":

        def _read_enum(reader: _Reader) -> str:
            return convert(reader.read_int8())

        return _read_enum

    if base == "Enum16":

        def _read_enum(reader: _Reader) -> str:
            return convert(reader.read_int16())

        return _read_enum

    raise ValueError(f"Unsupported Enum type: {ch_type}")


def _ipv4_reader(_: str) -> Callable[[_Reader], ipaddress.IPv4Address]:
    def _read_ipv4(reader: _Reader) -> ipaddress.IPv4Address:
        return ipaddress.IPv4Address(reader.read_uint32())

    return _read_ipv4


def _ipv6_reader(_: str) -> Callable[[_Reader], ipaddress.IPv6Address]:
    def _read_ipv6(reader: _Reader) -> ipaddress.IPv6Address:
        return ipaddress.IPv6Address(reader._read(16).tobytes())

    return _read_ipv6


def _array_reader(ch_type: str, server_tz: str | None) -> Callable[[_Reader], list[Any]]:
    inner_type = ch_type[6:-1]
    inner = _reader_for_type(inner_type, server_tz)

    def _read_array(reader: _Reader) -> list[Any]:
        return [inner(reader) for _ in range(reader.read_varuint())]

    return _read_array


def _nested_reader(ch_type: str, server_tz: str | None) -> Callable[[_Reader], list[dict[str, Any]]]:
    fields = (split_nested_field(field) for field in split_type_arguments(ch_type[7:-1]))
    readers = tuple((name, _reader_for_type(field_type, server_tz)) for name, field_type in fields)

    def _read_nested(reader: _Reader) -> list[dict[str, Any]]:
        return [{name: read(reader) for name, read in readers} for _ in range(reader.read_varuint())]

    return _read_nested


def _variant_handler(ch_type: str, resolve: Callable[[str], Callable[[_Reader], Any]]) -> Callable[[_Reader], Any]:
    # The discriminant indexes the header order, even after binary_columns rewrites the types.
    handlers = tuple(resolve(t) for t in split_type_arguments(ch_type[8:-1]))

    def _handle_variant(reader: _Reader) -> Any:
        index = reader.read_uint8()
        if index == 0xFF:
            return None
        if index >= len(handlers):
            raise ValueError(f"Invalid Variant discriminant {index} for {ch_type}")

        return handlers[index](reader)

    return _handle_variant


def _variant_reader(ch_type: str, server_tz: str | None) -> Callable[[_Reader], Any]:
    return _variant_handler(ch_type, lambda t: _reader_for_type(t, server_tz))


def _dynamic_handler(ch_type: str, resolve: Callable[[str], Callable[[_Reader], Any]]) -> Callable[[_Reader], Any]:
    binary, tuples = DYNAMIC_OPTIONS[extract_base_type(ch_type)]

    def _read_dynamic(reader: _Reader) -> Any:
        value_type = read_binary_type(reader)
        if tuples:
            value_type = nested_as_tuples(value_type)
        if binary:
            value_type = to_binary_type(value_type)
        try:
            return resolve(value_type)(reader)
        except RecursionError as error:
            # Nested Dynamic values each start a new descriptor with its own depth counter.
            raise ValueError("Dynamic value nesting too deep") from error

    return _read_dynamic


def _dynamic_reader(ch_type: str, server_tz: str | None) -> Callable[[_Reader], Any]:
    return _dynamic_handler(ch_type, lambda t: _reader_for_type(t, server_tz))


def _map_reader(ch_type: str, server_tz: str | None) -> Callable[[_Reader], dict[Any, Any]]:
    inner = ch_type[ch_type.index("(") + 1 : ch_type.rindex(")")]
    key_type, value_type = split_type_arguments(inner)
    key_reader = _reader_for_type(key_type, server_tz)
    value_reader = _reader_for_type(value_type, server_tz)
    dynamic_keys = holds_dynamic(key_type)

    def _read_map(reader: _Reader) -> dict[Any, Any]:
        count = reader.read_varuint()
        out: dict[Any, Any] = {}
        for _ in range(count):
            key = key_reader(reader)
            value = value_reader(reader)
            try:
                if dynamic_keys and key in out:
                    raise ChProtocolError("Dynamic map keys collide in a Python dict")
                out[key] = value
            except TypeError as error:
                raise ChProtocolError("Unhashable map key") from error
        return out

    return _read_map


def _tuple_reader(ch_type: str, server_tz: str | None) -> Callable[[_Reader], tuple[Any, ...]]:
    inner = ch_type[6:-1]
    element_types = split_tuple_elements(inner)
    readers = tuple(_reader_for_type(t, server_tz) for t in element_types)

    # Unrolling the common sizes avoids a throwaway generator per row. A tuple display evaluates
    # left to right, as a sequential reader requires.
    if len(readers) == 2:
        first, second = readers

        def _read_tuple2(reader: _Reader) -> tuple[Any, ...]:
            return (first(reader), second(reader))

        return _read_tuple2

    if len(readers) == 3:
        first, second, third = readers

        def _read_tuple3(reader: _Reader) -> tuple[Any, ...]:
            return (first(reader), second(reader), third(reader))

        return _read_tuple3

    def _read_tuple(reader: _Reader) -> tuple[Any, ...]:
        return tuple([r(reader) for r in readers])

    return _read_tuple


def _uuid_from_bytes(raw: bytes) -> UUID:
    """ClickHouse writes a UUID as two UInt64 (hi, lo), each little-endian."""
    return UUID(bytes=raw[:8][::-1] + raw[8:][::-1])


def _uuid_reader(reader: _Reader) -> UUID:
    return _uuid_from_bytes(reader._read(16).tobytes())


def _loads_at(text: str, _idx: int) -> tuple[Any, int]:
    """Stand-in where a runtime exposes no C scanner."""
    return json.loads(text), len(text)


# The C scanner `loads` calls once it has checked its arguments and skipped leading whitespace. That
# wrapper is 40% of the decode, and rejecting a second value is part of it, so callers check the
# offset the scanner stopped at instead.
_scan_json = getattr(json.JSONDecoder(), "scan_once", _loads_at)


def _json_reader(reader: _Reader) -> Any:
    text = reader.read_string()
    try:
        value, end = _scan_json(text, 0)
    except StopIteration:  # empty, whitespace-led or truncated
        return json.loads(text)

    return value if end == len(text) else json.loads(text)  # trailing data or whitespace


def _bfloat16_to_float(bits: int) -> float:
    # BFloat16 stores the high half of a Float32. Fill the missing low bits with zeros.
    return struct.unpack("<f", struct.pack("<I", bits << 16))[0]


# Keep the signed count in the declared unit, including calendar units and nanoseconds.
_INTERVAL_TYPES = (
    "IntervalNanosecond",
    "IntervalMicrosecond",
    "IntervalMillisecond",
    "IntervalSecond",
    "IntervalMinute",
    "IntervalHour",
    "IntervalDay",
    "IntervalWeek",
    "IntervalMonth",
    "IntervalQuarter",
    "IntervalYear",
)


_PRIMITIVE_READERS: dict[str, Callable[[_Reader], Any]] = {
    "BFloat16": lambda r: _bfloat16_to_float(r.read_uint16()),
    "Binary": _binary_reader,
    "Bool": lambda r: r.read_uint8() != 0,
    "Float32": lambda r: r.read_float32(),
    "Float64": lambda r: r.read_float64(),
    "Int8": lambda r: r.read_int8(),
    "Int16": lambda r: r.read_int16(),
    "Int32": lambda r: r.read_int32(),
    **dict.fromkeys(("Int64", *_INTERVAL_TYPES), lambda r: r.read_int64()),
    "Int128": _wide_int_reader(16, signed=True),
    "Int256": _wide_int_reader(32, signed=True),
    "Int512": _wide_int_reader(64, signed=True),
    "JSON": _json_reader,
    # `SELECT NULL` types as Nullable(Nothing): the null flag is the whole value.
    "Nothing": lambda _r: None,
    "String": lambda r: r.read_string(),
    "UInt8": lambda r: r.read_uint8(),
    "UInt16": lambda r: r.read_uint16(),
    "UInt32": lambda r: r.read_uint32(),
    "UInt64": lambda r: r.read_uint64(),
    "UInt128": _wide_int_reader(16, signed=False),
    "UInt256": _wide_int_reader(32, signed=False),
    "UInt512": _wide_int_reader(64, signed=False),
}

_COMPLEX_READERS: dict[str, Callable[[str], Callable[[_Reader], Any]]] = {
    "Date": lambda _: lambda r: _EPOCH_DATE + timedelta(days=r.read_uint16()),
    "Date32": lambda _: lambda r: _days_to_date32(r.read_int32()),
    "Time": lambda _: lambda r: timedelta(seconds=r.read_int32()),
    "Time64": _time64_reader,
    "Enum16": _enum_reader,
    "Enum8": _enum_reader,
    "FixedBinary": _fixedbinary_reader,
    "FixedString": _fixedstring_reader,
    "IPv4": _ipv4_reader,
    "IPv6": _ipv6_reader,
    # ClickHouse UUID RowBinary is encoded as two UInt64 (hi, lo), each in little-endian.
    "UUID": lambda _: _uuid_reader,
}

_TZ_AWARE_READERS: dict[str, Callable[[str, str | None], Callable[[_Reader], Any]]] = {
    "Array": _array_reader,
    "DateTime": _datetime_reader,
    "DateTime64": _datetime64_reader,
    "Map": _map_reader,
    "Nested": _nested_reader,
    "Tuple": _tuple_reader,
    "Variant": _variant_reader,
    **dict.fromkeys(DYNAMIC_OPTIONS, _dynamic_reader),
}


def _strip_transparent_once(ch_type: str) -> str | None:
    """The inner type of a wrapper RowBinary leaves no trace of, or None if there is no wrapper."""
    if ch_type.startswith("LowCardinality("):
        return ch_type[15:-1]
    if ch_type.startswith(SIMPLE_AGGREGATE_PREFIX):
        return simple_aggregate_element(ch_type)

    return None


@lru_cache(maxsize=256)
def _reader_for_type(ch_type: str, server_tz: str | None = None) -> Callable[[_Reader], Any]:
    # Ahead of the Nullable branch: a wrapper may hold one, and taking both off at once would
    # drop its null flag.
    transparent = _strip_transparent_once(ch_type)
    if transparent is not None:
        return _reader_for_type(transparent, server_tz)

    if ch_type.startswith("Nullable("):
        inner = _reader_for_type(ch_type[9:-1], server_tz)

        def _read_nullable(reader: _Reader) -> Any:
            return None if reader.read_uint8() else inner(reader)

        return _read_nullable

    ch_type = unwrap_wrappers(ch_type)
    ch_type = GEO_TYPES.get(ch_type, ch_type)
    base = extract_base_type(ch_type)

    primitive = _PRIMITIVE_READERS.get(base)
    if primitive is not None:
        return primitive

    if base.startswith("Decimal"):
        return _decimal_reader(ch_type)

    tz_handler = _TZ_AWARE_READERS.get(base)
    if tz_handler is not None:
        return tz_handler(ch_type, server_tz)

    handler = _COMPLEX_READERS.get(base)
    if handler is not None:
        return handler(ch_type)

    raise ValueError(f"Unsupported RowBinary type: {ch_type}")


_STRUCT_CODES: dict[str, str] = {
    "Bool": "?",
    "Float32": "f",
    "Float64": "d",
    "Int8": "b",
    "Int16": "h",
    "Int32": "i",
    **dict.fromkeys(("Int64", *_INTERVAL_TYPES), "q"),
    "UInt8": "B",
    "UInt16": "H",
    "UInt32": "I",
    "UInt64": "Q",
}

# 16-, 32- and 64-byte decimals have no integer code, so they travel as raw bytes and are widened
# by their converter.
_DECIMAL_STRUCT_CODES: dict[int, str] = {4: "i", 8: "q", 16: "16s", 32: "32s", 64: "64s"}


def _days_to_date(days: int) -> date:
    return _EPOCH_DATE + timedelta(days=days)


def _days_to_date32(days: int) -> date:
    """Same, for the one type that can hold a day `date` cannot: ClickHouse 26.8 widened `Date32` to year 0."""
    try:
        return _EPOCH_DATE + timedelta(days=days)
    except OverflowError:
        raise ChProtocolError(
            f"Date32 value {days} days from 1970-01-01 is outside the range datetime.date can hold "
            f"({date.min} to {date.max})."
        ) from None


def _seconds_to_timedelta(seconds: int) -> timedelta:
    return timedelta(seconds=seconds)


# Fixed-width types whose raw scalar still needs converting. Each entry returns the struct format
# code plus the converter, or None where the code already yields the value (`FixedBinary`).
_FIXED_CONVERTERS: dict[str, Callable[[str, str | None], tuple[str, Callable[[Any], Any] | None]]] = {
    "BFloat16": lambda _ch_type, _tz: ("H", _bfloat16_to_float),
    "Date": lambda _ch_type, _tz: ("H", _days_to_date),
    "Date32": lambda _ch_type, _tz: ("i", _days_to_date32),
    "DateTime": lambda ch_type, tz: ("I", _value_cache(_datetime_converter(ch_type, tz))),
    "DateTime64": lambda ch_type, tz: ("q", _value_cache(_datetime64_converter(ch_type, tz))),
    "Enum8": lambda ch_type, _tz: ("b", _enum_converter(ch_type)),
    "Enum16": lambda ch_type, _tz: ("h", _enum_converter(ch_type)),
    # Raw bytes for the same reason the wide decimals are.
    "Int128": lambda _ch_type, _tz: ("16s", _signed_int_from_bytes),
    "Int256": lambda _ch_type, _tz: ("32s", _signed_int_from_bytes),
    "Int512": lambda _ch_type, _tz: ("64s", _signed_int_from_bytes),
    "UInt128": lambda _ch_type, _tz: ("16s", _unsigned_int_from_bytes),
    "UInt256": lambda _ch_type, _tz: ("32s", _unsigned_int_from_bytes),
    "UInt512": lambda _ch_type, _tz: ("64s", _unsigned_int_from_bytes),
    "FixedBinary": lambda ch_type, _tz: (f"{_fixedstring_size(ch_type)}s", None),
    "FixedString": lambda ch_type, _tz: (f"{_fixedstring_size(ch_type)}s", _fixedstring_from_bytes),
    "IPv4": lambda _ch_type, _tz: ("I", ipaddress.IPv4Address),
    "IPv6": lambda _ch_type, _tz: ("16s", ipaddress.IPv6Address),
    "Time": lambda _ch_type, _tz: ("i", _seconds_to_timedelta),
    "Time64": lambda ch_type, _tz: ("q", _value_cache(_time64_converter(ch_type))),
    "UUID": lambda _ch_type, _tz: ("16s", _uuid_from_bytes),
}


def _wide_decimal_converter(ch_type: str) -> Callable[[bytes], Decimal]:
    """Raw little-endian bytes -> scaled Decimal, for precisions past 64 bits."""
    scale = _decimal_converter(ch_type)

    def _convert(raw: bytes) -> Decimal:
        return scale(int.from_bytes(raw, "little", signed=True))

    return _convert


def _fixed_field(ch_type: str, server_tz: str | None) -> tuple[str, Callable[[Any], Any] | None] | None:
    """Struct format code and optional converter, or None if the column is not fixed-width."""
    # A Nullable value is prefixed with a null flag, so its width varies from row to row.
    if "Nullable(" in ch_type:
        return None

    unwrapped = unwrap_wrappers(ch_type)
    base = extract_base_type(unwrapped)

    code = _STRUCT_CODES.get(base)
    if code is not None:
        return code, None

    build = _FIXED_CONVERTERS.get(base)
    if build is not None:
        return build(unwrapped, server_tz)

    if base.startswith("Decimal"):
        precision, _ = _decimal_meta(unwrapped)
        size = decimal_size(precision)
        decimal_code = _DECIMAL_STRUCT_CODES.get(size)
        if decimal_code is None:
            return None

        widen = _wide_decimal_converter if decimal_code.endswith("s") else _decimal_converter
        return decimal_code, _value_cache(widen(unwrapped))

    return None


_ConvSlots = list[tuple[int, Callable[[Any], Any]]]


def _fixed_row_layout(types: list[str], server_tz: str | None) -> tuple[struct.Struct, _ConvSlots] | None:
    """One struct covering the whole row, or None if any column varies in width."""
    # An empty format would make a zero-width row, which `iter_unpack` rejects.
    if not types:
        return None

    codes: list[str] = []
    conv_slots: _ConvSlots = []
    for idx, ch_type in enumerate(types):
        field = _fixed_field(ch_type, server_tz)
        if field is None:
            return None

        code, convert = field
        codes.append(code)
        if convert is not None:
            conv_slots.append((idx, convert))

    return struct.Struct(f"<{''.join(codes)}"), conv_slots


def _bulk_decode(
    data: bytes,
    start: int,
    unpacker: struct.Struct,
    conv_slots: _ConvSlots,
    *,
    as_tuple: bool,
) -> list[Any]:
    """Decode every row of a fixed-width payload with one `iter_unpack` over the body."""
    try:
        # The length check is upfront, so a truncated body raises before any row is built.
        unpacked = unpacker.iter_unpack(memoryview(data)[start:])
    except struct.error as error:
        # A body that is not a whole number of rows is a bad response, not a bad call.
        raise ValueError("Unexpected end of data") from error

    if not conv_slots:
        return list(unpacked) if as_tuple else [list(values) for values in unpacked]

    rows: list[Any] = []
    append = rows.append
    # Two loops rather than a per-row branch on `as_tuple`.
    if as_tuple:
        for values in unpacked:
            row = list(values)
            for idx, convert in conv_slots:
                row[idx] = convert(row[idx])
            append(tuple(row))
    else:
        for values in unpacked:
            row = list(values)
            for idx, convert in conv_slots:
                row[idx] = convert(row[idx])
            append(row)

    return rows


class _BatchDecoder(Protocol):
    def __call__(self, data: Any, pos: int, end: int, limit: int | None = None) -> tuple[list[Any], int]: ...


def _bulk_batch(unpacker: struct.Struct, conv_slots: _ConvSlots) -> _BatchDecoder:
    """`_bulk_decode` as a batch over whole rows, for the streaming loop."""
    width = unpacker.size

    def batch(data: Any, pos: int, end: int, limit: int | None = None) -> tuple[list[Any], int]:
        count = (end - pos) // width
        if limit is not None:
            count = min(count, limit)
        if not count:
            return [], pos

        stop = pos + count * width
        # A memoryview would block the resize that feeding the next chunk does.
        return _bulk_decode(bytes(data[pos:stop]), 0, unpacker, conv_slots, as_tuple=False), stop

    return batch


def _read_varint(data: bytes, pos: int, end: int) -> tuple[int, int]:
    """LEB128 from `pos`, or `(-1, pos)` if it runs past `end`. Called by generated code."""
    result = 0
    shift = 0
    while True:
        if pos >= end:
            return -1, pos

        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if byte < 0x80:
            return result, pos

        shift += 7


# An array's length is only known per row, so a Struct is built per element count. A column of
# many distinct lengths would otherwise keep one for each.
_ARRAY_UNPACKER_CACHE = 256


class _ArrayUnpackers(dict[int, Callable[..., tuple[Any, ...]]]):
    """`unpack_from` for a run of `count` elements of one type."""

    __slots__ = ("_code",)

    def __init__(self, code: str):
        super().__init__()
        self._code = code

    def __missing__(self, count: int) -> Callable[..., tuple[Any, ...]]:
        if len(self) >= _ARRAY_UNPACKER_CACHE:
            self.clear()

        # Repeated rather than prefixed with the count: `3` before `16s` would read one 316-byte
        # string instead of three 16-byte ones.
        value = self[count] = struct.Struct(f"<{self._code * count}").unpack_from
        return value


def _read_string_array(data: bytes, pos: int, count: int, end: int) -> tuple[list[str] | None, int]:
    """`count` strings from `pos`, or `(None, pos)` if they run past `end`. Called by generated
    code: a `break` from an inner loop would leave the row loop running."""
    values: list[str] = []
    append = values.append
    for _ in range(count):
        length, pos = _read_varint(data, pos, end)
        stop = pos + length
        if length < 0 or stop > end:
            return None, pos

        append(data[pos:stop].decode())
        pos = stop

    return values, pos


def _read_bytes_array(data: bytes, pos: int, count: int, end: int) -> tuple[list[bytes] | None, int]:
    """`_read_string_array` without the decode."""
    values: list[bytes] = []
    append = values.append
    for _ in range(count):
        length, pos = _read_varint(data, pos, end)
        stop = pos + length
        if length < 0 or stop > end:
            return None, pos

        # `bytes()`: streaming feeds a bytearray, and slicing it would give one back.
        append(bytes(data[pos:stop]))
        pos = stop

    return values, pos


def _strip_transparent(ch_type: str) -> str:
    unwrapped = ch_type.strip()
    while unwrapped.endswith(")"):
        inner = _strip_transparent_once(unwrapped)
        if inner is None:
            break
        unwrapped = inner.strip()

    return unwrapped


def _codegen_value_type(ch_type: str) -> str:
    """The type whose converter the column needs, with the wrappers around it taken off."""
    unwrapped = _strip_transparent(ch_type)
    if unwrapped.startswith("Array(") and unwrapped.endswith(")"):
        unwrapped = _strip_transparent(unwrapped[6:-1])
    if unwrapped.startswith("Nullable(") and unwrapped.endswith(")"):
        return _strip_transparent(unwrapped[9:-1])

    return unwrapped


def _codegen_nullable_kind(inner_type: str, server_tz: str | None, depth: int) -> tuple[str, Any]:
    inner = _codegen_kind(inner_type, server_tz, depth)
    return ("reader", None) if inner is None or inner[0] == "reader" else ("nullable", (inner_type, inner))


def _codegen_array_kind(element_type: str, server_tz: str | None, depth: int) -> tuple[str, Any]:
    element = _strip_transparent(element_type)
    if element == "String":
        return "array_string", None

    if element == BINARY_TYPE:
        return "array_binary", None

    # A flat array reads in one struct call, which beats any per-element loop.
    field = _fixed_field(element, server_tz)
    if field is not None:
        return "array_fixed", field[0]

    kind = _codegen_kind(element_type, server_tz, depth)
    return ("reader", None) if kind is None or kind[0] == "reader" else ("array", (element_type, kind))


def _codegen_tuple_kind(element_types: str, server_tz: str | None, depth: int) -> tuple[str, Any]:
    elements: list[tuple[str, str, Any]] = []
    for element in split_tuple_elements(element_types):
        kind = _codegen_kind(element, server_tz, depth)
        if kind is None or kind[0] == "reader":
            return "reader", None

        elements.append((element, kind[0], kind[1]))

    return ("tuple", elements) if elements else ("reader", None)


def _codegen_map_kind(pair_types: str, server_tz: str | None, depth: int) -> tuple[str, Any]:
    pair = split_type_arguments(pair_types)
    if len(pair) != 2:
        return "reader", None

    entries: list[tuple[str, str, Any]] = []
    for element in pair:
        kind = _codegen_kind(element, server_tz, depth)
        if kind is None or kind[0] == "reader":
            return "reader", None

        entries.append((element, kind[0], kind[1]))

    return "map", entries


_CODEGEN_CONTAINERS: dict[str, Callable[[str, str | None, int], tuple[str, Any]]] = {
    "Nullable(": _codegen_nullable_kind,
    "Array(": _codegen_array_kind,
    "Tuple(": _codegen_tuple_kind,
    "Map(": _codegen_map_kind,
}

# Containers deep enough to nest this far are rare, and each level multiplies the code emitted.
_MAX_CODEGEN_DEPTH = 4

# Variable-width scalars read inline, each by the emitter its kind names.
_CODEGEN_SCALAR_KINDS: dict[str, str] = {"String": "string", BINARY_TYPE: "binary", "JSON": "json"}


def _codegen_kind(ch_type: str, server_tz: str | None, depth: int = 0) -> tuple[str, Any] | None:
    """The kind tag the emitters dispatch on, paired with whatever that kind needs.

    `("fixed", code)`, `("string", None)`, `("binary", None)`, `("json", None)`,
    `("nullable", inner)`, `("array_fixed", code)`, `("array_string", None)`,
    `("array_binary", None)`, `("array", element)`, `("tuple", elements)`, `("map", entries)`,
    or `("reader", None)` for a column read through its own closure.
    """
    unwrapped = _strip_transparent(ch_type)
    unwrapped = GEO_TYPES.get(unwrapped, unwrapped)

    for prefix, build in _CODEGEN_CONTAINERS.items():
        if unwrapped.startswith(prefix) and unwrapped.endswith(")"):
            if depth >= _MAX_CODEGEN_DEPTH:
                return "reader", None

            return build(unwrapped[len(prefix) : -1], server_tz, depth + 1)

    field = _fixed_field(unwrapped, server_tz)
    if field is not None:
        return "fixed", field[0]

    scalar = _CODEGEN_SCALAR_KINDS.get(unwrapped)
    if scalar is not None:
        return scalar, None

    # Everything else is read in place by its own closure, so one uncovered column no longer costs
    # the whole row its compiled path.
    return "reader", None


def _emit_fixed_run(slots: list[str], codes: str, converted: set[str], indent: str, short: str) -> list[str]:
    unpacker = struct.Struct(f"<{codes}")
    targets = ", ".join(f"v{slot}" for slot in slots)
    lines = [
        f"{indent}_e = p + {unpacker.size}",
        f"{indent}if _e > end: {short}",
        f"{indent}{targets}{',' if len(slots) == 1 else ''} = _s{slots[0]}(data, p)",
        f"{indent}p = _e",
    ]
    lines += [f"{indent}v{slot} = _c{slot}(v{slot})" for slot in slots if slot in converted]
    return lines


def _emit_varuint(indent: str, short: str) -> list[str]:
    """Read a length or element count into `_l`."""
    return [
        f"{indent}if p >= end: {short}",
        f"{indent}_l = data[p]",
        f"{indent}p += 1",
        # One byte covers any value below 128, which is nearly every length and count.
        f"{indent}if _l > 0x7F:",
        f"{indent}    _l, p = _varint(data, p - 1, end)",
        f"{indent}    if _l < 0: {short}",
    ]


def _emit_string(slot: str, indent: str, short: str) -> list[str]:
    return [
        *_emit_varuint(indent, short),
        f"{indent}_e = p + _l",
        f"{indent}if _e > end: {short}",
        f"{indent}v{slot} = data[p:_e].decode()",
        f"{indent}p = _e",
    ]


def _emit_binary(slot: str, indent: str, short: str) -> list[str]:
    return [
        *_emit_varuint(indent, short),
        f"{indent}_e = p + _l",
        f"{indent}if _e > end: {short}",
        # `bytes()`: streaming feeds a bytearray. Over `bytes` it hands back the same object.
        f"{indent}v{slot} = bytes(data[p:_e])",
        f"{indent}p = _e",
    ]


def _emit_array_fixed(slot: str, code: str, converted: set[str], indent: str, short: str) -> list[str]:
    size = struct.calcsize(f"<{code}")
    elements = f"_u{slot}[_l](data, p)"
    return [
        *_emit_varuint(indent, short),
        f"{indent}_e = p + _l * {size}",
        f"{indent}if _e > end: {short}",
        # One struct call for the whole array, where the reader path costs one per element.
        f"{indent}v{slot} = " + (f"[_c{slot}(_x) for _x in {elements}]" if slot in converted else f"list({elements})"),
        f"{indent}p = _e",
    ]


def _emit_array_string(slot: str, indent: str, short: str) -> list[str]:
    return [
        *_emit_varuint(indent, short),
        f"{indent}v{slot}, p = _strings(data, p, _l, end)",
        f"{indent}if v{slot} is None: {short}",
    ]


def _emit_array_binary(slot: str, indent: str, short: str) -> list[str]:
    return [
        *_emit_varuint(indent, short),
        f"{indent}v{slot}, p = _binaries(data, p, _l, end)",
        f"{indent}if v{slot} is None: {short}",
    ]


def _emit_json(slot: str, indent: str, short: str) -> list[str]:
    """Scans the text in place. Stopping short of the end means something follows the value, and
    only `loads` treats that as an error."""
    return [
        *_emit_string(slot, indent, short),
        f"{indent}try:",
        f"{indent}    _jv, _jn = _scan(v{slot}, 0)",
        f"{indent}except StopIteration:",
        f"{indent}    _jn = -1",
        f"{indent}v{slot} = _jv if _jn == len(v{slot}) else _loads(v{slot})",
    ]


# The emitters needing nothing but a slot; the rest also register something in the namespace.
_SIMPLE_EMITTERS: dict[str, Callable[[str, str, str], list[str]]] = {
    "string": _emit_string,
    "binary": _emit_binary,
    "json": _emit_json,
    "array_string": _emit_array_string,
    "array_binary": _emit_array_binary,
}


def _emit_reader(slot: str, indent: str, short: str) -> list[str]:
    """Read one column through its closure, handing it the cursor and taking it back.

    `_pos` rather than the property: the generated code is part of this module, and the property
    would cost two calls a row.
    """
    return [
        f"{indent}_r._pos = p",
        f"{indent}try:",
        f"{indent}    v{slot} = _f{slot}(_r)",
        f"{indent}except _Short: {short}",
        f"{indent}p = _r._pos",
    ]


def _emit_null_flag(slot: str, indent: str, short: str) -> list[str]:
    """The flag byte; the value itself follows in the `else`."""
    return [
        f"{indent}if p >= end: {short}",
        f"{indent}_n = data[p]",
        f"{indent}p += 1",
        f"{indent}if _n:",
        f"{indent}    v{slot} = None",
        f"{indent}else:",
    ]


class _Emitter:
    """Builds the body of one compiled decoder, collecting what its globals need along the way."""

    __slots__ = ("_server_tz", "converted", "converters", "namespace", "prelude")

    def __init__(self, server_tz: str | None):
        self._server_tz = server_tz
        # Helper functions compiled alongside the decoder, for containers whose elements are read
        # in a loop: a `break` there would leave that loop rather than the row.
        self.prelude: list[str] = []
        self.namespace: dict[str, Any] = {
            "_varint": _read_varint,
            "_strings": _read_string_array,
            "_binaries": _read_bytes_array,
            "_Reader": _BinaryReader,
            "_Short": _ShortData,
            "_scan": _scan_json,
            "_loads": json.loads,
        }
        # Slot -> the type whose converter it needs. Kept as types rather than converters: those
        # memoize per query, and the compiled decoder is cached for the life of the process.
        self.converters: dict[str, str] = {}
        self.converted: set[str] = set()

    def _register_converter(self, slot: str, ch_type: str):
        field = _fixed_field(_codegen_value_type(ch_type), self._server_tz)
        if field is not None and field[1] is not None:
            self.converters[slot] = ch_type
            self.converted.add(slot)

    def emit(
        self,
        slots: list[str],
        types: Sequence[str],
        kinds: list[tuple[str, Any]],
        indent: str,
        short: str = "break",
    ) -> list[str]:
        """Lines decoding `types` back to back, one slot each."""
        body: list[str] = []
        index = 0
        while index < len(kinds):
            lines, index = self._emit_one(index, slots, types, kinds, indent, short)
            body += lines

        return body

    def _emit_one(
        self,
        index: int,
        slots: list[str],
        types: Sequence[str],
        kinds: list[tuple[str, Any]],
        indent: str,
        short: str,
    ) -> tuple[list[str], int]:
        # Only the emitters that apply `_c{slot}` register one; the rest reach their converters
        # through the elements they emit.
        if kinds[index][0] != "fixed":
            return self._emit_scalar(slots[index], kinds[index], types[index], indent, short), index + 1

        # Consecutive fixed-width columns share one struct call, as in the bulk path.
        run: list[str] = []
        codes = ""
        while index < len(kinds) and kinds[index][0] == "fixed":
            self._register_converter(slots[index], types[index])
            run.append(slots[index])
            codes += kinds[index][1]
            index += 1

        self.namespace[f"_s{run[0]}"] = struct.Struct(f"<{codes}").unpack_from
        return _emit_fixed_run(run, codes, self.converted, indent, short), index

    def _emit_scalar(self, slot: str, kind: tuple[str, Any], ch_type: str, indent: str, short: str) -> list[str]:
        simple = _SIMPLE_EMITTERS.get(kind[0])
        if simple is not None:
            return simple(slot, indent, short)

        if kind[0] == "reader":
            self.namespace[f"_f{slot}"] = _reader_for_type(ch_type, self._server_tz)
            return _emit_reader(slot, indent, short)

        if kind[0] == "array_fixed":
            self._register_converter(slot, ch_type)
            self.namespace[f"_u{slot}"] = _ArrayUnpackers(kind[1])
            return _emit_array_fixed(slot, kind[1], self.converted, indent, short)

        if kind[0] == "nullable":
            # The null flag makes the width vary, so the column cannot join a run.
            inner_type, inner_kind = kind[1]
            nested = f"{indent}    "
            return _emit_null_flag(slot, indent, short) + self.emit([slot], [inner_type], [inner_kind], nested, short)

        return self._emit_grouped(slot, kind, indent, short)

    def _emit_grouped(self, slot: str, kind: tuple[str, Any], indent: str, short: str) -> list[str]:
        """A container whose elements are emitted as a group of their own."""
        if kind[0] == "array":
            return self._emit_array(slot, kind[1], indent, short)

        if kind[0] == "map":
            return self._emit_map(slot, kind[1], indent, short)

        assert kind[0] == "tuple", kind[0]
        return self._emit_tuple(slot, kind[1], indent, short)

    def _emit_array(self, slot: str, element: tuple[str, tuple[str, Any]], indent: str, short: str) -> list[str]:
        """An element that has to be walked one at a time, so the loop lives in a helper, as a map's does."""
        element_type, element_kind = element
        body = self.emit([f"{slot}_e"], [element_type], [element_kind], "        ", "return None, p")
        self.prelude += [
            f"def _a{slot}(data, p, count, end):",
            "    out = []",
            "    for _ in range(count):",
            *body,
            f"        out.append(v{slot}_e)",
            "    return out, p",
            "",
        ]
        return [
            *_emit_varuint(indent, short),
            f"{indent}v{slot}, p = _a{slot}(data, p, _l, end)",
            f"{indent}if v{slot} is None: {short}",
        ]

    def _emit_tuple(self, slot: str, elements: list[tuple[str, str, Any]], indent: str, short: str) -> list[str]:
        """A tuple carries no count, so its elements are just more columns sharing the row."""
        slots = [f"{slot}_{index}" for index in range(len(elements))]
        types = [element[0] for element in elements]
        kinds = [(element[1], element[2]) for element in elements]
        body = self.emit(slots, types, kinds, indent, short)
        body.append(f"{indent}v{slot} = ({', '.join(f'v{name}' for name in slots)},)")
        return body

    def _emit_map(self, slot: str, entries: list[tuple[str, str, Any]], indent: str, short: str) -> list[str]:
        """Pairs are read in a loop, so they go into a helper that reports short data by returning."""
        slots = [f"{slot}_k", f"{slot}_v"]
        types = [entry[0] for entry in entries]
        kinds = [(entry[1], entry[2]) for entry in entries]
        pair = self.emit(slots, types, kinds, "        ", "return None, p")
        self.prelude += [
            f"def _m{slot}(data, p, count, end):",
            "    out = {}",
            "    for _ in range(count):",
            *pair,
            f"        out[v{slot}_k] = v{slot}_v",
            "    return out, p",
            "",
        ]
        return [
            *_emit_varuint(indent, short),
            f"{indent}v{slot}, p = _m{slot}(data, p, _l, end)",
            f"{indent}if v{slot} is None: {short}",
        ]


@lru_cache(maxsize=256)
def _compiled_row_decoder(
    types: tuple[str, ...],
    server_tz: str | None,
    *,
    as_tuple: bool,
) -> tuple[CodeType, dict[str, Any], tuple[tuple[str, str], ...]] | None:
    """Code and schema-derived globals for a decoder over `types`, or None if unsupported.

    The converters are left out: they memoize per query, so caching them here would keep every
    decoded value for the life of the process.
    """
    kinds = [_codegen_kind(ch_type, server_tz) for ch_type in types]
    if not kinds or any(kind is None for kind in kinds):
        return None

    # With nothing to emit inline the compiled loop would only wrap the reader calls it already
    # makes, so the plain reader path stays.
    if all(kind is not None and kind[0] == "reader" for kind in kinds):
        return None

    emitter = _Emitter(server_tz)
    slots = [str(column) for column in range(len(types))]
    body = emitter.emit(slots, types, [kind for kind in kinds if kind is not None], "        ")

    values = ", ".join(f"v{slot}" for slot in slots)
    # Held for the whole call, so its view of the payload is released before the caller can feed
    # the buffer again and resize it.
    reader = ["    _r = _Reader(data)"] if any(name.startswith("_f") for name in emitter.namespace) else []
    # Every compiled row consumes at least one byte. Bound the iteration count
    # once per call, without a separate cache entry for each batch size.
    source = "\n".join(
        [
            *emitter.prelude,
            "def _decode(data, pos, end, limit=None):",
            "    rows = []",
            "    append = rows.append",
            *reader,
            "    for _ in range(end - pos if limit is None else limit):",
            "        if pos >= end: break",
            # `p` advances through the row and is committed only once the row is whole, so a
            # partial trailing row leaves `pos` on a row boundary.
            "        p = pos",
            *body,
            f"        append({f'({values},)' if as_tuple else f'[{values}]'})",
            "        pos = p",
            "    return rows, pos",
        ]
    )

    code = compile(source, f"<rowbinary:{','.join(types)}>", "exec")
    return code, emitter.namespace, tuple(emitter.converters.items())


def _row_decoder(
    types: list[str],
    server_tz: str | None,
    *,
    as_tuple: bool,
) -> _BatchDecoder | None:
    """Decoder specialized to this schema, or None if every column needs the reader path."""
    compiled = _compiled_row_decoder(tuple(types), server_tz, as_tuple=as_tuple)
    if compiled is None:
        return None

    code, schema_globals, converters = compiled
    namespace = dict(schema_globals)
    for slot, ch_type in converters:
        field = _fixed_field(_codegen_value_type(ch_type), server_tz)
        assert field is not None
        namespace[f"_c{slot}"] = field[1]

    exec(code, namespace)  # noqa: S102
    return namespace["_decode"]


def _batch_decoder(types: list[str], server_tz: str | None) -> _BatchDecoder | None:
    """Decoder that takes as many whole rows as a buffer holds, or None if the schema needs the
    reader path."""
    layout = _fixed_row_layout(types, server_tz)
    if layout is not None:
        return _bulk_batch(*layout)

    return _row_decoder(types, server_tz, as_tuple=False)


def decode_types(
    names: list[str], types: list[str], binary_columns: Collection[str] | str | None, *, nested_as_dict: bool = False
) -> list[str]:
    """The types the decoders are built from, with `binary_columns` rewritten to bytes.

    Args:
        names (list[str]): Column names from the header.
        types (list[str]): Column types from the header.
        nested_as_dict (bool): Keep field names in Nested elements as dictionary keys.
        binary_columns (Collection[str] | str | None): Columns to decode as ``bytes``, or one
            column name.

    Returns:
        list[str]: `types` itself when there is nothing to rewrite, else a rewritten copy.

    Raises:
        ChArgumentError: If a name is not a result column or holds no text.
    """
    # The rewritten schema is also the decoder cache key. Keep the original header intact.
    if not nested_as_dict and any(map(may_hold_nested, types)):
        types = [nested_as_tuples(tp) for tp in types]

    if not binary_columns:
        return types

    # A `str` is a `Collection[str]`, and iterating one would look for columns named `b`, `l`, `o`.
    wanted = frozenset([binary_columns] if isinstance(binary_columns, str) else binary_columns)
    missing = wanted.difference(names)
    if missing:
        raise ChArgumentError(f"binary_columns names columns the query did not select: {', '.join(sorted(missing))}")

    textless = sorted(
        name for name, ch_type in zip(names, types, strict=True) if name in wanted and not holds_text(ch_type)
    )
    if textless:
        raise ChArgumentError(f"binary_columns names columns holding no String/FixedString: {', '.join(textless)}")

    return [to_binary_type(ch_type) if name in wanted else ch_type for name, ch_type in zip(names, types, strict=True)]


def _utf8_error(names: list[str], types: list[str], error: UnicodeDecodeError) -> ChProtocolError:
    """A failed decode reported as what it is, with the columns it could have come from."""
    candidates = [name for name, ch_type in zip(names, types, strict=True) if holds_text(ch_type)]
    hint = (
        f" Pass binary_columns={{{', '.join(repr(name) for name in candidates)}}} to read it as bytes."
        if candidates
        else ""
    )
    return ChProtocolError(f"A String/FixedString column holds bytes that are not UTF-8: {error}.{hint}")


@contextmanager
def _utf8_errors(names: list[str], types: list[str]) -> Generator[None, None, None]:
    try:
        yield
    except UnicodeDecodeError as error:
        raise _utf8_error(names, types, error) from error


@overload
def parse_rowbinary_with_names_and_types(
    data: bytes,
    server_tz: str | None = ...,
    *,
    as_tuple: Literal[False] = ...,
    binary_columns: Collection[str] | str | None = ...,
    nested_as_dict: bool = ...,
) -> tuple[list[str], list[str], Iterable[list[Any]]]: ...


@overload
def parse_rowbinary_with_names_and_types(
    data: bytes,
    server_tz: str | None = ...,
    *,
    as_tuple: Literal[True],
    binary_columns: Collection[str] | str | None = ...,
    nested_as_dict: bool = ...,
) -> tuple[list[str], list[str], Iterable[tuple[Any, ...]]]: ...


def parse_rowbinary_with_names_and_types(
    data: bytes,
    server_tz: str | None = None,
    *,
    as_tuple: bool = False,
    binary_columns: Collection[str] | str | None = None,
    nested_as_dict: bool = False,
) -> tuple[list[str], list[str], Iterable[Any]]:
    """
    Parse RowBinaryWithNamesAndTypes payload and return header and row iterator.

    Args:
        data (bytes): RowBinaryWithNamesAndTypes payload.
        server_tz (str | None): Fallback timezone name for ``DateTime``/``DateTime64`` columns
            that carry no explicit timezone (the ClickHouse server timezone).
        as_tuple (bool): Yield tuples instead of lists, avoiding a second pass over every row.
        nested_as_dict (bool): Keep field names in Nested elements as dictionary keys.
        binary_columns (Collection[str] | str | None): Columns whose ``String``/``FixedString``
            parts are decoded as ``bytes`` rather than ``str``, or one column name.

    Returns:
        names: list of column names
        types: list of ClickHouse types, as the server named them
        rows: iterable of rows (list or tuple of values)
    """
    reader = _BinaryReader(data)
    column_count = reader.read_varuint()
    names = [reader.read_string() for _ in range(column_count)]
    types = [reader.read_string() for _ in range(column_count)]
    decoded = decode_types(names, types, binary_columns, nested_as_dict=nested_as_dict)

    # A fixed-width row makes the body one repeating struct: one pass, and a list not a generator.
    layout = _fixed_row_layout(decoded, server_tz)
    if layout is not None:
        with _utf8_errors(names, types):
            return names, types, _bulk_decode(data, reader.pos, *layout, as_tuple=as_tuple)

    decode = _row_decoder(decoded, server_tz, as_tuple=as_tuple)
    if decode is not None:
        with _utf8_errors(names, types):
            rows, pos = decode(data, reader.pos, len(data))
        # The decoder stops on a row boundary, so anything left over is half a row.
        if pos != len(data):
            raise ValueError("Unexpected end of data")
        return names, types, rows

    return names, types, _reader_rows(reader, names, types, decoded, server_tz, as_tuple)


def _reader_rows(
    reader: _BinaryReader,
    names: list[str],
    types: list[str],
    decoded: list[str],
    server_tz: str | None,
    as_tuple: bool,
) -> Iterable[Any]:
    """Lazy rows for a payload whose every column the generator declined."""
    readers = [_reader_for_type(tp, server_tz) for tp in decoded]

    # Spelled out per path instead of sharing one generator: in this loop an extra call per row
    # costs more than the duplication saves.
    def _rows() -> Iterable[list[Any]]:
        with _utf8_errors(names, types):
            while not reader.eof:
                yield [read(reader) for read in readers]

    def _tuple_rows() -> Iterable[tuple[Any, ...]]:
        with _utf8_errors(names, types):
            while not reader.eof:
                yield tuple([read(reader) for read in readers])

    return _tuple_rows() if as_tuple else _rows()


_FIXED_SIZES: dict[str, int] = {
    "Bool": 1,
    "UInt8": 1,
    "Int8": 1,
    "UInt16": 2,
    "Int16": 2,
    "UInt32": 4,
    "Int32": 4,
    "UInt64": 8,
    **dict.fromkeys(("Int64", *_INTERVAL_TYPES), 8),
    "UInt128": 16,
    "Int128": 16,
    "UInt256": 32,
    "UInt512": 64,
    "Int256": 32,
    "Int512": 64,
    "BFloat16": 2,
    "Float32": 4,
    "Float64": 8,
    "Date": 2,
    "Date32": 4,
    "DateTime": 4,
    "Time": 4,
    "Enum8": 1,
    "Enum16": 2,
    "IPv4": 4,
    "IPv6": 16,
    "Nothing": 0,
}


def _array_skipper(inner_type: str) -> Callable[[_Reader], None]:
    # `_fixed_width` is None for a Nullable element and for any wrapper hiding one, whose null
    # flag one multiply would skip straight past.
    element_size = _fixed_width(inner_type)
    if element_size is not None:
        return lambda reader: reader.skip(reader.read_varuint() * element_size)

    inner_skip = _skipper_for_type(inner_type)

    def _skip_array(reader: _Reader):
        count = reader.read_varuint()
        for _ in range(count):
            inner_skip(reader)

    return _skip_array


def _map_skipper(ch_type: str) -> Callable[[_Reader], None]:
    inner = ch_type[ch_type.index("(") + 1 : ch_type.rindex(")")]
    key_type, value_type = split_type_arguments(inner)

    # Two fixed halves make every pair one width; same Nullable guard as the array above.
    key_size = _fixed_width(key_type)
    value_size = _fixed_width(value_type)
    if key_size is not None and value_size is not None:
        pair_size = key_size + value_size
        return lambda reader: reader.skip(reader.read_varuint() * pair_size)

    key_skip = _skipper_for_type(key_type)
    value_skip = _skipper_for_type(value_type)

    def _skip_map(reader: _Reader):
        count = reader.read_varuint()
        for _ in range(count):
            key_skip(reader)
            value_skip(reader)

    return _skip_map


def _tuple_skipper(ch_type: str) -> Callable[[_Reader], None]:
    inner = ch_type[6:-1]
    element_types = split_tuple_elements(inner)
    skippers = tuple(_skipper_for_type(t) for t in element_types)

    def _skip_tuple(reader: _Reader):
        for skip in skippers:
            skip(reader)

    return _skip_tuple


def _variant_skipper(ch_type: str) -> Callable[[_Reader], None]:
    return _variant_handler(ch_type, _skipper_for_type)


def _dynamic_skipper(_: str) -> Callable[[_Reader], None]:
    # Neither client option changes the wire layout.
    return _dynamic_handler("Dynamic", _skipper_for_type)


_COMPLEX_SKIPPERS: dict[str, Callable[[str], Callable[[_Reader], None]]] = {
    "Array": lambda ch_type: _array_skipper(ch_type[6:-1]),
    "Binary": lambda _: lambda reader: reader.skip(reader.read_varuint()),
    "DateTime64": lambda _: lambda reader: reader.skip(8),
    "Time64": lambda _: lambda reader: reader.skip(8),
    "JSON": lambda _: lambda reader: reader.skip(reader.read_varuint()),
    "Map": _map_skipper,
    "String": lambda _: lambda reader: reader.skip(reader.read_varuint()),
    "Tuple": _tuple_skipper,
    "Variant": _variant_skipper,
    **dict.fromkeys(DYNAMIC_OPTIONS, _dynamic_skipper),
    "UUID": lambda _: lambda reader: reader.skip(16),
}


@lru_cache(maxsize=256)
def _skipper_for_type(ch_type: str) -> Callable[[_Reader], None]:
    transparent = _strip_transparent_once(ch_type)
    if transparent is not None:
        return _skipper_for_type(transparent)

    if ch_type.startswith("Nullable("):
        inner = _skipper_for_type(ch_type[9:-1])

        def _skip_nullable(reader: _Reader):
            if reader.read_uint8():
                return
            inner(reader)

        return _skip_nullable

    ch_type = unwrap_wrappers(ch_type)
    ch_type = GEO_TYPES.get(ch_type, ch_type)
    if ch_type.startswith("Nested("):
        ch_type = nested_as_tuples(ch_type)
    base = extract_base_type(ch_type)

    size = _FIXED_SIZES.get(base)
    if size is not None:
        return lambda reader: reader.skip(size)

    if base in {"FixedString", FIXED_BINARY_TYPE}:
        fixed_size = _fixedstring_size(ch_type)
        return lambda reader: reader.skip(fixed_size)

    if base.startswith("Decimal"):
        precision, _scale = _decimal_meta(ch_type)
        width = decimal_size(precision)
        return lambda reader: reader.skip(width)

    handler = _COMPLEX_SKIPPERS.get(base)
    if handler is not None:
        return handler(ch_type)

    raise ValueError(f"Unsupported RowBinary type: {ch_type}")


# Fixed-width types missing from _FIXED_SIZES because the skippers special-case them.
_WIDE_FIXED_SIZES: dict[str, int] = {"DateTime64": 8, "Time64": 8, "UUID": 16, "Point": 16}


def _fixed_width(ch_type: str) -> int | None:
    """Byte width of a column that RowBinary always stores at the same size, else None."""
    if "Nullable(" in ch_type:
        return None

    unwrapped = unwrap_wrappers(ch_type)
    base = extract_base_type(unwrapped)

    # Checked separately rather than with `or`: Nothing is a real width of zero.
    size = _FIXED_SIZES.get(base)
    if size is None:
        size = _WIDE_FIXED_SIZES.get(base)
    if size is not None:
        return size

    if base in {"FixedString", FIXED_BINARY_TYPE}:
        return _fixedstring_size(unwrapped)
    if base.startswith("Decimal"):
        precision, _ = _decimal_meta(unwrapped)
        return decimal_size(precision)

    return None


def _lazy_row_template(types: list[str]) -> tuple[list[int], int] | None:
    """Cell offsets and row width shared by every row, or None if some column varies in size."""
    offsets: list[int] = []
    width = 0
    for ch_type in types:
        size = _fixed_width(ch_type)
        if size is None:
            return None
        offsets.append(width)
        width += size

    # A zero-width row would never advance the reader, so fall back to the skipper path.
    return (offsets, width) if width else None


class RowBinaryLazyValues(Sequence[Any]):
    """Row decoding each cell on first access. Offsets are relative to ``base``, so rows of
    constant width can share one offset list."""

    __slots__ = ("_base", "_cache", "_offsets", "_reader", "_readers")
    _MISSING = object()

    def __init__(
        self,
        reader: _BinaryReader,
        offsets: list[int],
        readers: list[Callable[[_Reader], Any]],
        base: int = 0,
    ):
        self._reader = reader
        self._offsets = offsets
        self._readers = readers
        self._base = base
        self._cache: list[Any] = [self._MISSING] * len(offsets)

    def __len__(self) -> int:
        return len(self._offsets)

    def __getitem__(self, idx: int) -> Any:  # type: ignore[override]
        if idx < 0:
            idx += len(self._offsets)
        value = self._cache[idx]
        if value is not self._MISSING:
            return value

        reader = self._reader
        reader.pos = self._base + self._offsets[idx]
        # Decoding happens here rather than in the query call, so the boundary has to be here too.
        try:
            value = self._readers[idx](reader)
        except UnicodeDecodeError as error:
            # A lazy row carries no names, so the index is all this path can give.
            raise ChProtocolError(
                f"Column {idx} holds bytes that are not UTF-8: {error}."
                " Pass binary_columns={'<column>'} to read it as bytes."
            ) from error
        except ValueError as error:
            raise ChProtocolError(str(error)) from error

        self._cache[idx] = value
        return value


def parse_rowbinary_with_names_and_types_lazy(
    data: bytes,
    server_tz: str | None = None,
    *,
    binary_columns: Collection[str] | str | None = None,
    nested_as_dict: bool = False,
) -> tuple[list[str], list[str], Iterable[RowBinaryLazyValues]]:
    """
    Parse RowBinaryWithNamesAndTypes payload and return rows with lazy per-cell decoding.

    Args:
        data (bytes): RowBinaryWithNamesAndTypes payload.
        server_tz (str | None): Fallback timezone name for ``DateTime``/``DateTime64`` columns
            that carry no explicit timezone (the ClickHouse server timezone).
        nested_as_dict (bool): Keep field names in Nested elements as dictionary keys.
        binary_columns (Collection[str] | str | None): Columns whose ``String``/``FixedString``
            parts are decoded as ``bytes`` rather than ``str``, or one column name.
    """
    reader = _BinaryReader(data)
    column_count = reader.read_varuint()
    names = [reader.read_string() for _ in range(column_count)]
    types = [reader.read_string() for _ in range(column_count)]
    decoded = decode_types(names, types, binary_columns, nested_as_dict=nested_as_dict)
    readers = [_reader_for_type(tp, server_tz) for tp in decoded]
    # Kept independent of the reader walking the rows: a cell may be read mid-iteration.
    value_reader = _BinaryReader(data)
    template = _lazy_row_template(decoded)

    if template is not None:
        row_offsets, row_width = template

        def _rows() -> Iterable[RowBinaryLazyValues]:
            while not reader.eof:
                base = reader.pos
                reader.skip(row_width)
                yield RowBinaryLazyValues(value_reader, row_offsets, readers, base)
    else:
        skippers = [_skipper_for_type(tp) for tp in decoded]

        def _rows() -> Iterable[RowBinaryLazyValues]:
            while not reader.eof:
                offsets: list[int] = []
                for skip in skippers:
                    offsets.append(reader.pos)
                    skip(reader)
                yield RowBinaryLazyValues(value_reader, offsets, readers)

    return names, types, _rows()


class _NeedMoreData(Exception):
    pass


class _StreamingReader:
    __slots__ = ("_buf", "_pos")

    def __init__(self):
        self._buf = bytearray()
        self._pos = 0

    def feed(self, data: bytes):
        if data:
            self._buf += data

    @property
    def pos(self) -> int:
        return self._pos

    @pos.setter
    def pos(self, value: int):
        self._pos = value

    @property
    def buffer(self) -> bytearray:
        return self._buf

    @property
    def remaining(self) -> int:
        return len(self._buf) - self._pos

    @property
    def eof(self) -> bool:
        return self._pos >= len(self._buf)

    def compact(self):
        if self._pos and self._pos > 1_048_576:
            del self._buf[: self._pos]
            self._pos = 0

    def copy_slice(self, start: int, end: int) -> bytes:
        if end > len(self._buf):
            raise _NeedMoreData
        return bytes(self._buf[start:end])

    def _read(self, size: int) -> memoryview:
        end = self._pos + size
        if end > len(self._buf):
            raise _NeedMoreData
        mv = memoryview(self._buf)[self._pos : end]
        self._pos = end
        return mv

    def read_bytes(self, size: int) -> bytes:
        return self._read(size).tobytes()

    def skip(self, size: int):
        end = self._pos + size
        if end > len(self._buf):
            raise _NeedMoreData
        self._pos = end

    def read_uint8(self) -> int:
        if self._pos >= len(self._buf):
            raise _NeedMoreData
        b = self._buf[self._pos]
        self._pos += 1
        return b

    def read_int8(self) -> int:
        if self._pos + 1 > len(self._buf):
            raise _NeedMoreData
        value = struct.unpack_from("<b", self._buf, self._pos)[0]
        self._pos += 1
        return value

    def read_uint16(self) -> int:
        if self._pos + 2 > len(self._buf):
            raise _NeedMoreData
        value = struct.unpack_from("<H", self._buf, self._pos)[0]
        self._pos += 2
        return value

    def read_int16(self) -> int:
        if self._pos + 2 > len(self._buf):
            raise _NeedMoreData
        value = struct.unpack_from("<h", self._buf, self._pos)[0]
        self._pos += 2
        return value

    def read_uint32(self) -> int:
        if self._pos + 4 > len(self._buf):
            raise _NeedMoreData
        value = struct.unpack_from("<I", self._buf, self._pos)[0]
        self._pos += 4
        return value

    def read_int32(self) -> int:
        if self._pos + 4 > len(self._buf):
            raise _NeedMoreData
        value = struct.unpack_from("<i", self._buf, self._pos)[0]
        self._pos += 4
        return value

    def read_uint64(self) -> int:
        if self._pos + 8 > len(self._buf):
            raise _NeedMoreData
        value = struct.unpack_from("<Q", self._buf, self._pos)[0]
        self._pos += 8
        return value

    def read_int64(self) -> int:
        if self._pos + 8 > len(self._buf):
            raise _NeedMoreData
        value = struct.unpack_from("<q", self._buf, self._pos)[0]
        self._pos += 8
        return value

    def read_float32(self) -> float:
        if self._pos + 4 > len(self._buf):
            raise _NeedMoreData
        value = struct.unpack_from("<f", self._buf, self._pos)[0]
        self._pos += 4
        return value

    def read_float64(self) -> float:
        if self._pos + 8 > len(self._buf):
            raise _NeedMoreData
        value = struct.unpack_from("<d", self._buf, self._pos)[0]
        self._pos += 8
        return value

    def read_varuint(self) -> int:
        p = self._pos
        shift = 0
        result = 0
        while True:
            if p >= len(self._buf):
                raise _NeedMoreData
            byte = self._buf[p]
            p += 1
            result |= (byte & 0x7F) << shift
            if byte < 0x80:
                break
            shift += 7
        self._pos = p
        return result

    def read_string(self) -> str:
        p = self._pos
        length = self.read_varuint()
        if self._pos + length > len(self._buf):
            self._pos = p
            raise _NeedMoreData
        s = self._buf[self._pos : self._pos + length].decode("utf-8")
        self._pos += length
        return s


class RowBinaryWithNamesAndTypesStreamParser:
    def __init__(
        self,
        chunks: AsyncIterator[bytes],
        *,
        lazy: bool = False,
        server_tz: str | None = None,
        binary_columns: Collection[str] | str | None = None,
        nested_as_dict: bool = False,
    ):
        self._chunks = chunks.__aiter__()
        self._reader = _StreamingReader()
        self._names: list[str] | None = None
        self._types: list[str] | None = None
        self._readers: list[Callable[[_Reader], Any]] | None = None
        self._skippers: list[Callable[[_Reader], None]] | None = None
        self._row_template: tuple[list[int], int] | None = None
        self._batch: _BatchDecoder | None = None
        self._lazy = lazy
        self._server_tz = server_tz
        self._binary_columns = binary_columns
        self._nested_as_dict = nested_as_dict

    async def _fill(self) -> bool:
        """Read more bytes after a partial header or row. Only a clean boundary allows EOF."""
        async for chunk in self._chunks:
            if chunk:
                self._reader.feed(chunk)
                return True
        if self._reader.remaining:
            raise ValueError("Unexpected end of data")
        return False

    async def read_header(self) -> tuple[list[str], list[str]]:
        if self._names is not None and self._types is not None:
            return self._names, self._types

        while True:
            checkpoint = self._reader.pos
            try:
                column_count = self._reader.read_varuint()
                names = [self._reader.read_string() for _ in range(column_count)]
                types = [self._reader.read_string() for _ in range(column_count)]
                self._names = names
                self._types = types
                decoded = decode_types(names, types, self._binary_columns, nested_as_dict=self._nested_as_dict)
                self._readers = [_reader_for_type(tp, self._server_tz) for tp in decoded]
                if self._lazy:
                    self._row_template = _lazy_row_template(decoded)
                    self._skippers = None if self._row_template else [_skipper_for_type(tp) for tp in decoded]
                else:
                    self._skippers = None
                    self._batch = _batch_decoder(decoded, self._server_tz)
            except _NeedMoreData:
                self._reader.pos = checkpoint
                if not await self._fill():
                    raise ValueError("Unexpected end of data") from None
            else:
                return names, types

    def _lazy_row(self) -> RowBinaryLazyValues:
        """One row skipped rather than decoded, leaving the reader just past it."""
        assert self._readers is not None
        reader = self._reader
        row_start = reader.pos

        if self._row_template is not None:
            offsets, row_width = self._row_template
            reader.skip(row_width)
        else:
            assert self._skippers is not None
            offsets = []
            for skip in self._skippers:
                offsets.append(reader.pos - row_start)
                skip(reader)

        # The streaming buffer keeps moving, so each row needs its own copy.
        row_bytes = reader.copy_slice(row_start, reader.pos)
        return RowBinaryLazyValues(_BinaryReader(row_bytes), offsets, self._readers)

    async def _decoded_batches(
        self, names: list[str], types: list[str], size: int | None = None
    ) -> AsyncIterator[list[Any]]:
        """Stop at a row limit, or deliver all available whole rows for ordinary streams."""
        assert self._batch is not None
        reader = self._reader
        pending: list[Any] = []
        while True:
            limit = None if size is None else size - len(pending)
            with _utf8_errors(names, types):
                rows, reader.pos = self._batch(reader.buffer, reader.pos, len(reader.buffer), limit)
            reader.compact()
            if pending:
                pending.extend(rows)
            else:
                pending = rows
            del rows
            if pending and (size is None or len(pending) == size):
                yield pending
                pending = []
                if size is not None and reader.remaining:
                    # A row limit can leave complete rows in this chunk.
                    continue
            if not await self._fill():
                if pending:
                    yield pending
                return

    async def batches(self, size: int) -> AsyncIterator[list[list[Any] | RowBinaryLazyValues]]:
        """Emit full lists across chunk boundaries, flushing a short list only at clean EOF."""
        if size < 1:
            raise ValueError("Batch size must be positive")
        names, types = await self.read_header()
        if self._batch is not None:
            async for batch in self._decoded_batches(names, types, size):
                yield batch
                del batch
            return

        pending: list[list[Any] | RowBinaryLazyValues] = []
        async for row in self.rows():
            pending.append(row)
            del row
            if len(pending) == size:
                yield pending
                pending = []
        if pending:
            yield pending

    async def rows(self) -> AsyncIterator[list[Any] | RowBinaryLazyValues]:
        names, types = await self.read_header()
        if self._batch is not None:
            async for batch in self._decoded_batches(names, types):
                for values in batch:
                    yield values
            return

        assert self._readers is not None
        reader = self._reader
        # Tuple() and Nothing can decode without reading any bytes. Check EOF
        # before trying a row, and never yield a row that made no progress.
        while reader.remaining or await self._fill():
            checkpoint = reader.pos
            try:
                row = self._lazy_row() if self._lazy else [read(reader) for read in self._readers]
            except UnicodeDecodeError as error:
                raise _utf8_error(names, types, error) from error
            except _NeedMoreData:
                reader.pos = checkpoint
                await self._fill()
            else:
                if reader.pos == checkpoint:
                    raise ValueError("RowBinary row consumed no bytes")
                reader.compact()
                yield row
                del row
