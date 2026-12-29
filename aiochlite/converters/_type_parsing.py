import re
from collections.abc import Callable
from functools import lru_cache
from typing import Final
from zoneinfo import ZoneInfo

from aiochlite.exceptions import ChProtocolError

_DATETIME_TZ_RE: Final[re.Pattern[str]] = re.compile(
    r"DateTime(?:64)?\(\s*(?:\d+\s*,\s*)?'([^']+)'\s*\)",
    re.IGNORECASE,
)


SIMPLE_AGGREGATE_PREFIX: Final[str] = "SimpleAggregateFunction("


# Geo names appear in the header, but their values use the ordinary tuple and array encodings.
GEO_TYPES: Final = {
    "Point": "Tuple(Float64, Float64)",
    "Ring": "Array(Point)",
    "LineString": "Array(Point)",
    "Polygon": "Array(Ring)",
    "MultiLineString": "Array(LineString)",
    "MultiPolygon": "Array(Polygon)",
}


# Storage width in bytes and the largest precision that fits in that width.
DECIMAL_PRECISIONS: Final = {4: 9, 8: 18, 16: 38, 32: 76, 64: 153}


def decimal_size(precision: int) -> int:
    for size, limit in DECIMAL_PRECISIONS.items():
        if 0 < precision <= limit:
            return size
    raise ValueError(f"Unsupported Decimal precision: {precision}")


def simple_aggregate_element(ch_type: str) -> str:
    """The `T` of `SimpleAggregateFunction(func, T)`: what the wire carries."""
    arguments = split_type_arguments(ch_type[len(SIMPLE_AGGREGATE_PREFIX) : -1])
    if len(arguments) != 2:
        raise ValueError(f"Invalid SimpleAggregateFunction definition: {ch_type}")

    return arguments[1]


@lru_cache(maxsize=256)
def extract_base_type(ch_type: str) -> str:
    if ch_type.startswith("Nullable("):
        return extract_base_type(ch_type[9:-1])

    if ch_type.startswith("LowCardinality("):
        return extract_base_type(ch_type[15:-1])

    if ch_type.startswith(SIMPLE_AGGREGATE_PREFIX):
        return extract_base_type(simple_aggregate_element(ch_type))

    if "(" in ch_type:
        return ch_type[: ch_type.index("(")]

    return ch_type


@lru_cache(maxsize=256)
def unwrap_wrappers(ch_type: str) -> str:
    unwrapped = ch_type.strip()
    while True:
        if unwrapped.startswith("Nullable(") and unwrapped.endswith(")"):
            unwrapped = unwrapped[9:-1].strip()
            continue
        if unwrapped.startswith("LowCardinality(") and unwrapped.endswith(")"):
            unwrapped = unwrapped[15:-1].strip()
            continue
        if unwrapped.startswith(SIMPLE_AGGREGATE_PREFIX) and unwrapped.endswith(")"):
            unwrapped = simple_aggregate_element(unwrapped).strip()
            continue
        return unwrapped


def _quoted_run_end(text: str, start: int) -> int:
    """Index just past the quoted run opening at `start`, or the end if it never closes."""
    quote = text[start]
    index = start + 1
    while index < len(text):
        char = text[index]
        if char == "\\":  # `b\`q` closes at the second backquote, not the first
            index += 2
            continue
        if char == quote:
            return index + 1

        index += 1

    return len(text)


@lru_cache(maxsize=256)
def split_type_arguments(type_list: str) -> list[str]:
    parts: list[str] = []
    depth = 0
    start = 0
    index = 0

    while index < len(type_list):
        char = type_list[index]
        # Enum labels are single-quoted, field names backquoted, and both may hold a comma.
        if char in "'`":
            index = _quoted_run_end(type_list, index)
            continue

        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        elif char == "," and depth == 0:
            part = type_list[start:index].strip()
            if part:
                parts.append(part)
            start = index + 1

        index += 1

    last = type_list[start:].strip()
    if last:
        parts.append(last)

    return parts


_FIELD_NAME_RE: Final[re.Pattern[str]] = re.compile(r"[A-Za-z_][0-9A-Za-z_]*\s")


def split_field_name(element: str) -> tuple[str | None, str]:
    """A `Tuple` element split into its field name, verbatim, and its type.

    Only a field name puts whitespace at this level: a parameterized type keeps its arguments
    inside parentheses.
    """
    element = element.strip()
    if element.startswith("`"):
        end = _quoted_run_end(element, 0)
        name, rest = element[:end], element[end:].strip()
        return (name, rest) if rest else (None, element)  # unterminated: no type behind it

    match = _FIELD_NAME_RE.match(element)
    return (match.group().strip(), element[match.end() :].strip()) if match else (None, element)


_NAME_ESCAPES = {"0": "\0", "a": "\a", "b": "\b", "f": "\f", "n": "\n", "r": "\r", "t": "\t", "v": "\v"}


def split_nested_field(element: str) -> tuple[str, str]:
    """Return the actual field name for a Nested dictionary key, without SQL quoting."""
    name, field_type = split_field_name(element)
    if name is None:
        raise ValueError(f"Missing Nested field name: {element}")

    if name.startswith("`"):
        name = re.sub(r"\\(.)", lambda m: _NAME_ESCAPES.get(m[1], m[1]), name[1:-1])

    return name, field_type


@lru_cache(maxsize=256)
def split_tuple_elements(type_list: str) -> list[str]:
    """The element types of a `Tuple` argument list, with any field names dropped."""
    return [split_field_name(element)[1] for element in split_type_arguments(type_list)]


# Types no server ever names: they mark a String/FixedString to decode as bytes.
BINARY_TYPE: Final[str] = "Binary"
FIXED_BINARY_TYPE: Final[str] = "FixedBinary"


# The schema cache key must carry both options until each Dynamic value reveals its type.
def _dynamic_name(*, binary: bool, tuples: bool) -> str:
    return ("Binary" if binary else "") + ("Tuple" if tuples else "") + "Dynamic"


DYNAMIC_OPTIONS: Final = {
    _dynamic_name(binary=binary, tuples=tuples): (binary, tuples)
    for binary in (False, True)
    for tuples in (False, True)
}


_TYPE_WRAPPERS: Final[tuple[str, ...]] = ("Nullable(", "LowCardinality(", "Array(")
# `SimpleAggregateFunction` belongs here: its aggregate name matches no rule below, so rewriting
# the argument list leaves the name alone.
_TYPE_CONTAINERS: Final[tuple[str, ...]] = ("Map(", "Tuple(", "Nested(", "Variant(", SIMPLE_AGGREGATE_PREFIX)


def _rewrite_element(element: str, rewrite: Callable[[str], str]) -> str:
    """Preserve field names when rewriting the types inside Tuple and Nested."""
    name, element_type = split_field_name(element)
    rewritten = rewrite(element_type)
    return rewritten if name is None else f"{name} {rewritten}"


def _rewrite_container(unwrapped: str, rewrite: Callable[[str], str]) -> str:
    for prefix in _TYPE_WRAPPERS:
        if unwrapped.startswith(prefix) and unwrapped.endswith(")"):
            return f"{prefix}{rewrite(unwrapped[len(prefix) : -1])})"

    # Split rather than scanned: an enum label can quote anything, type names included.
    for prefix in _TYPE_CONTAINERS:
        if unwrapped.startswith(prefix) and unwrapped.endswith(")"):
            arguments = split_type_arguments(unwrapped[len(prefix) : -1])
            return f"{prefix}{', '.join(_rewrite_element(argument, rewrite) for argument in arguments)})"

    return unwrapped


@lru_cache(maxsize=256)
def to_binary_type(ch_type: str) -> str:
    """Rewrite every nested ``String``/``FixedString`` to its binary pseudo-type."""
    unwrapped = ch_type.strip()
    options = DYNAMIC_OPTIONS.get(unwrapped.partition("(")[0])
    if options:
        return _dynamic_name(binary=True, tuples=options[1])
    if unwrapped == "String":
        return BINARY_TYPE

    if unwrapped.startswith("FixedString(") and unwrapped.endswith(")"):
        return f"{FIXED_BINARY_TYPE}({unwrapped[12:-1].strip()})"

    return _rewrite_container(unwrapped, to_binary_type)


def may_hold_nested(ch_type: str) -> bool:
    return "Nested(" in ch_type or "Dynamic" in ch_type


@lru_cache(maxsize=256)
def nested_as_tuples(ch_type: str) -> str:
    """Use the Array(Tuple(...)) decoder for Nested, including inside other containers."""
    if not may_hold_nested(ch_type):
        return ch_type
    options = DYNAMIC_OPTIONS.get(ch_type.partition("(")[0])
    if options:
        return _dynamic_name(binary=options[0], tuples=True)

    rewritten = _rewrite_container(ch_type, nested_as_tuples)
    if rewritten.startswith("Nested("):
        return f"Array(Tuple{rewritten[6:]})"

    return rewritten


def holds_dynamic(ch_type: str) -> bool:
    """Check map key types without treating field names or enum labels as types."""
    if "Dynamic" not in ch_type:
        return False
    if ch_type.partition("(")[0] in DYNAMIC_OPTIONS:
        return True
    if not ch_type.startswith(_TYPE_WRAPPERS + _TYPE_CONTAINERS):
        return False
    return any(holds_dynamic(tp) for tp in split_tuple_elements(ch_type[ch_type.index("(") + 1 : -1]))


def holds_text(ch_type: str) -> bool:
    """Whether the type has a ``String``/``FixedString`` anywhere in it."""
    return to_binary_type(ch_type) != ch_type.strip()


@lru_cache(maxsize=64)
def parse_timezone(name: str | None) -> ZoneInfo | None:
    if not name:
        return None

    try:
        return ZoneInfo(name)
    except Exception as error:
        # Falling back to None would decode DateTime in the local timezone and return it naive.
        raise ChProtocolError(f"Cannot load timezone {name!r}. Install `tzdata` if the system has none.") from error


@lru_cache(maxsize=256)
def extract_timezone(ch_type: str) -> ZoneInfo | None:
    match = _DATETIME_TZ_RE.search(unwrap_wrappers(ch_type))
    if not match:
        return None

    return parse_timezone(match.group(1))
