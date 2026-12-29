"""Read the BinaryTypeIndex descriptors preceding Dynamic values.

https://clickhouse.com/docs/reference/data-types/data-types-binary-encoding
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ._type_parsing import GEO_TYPES, decimal_size

if TYPE_CHECKING:
    from .rowbinary import _Reader

_SCALARS = {
    0x00: "Nothing",
    0x01: "UInt8",
    0x02: "UInt16",
    0x03: "UInt32",
    0x04: "UInt64",
    0x05: "UInt128",
    0x06: "UInt256",
    0x07: "Int8",
    0x08: "Int16",
    0x09: "Int32",
    0x0A: "Int64",
    0x0B: "Int128",
    0x0C: "Int256",
    0x0D: "Float32",
    0x0E: "Float64",
    0x0F: "Date",
    0x10: "Date32",
    0x11: "DateTime",
    0x15: "String",
    0x1D: "UUID",
    0x28: "IPv4",
    0x29: "IPv6",
    0x2D: "Bool",
    0x31: "BFloat16",
    0x32: "Time",
    0x38: "UInt512",
    0x39: "Int512",
}
_DECIMAL_WIDTHS = {0x19: 4, 0x1A: 8, 0x1B: 16, 0x1C: 32, 0x3A: 64}
_MAX_DEPTH = 64
_WRAPPERS = {0x1E: "Array", 0x23: "Nullable", 0x26: "LowCardinality"}
_CONTAINERS = {0x1F: "Tuple", 0x20: "Tuple", 0x2A: "Variant", 0x2F: "Nested"}


def _quote(name: str, delimiter: str) -> str:
    escaped = name.replace("\\", "\\\\").replace(delimiter, "\\" + delimiter)
    return delimiter + escaped + delimiter


def _descriptor_string(reader: _Reader, *, metadata_only: bool) -> str:
    # Typed JSON paths have no separate binary value. Unused labels can be arbitrary bytes.
    if metadata_only:
        reader.skip(reader.read_varuint())
        return ""
    return reader.read_string()


def _enum(reader: _Reader, index: int, *, metadata_only: bool) -> str:
    count = reader.read_varuint()
    if metadata_only:
        width = 1 if index == 0x17 else 2
        for _ in range(count):
            reader.skip(reader.read_varuint() + width)
        return ""
    read_number = reader.read_int8 if index == 0x17 else reader.read_int16
    items: list[str] = []
    for _ in range(count):
        name = _quote(reader.read_string(), "'")
        items.append(f"{name} = {read_number()}")
    return f"Enum{8 if index == 0x17 else 16}({', '.join(items)})"


# Aggregate parameters have a separate set of tags from BinaryTypeIndex.
_PARAMETER_WIDTHS = {
    0x00: 0,
    0x03: 16,
    0x04: 16,
    0x05: 32,
    0x06: 32,
    0x07: 8,
    0x10: 4,
    0x11: 16,
    0x12: 16,
    0x13: 1,
    0x17: 64,
    0x18: 64,
    0xFE: 0,
    0xFF: 0,
}
_PARAMETER_DECIMALS = {0x08: 4, 0x09: 8, 0x0A: 16, 0x0B: 32, 0x16: 64}


def _check_depth(depth: int) -> None:
    if depth >= _MAX_DEPTH:
        raise ValueError("Dynamic type nesting too deep")


def _skip_parameter(reader: _Reader, depth: int) -> None:
    _check_depth(depth)
    tag = reader.read_uint8()
    if tag in _PARAMETER_WIDTHS:
        reader.skip(_PARAMETER_WIDTHS[tag])
    elif tag in (0x01, 0x02):
        reader.read_varuint()
    elif tag in _PARAMETER_DECIMALS:
        reader.read_varuint()  # scale
        reader.skip(_PARAMETER_DECIMALS[tag])
    elif tag in (0x0C, 0x15):  # string or aggregate state (name, data)
        for _ in range(2 if tag == 0x15 else 1):
            reader.skip(reader.read_varuint())
    elif tag in (0x0D, 0x0E, 0x0F, 0x14):  # array, tuple, map, object
        for _ in range(reader.read_varuint()):
            if tag == 0x0F:
                _skip_parameter(reader, depth + 1)
            elif tag == 0x14:
                reader.skip(reader.read_varuint())
            _skip_parameter(reader, depth + 1)
    else:
        raise ValueError(f"Unsupported Dynamic aggregate parameter 0x{tag:02x}")


def _time_scale(reader: _Reader) -> int:
    scale = reader.read_uint8()
    if scale > 9:
        raise ValueError(f"Invalid Dynamic time scale {scale}")
    return scale


def _json_type(reader: _Reader, depth: int) -> str:
    version = reader.read_uint8()
    if version > 1:
        raise ValueError(f"Unsupported Dynamic JSON version {version}")
    reader.read_varuint()  # max_dynamic_paths
    reader.read_uint8()  # max_dynamic_types
    for _ in range(reader.read_varuint()):
        reader.skip(reader.read_varuint())
        if version:
            reader.read_uint8()  # shared storage flag
        read_binary_type(reader, depth + 1, metadata_only=True)
    for _ in range(2):  # SKIP paths and SKIP REGEXP patterns
        for _ in range(reader.read_varuint()):
            reader.skip(reader.read_varuint())
    # output_format_binary_write_json_as_string also applies inside Dynamic.
    return "JSON"


def read_binary_type(  # noqa: C901, PLR0911, PLR0912
    reader: _Reader, depth: int = 0, *, metadata_only: bool = False
) -> str:
    """Build the same cache key as a column header, consuming only the descriptor."""
    _check_depth(depth)
    index = reader.read_uint8()
    if index in _SCALARS:
        return _SCALARS[index]
    if index == 0x12:
        return f"DateTime('{reader.read_string()}')"
    if index == 0x13:
        return f"DateTime64({_time_scale(reader)})"
    if index == 0x14:
        return f"DateTime64({_time_scale(reader)}, '{reader.read_string()}')"
    if index == 0x16:
        return f"FixedString({reader.read_varuint()})"
    if index in (0x17, 0x18):
        return _enum(reader, index, metadata_only=metadata_only)
    if index in _DECIMAL_WIDTHS:
        precision, scale = reader.read_uint8(), reader.read_uint8()
        if decimal_size(precision) != _DECIMAL_WIDTHS[index] or scale > precision:
            raise ValueError("Invalid Dynamic decimal precision or scale")
        return f"Decimal({precision}, {scale})"
    if index in _WRAPPERS:
        return f"{_WRAPPERS[index]}({read_binary_type(reader, depth + 1, metadata_only=metadata_only)})"
    if index in _CONTAINERS:
        fields: list[str] = []
        for _ in range(reader.read_varuint()):
            name = ""
            if index in (0x20, 0x2F):
                name = _quote(_descriptor_string(reader, metadata_only=metadata_only), "`") + " "
            fields.append(name + read_binary_type(reader, depth + 1, metadata_only=metadata_only))
        return f"{_CONTAINERS[index]}({', '.join(fields)})"
    if index == 0x22:
        if reader.read_uint8() > 10:
            raise ValueError("Invalid Dynamic interval kind")
        return "Int64"  # All interval units carry a signed count.
    if index == 0x27:
        key = read_binary_type(reader, depth + 1, metadata_only=metadata_only)
        value = read_binary_type(reader, depth + 1, metadata_only=metadata_only)
        return f"Map({key}, {value})"
    if index == 0x2B:
        reader.read_uint8()  # max_types
        return "Dynamic"
    if index == 0x2C:
        name = _descriptor_string(reader, metadata_only=metadata_only)
        if not metadata_only and name not in GEO_TYPES:
            raise ValueError("Invalid Dynamic custom type name")
        return name
    if index == 0x2E:
        reader.skip(reader.read_varuint())  # function name
        for _ in range(reader.read_varuint()):
            _skip_parameter(reader, depth + 1)
        if reader.read_varuint() != 1:
            raise ValueError("Invalid Dynamic SimpleAggregateFunction argument count")
        return read_binary_type(reader, depth + 1, metadata_only=metadata_only)
    if index == 0x30:
        return _json_type(reader, depth)
    if index == 0x34:
        return f"Time64({_time_scale(reader)})"
    raise ValueError(f"Unsupported Dynamic type index 0x{index:02x}")
