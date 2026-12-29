"""Read the BinaryTypeIndex descriptors preceding Dynamic values.

https://clickhouse.com/docs/reference/data-types/data-types-binary-encoding
"""

from __future__ import annotations

from typing import TYPE_CHECKING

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
}
_DECIMAL_PRECISIONS = ((1, 9), (10, 18), (19, 38), (39, 76))
_WRAPPERS = {0x1E: "Array", 0x23: "Nullable", 0x26: "LowCardinality"}
_CONTAINERS = {0x1F: "Tuple", 0x20: "Tuple", 0x2A: "Variant", 0x2F: "Nested"}


def _quote(name: str, delimiter: str) -> str:
    escaped = name.replace("\\", "\\\\").replace(delimiter, "\\" + delimiter)
    return delimiter + escaped + delimiter


def _enum(reader: _Reader, index: int) -> str:
    read_number = reader.read_int8 if index == 0x17 else reader.read_int16
    items: list[str] = []
    for _ in range(reader.read_varuint()):
        name = _quote(reader.read_string(), "'")
        items.append(f"{name} = {read_number()}")
    return f"Enum{8 if index == 0x17 else 16}({', '.join(items)})"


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
        read_binary_type(reader, depth + 1)
    for _ in range(2):  # SKIP paths and SKIP REGEXP patterns
        for _ in range(reader.read_varuint()):
            reader.skip(reader.read_varuint())
    # output_format_binary_write_json_as_string also applies inside Dynamic.
    return "JSON"


def read_binary_type(reader: _Reader, depth: int = 0) -> str:  # noqa: C901, PLR0911, PLR0912
    """Build the same cache key as a column header, consuming only the descriptor."""
    if depth >= 64:
        raise ValueError("Dynamic type nesting too deep")
    index = reader.read_uint8()
    if index in _SCALARS:
        return _SCALARS[index]
    if index == 0x12:
        return f"DateTime('{reader.read_string()}')"
    if index == 0x13:
        return f"DateTime64({reader.read_uint8()})"
    if index == 0x14:
        return f"DateTime64({reader.read_uint8()}, '{reader.read_string()}')"
    if index == 0x16:
        return f"FixedString({reader.read_varuint()})"
    if index in (0x17, 0x18):
        return _enum(reader, index)
    if 0x19 <= index <= 0x1C:
        precision, scale = reader.read_uint8(), reader.read_uint8()
        minimum, maximum = _DECIMAL_PRECISIONS[index - 0x19]
        if not minimum <= precision <= maximum or scale > precision:
            raise ValueError("Invalid Dynamic decimal precision or scale")
        return f"Decimal({precision}, {scale})"
    if index in _WRAPPERS:
        return f"{_WRAPPERS[index]}({read_binary_type(reader, depth + 1)})"
    if index in _CONTAINERS:
        fields: list[str] = []
        for _ in range(reader.read_varuint()):
            name = _quote(reader.read_string(), "`") + " " if index in (0x20, 0x2F) else ""
            fields.append(name + read_binary_type(reader, depth + 1))
        return f"{_CONTAINERS[index]}({', '.join(fields)})"
    if index == 0x22:
        if reader.read_uint8() > 10:
            raise ValueError("Invalid Dynamic interval kind")
        return "Int64"  # All interval units carry a signed count.
    if index == 0x27:
        return f"Map({read_binary_type(reader, depth + 1)}, {read_binary_type(reader, depth + 1)})"
    if index == 0x2B:
        reader.read_uint8()  # max_types
        return "Dynamic"
    if index == 0x2C:
        name = reader.read_string()
        if not name.isidentifier():
            raise ValueError("Invalid Dynamic custom type name")
        return name
    if index == 0x2E:
        reader.skip(reader.read_varuint())  # function name
        if reader.read_varuint() or reader.read_varuint() != 1:
            raise ValueError("Unsupported Dynamic SimpleAggregateFunction parameters")
        return read_binary_type(reader, depth + 1)
    if index == 0x30:
        return _json_type(reader, depth)
    if index == 0x34:
        return f"Time64({reader.read_uint8()})"
    raise ValueError(f"Unsupported Dynamic type index 0x{index:02x}")
