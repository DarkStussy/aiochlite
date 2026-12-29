from enum import Enum

import pytest

from aiochlite import AsyncChClient, ChArgumentError
from aiochlite.core import ChClientCore


async def test_lazy_decode_is_disabled_by_default():
    """Rows decode eagerly unless the caller opts in; flipping this changes when errors surface."""
    client = AsyncChClient()
    try:
        assert client._lazy_decode is False
    finally:
        await client.close()


async def test_a_misspelled_query_option_is_rejected():
    """`binary_columns` is filtered out of the options; the rest still have to be real."""
    client = AsyncChClient()
    try:
        with pytest.raises(TypeError, match="settngs"):
            await client.fetch("SELECT 1", settngs={"max_rows_to_read": 1})  # pyright: ignore[reportCallIssue]
    finally:
        await client.close()


def test_json_integers_are_not_quoted():
    """Servers before 25.8 quote 64-bit integers, which would decode a JSON number as a string."""
    assert ChClientCore().build_query_params()["output_format_json_quote_64bit_integers"] == 0


def test_settings_override_the_client_defaults():
    """The defaults the client sets for its own decoding are still the caller's to change."""
    params = ChClientCore().build_query_params(settings={"output_format_json_quote_64bit_integers": 1})

    assert params["output_format_json_quote_64bit_integers"] == 1


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
async def test_non_finite_float_names_the_query_parameter(value: float):
    client = AsyncChClient()
    try:
        with pytest.raises(ChArgumentError) as exc:
            await client.fetchval("SELECT {limit_value:Float64}", params={"limit_value": value})
    finally:
        await client.close()

    message = str(exc.value)
    assert "'limit_value'" in message
    assert str(value) in message
    assert "SQL" in message
    assert "insert()" in message


class CustomFloat(float):
    pass


class Limit(Enum):
    UNBOUNDED = CustomFloat("inf")


@pytest.mark.parametrize("value", [CustomFloat("nan"), CustomFloat("inf"), CustomFloat("-inf"), Limit.UNBOUNDED])
def test_non_finite_float_subclass_is_rejected_before_string_conversion(value: CustomFloat | Limit):
    with pytest.raises(ChArgumentError, match="limit_value"):
        ChClientCore().build_query_params(params={"limit_value": value})


def test_finite_float_subclass_keeps_its_parameter_format():
    assert ChClientCore().build_query_params(params={"v": CustomFloat(1.25)})["param_v"] == "1.25"


def test_non_finite_float_error_bypasses_custom_string_conversion():
    class UnprintableFloat(float):
        def __str__(self) -> str:
            raise RuntimeError("Unexpected string conversion")

    with pytest.raises(ChArgumentError, match=r"'limit_value'.*nan"):
        ChClientCore().build_query_params(params={"limit_value": UnprintableFloat("nan")})
