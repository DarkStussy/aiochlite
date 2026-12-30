"""Server-free checks for the benchmark and its experimental tuple decoder."""

import asyncio
from time import perf_counter

import pytest
from aiohttp import ClientSession

from aiochlite import AsyncChClient
from benchmarks import fairness

HEADER = b"\x01\x01s\x06String"
PAYLOAD = HEADER + b"\x03one\x03two\x05three"


async def test_partial_rows_between_windows(monkeypatch):
    monkeypatch.setattr(fairness, "WINDOW", 7)
    assert await fairness.cooperative(PAYLOAD, 0) == [("one",), ("two",), ("three",)]
    with pytest.raises(ValueError, match="Truncated row"):
        await fairness.cooperative(PAYLOAD[:-1], 0)


async def test_cancellation_between_windows(monkeypatch):
    monkeypatch.setattr(fairness, "WINDOW", 7)
    task = asyncio.create_task(fairness.cooperative(PAYLOAD, 0))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


@pytest.mark.parametrize("method", fairness.METHODS + fairness.BATCH_METHODS)
async def test_replay_measures_first_row_only_for_streams(method):
    async with ClientSession() as session:
        client = AsyncChClient(session=session)
        client._http_client = fairness.Replay(
            {
                f"SELECT s FORMAT {fairness.FORMAT}": PAYLOAD,
                f"{fairness.SMALL} FORMAT {fairness.FORMAT}": HEADER + b"\x01a",
            }
        )
        samples = fairness.Samples()
        request = fairness.aiochlite_request(client, method, 0.001)
        await fairness.measure(request, "SELECT s", 3, 2, samples)
        assert len(samples.full) == 1
        assert samples.small
        if method == "stream" or method in fairness.BATCH_METHODS:
            assert 0 <= samples.first[0] <= samples.full[0]
        else:
            assert not samples.first


async def test_probe_counts_overdue_final_tick(monkeypatch):
    monkeypatch.setattr(fairness, "PROBE_SECONDS", 0)

    async def immediate(query):
        return fairness.Result(1, perf_counter())

    samples = fairness.Samples()
    await fairness.measure(immediate, "query", 1, 1, samples)
    assert len(samples.lag) == 1
    assert not samples.small
    with pytest.RaisesGroup(pytest.RaisesExc(ValueError, match="Expected 2 large rows, got 1")):
        await fairness.measure(immediate, "query", 2, 1, samples)


def test_nearest_rank_percentiles():
    assert fairness.distribution([]) == ["", "", ""]
    assert fairness.distribution([i / 1000 for i in range(100, 0, -1)]) == [50, 95, 99]


@pytest.mark.parametrize(("size", "target", "lengths"), [(3, 8, [2, 1]), (1, 100, [1, 1, 1]), (3, 3, [1, 1, 1])])
async def test_byte_budget_counts_encoded_rows_and_never_splits_values(size, target, lengths):
    batches = [batch async for batch in fairness.byte_batches(PAYLOAD, size, target)]
    assert [len(batch) for batch in batches] == lengths
    assert [row.s for batch in batches for row in batch] == ["one", "two", "three"]


async def test_oversized_row_gets_its_own_list():
    body = HEADER + b"\x01a\x80\x28" + b"x" * 5120 + b"\x01b"
    batches = [[row.s for row in batch] async for batch in fairness.byte_batches(body, 1024, 4096)]
    assert batches == [["a"], ["x" * 5120], ["b"]]
    with pytest.raises(ValueError, match="Truncated"):
        await anext(fairness.byte_batches(HEADER + b"\x80\x28x", 1024, 4096))
