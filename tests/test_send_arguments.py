"""Arguments `send` must refuse before anything reaches proton, which would
otherwise drop them silently or fail with its own errors."""

import math
import uuid
from typing import Any

import pytest

from aioartemis import Client

NOT_STARTED = "async context manager"


async def send(**arguments: Any) -> None:
    # An unopened client: whatever gets past the checks fails on the missing engine.
    await Client(["amqp://a:5672"]).send("q", arguments.pop("body", "x"), **arguments)


# 0 and sub-millisecond ttls used to go out as "never expires"; nan slips past comparisons.
@pytest.mark.parametrize("ttl", [0, 0.0004, math.nan, 4294967.296])
async def test_ttl_out_of_range_is_refused(ttl: float) -> None:
    with pytest.raises(ValueError, match="ttl"):
        await send(ttl=ttl)


@pytest.mark.parametrize("ttl", [0.001, 4294967.295])
async def test_ttl_at_the_limits_is_accepted(ttl: float) -> None:
    with pytest.raises(RuntimeError, match=NOT_STARTED):
        await send(ttl=ttl)


async def test_timeout_must_be_positive() -> None:
    with pytest.raises(ValueError, match="timeout"):
        await send(timeout=0)


@pytest.mark.parametrize("priority", [-1, 256])
async def test_priority_out_of_range_is_refused(priority: int) -> None:
    with pytest.raises(ValueError, match="priority"):
        await send(priority=priority)


# Proton sends these as no id at all; a bool would pass an isinstance(int) check.
@pytest.mark.parametrize("field", ["message_id", "correlation_id"])
@pytest.mark.parametrize("value", [1.5, True])
async def test_id_of_a_type_amqp_cannot_carry_is_refused(field: str, value: Any) -> None:
    with pytest.raises(TypeError, match=field):
        await send(**{field: value})


@pytest.mark.parametrize("value", [-1, 2**64])
async def test_integer_id_outside_ulong_is_refused(value: int) -> None:
    with pytest.raises(ValueError, match="message_id"):
        await send(message_id=value)


@pytest.mark.parametrize("value", ["s", b"b", uuid.uuid4(), 0, 2**64 - 1])
async def test_ids_amqp_can_carry_are_accepted(value: Any) -> None:
    with pytest.raises(RuntimeError, match=NOT_STARTED):
        await send(message_id=value, correlation_id=value)


async def test_annotation_key_must_be_a_string() -> None:
    with pytest.raises(TypeError, match="annotation"):
        await send(annotations={3: "x"})


async def test_unencodable_annotation_does_not_blame_the_body() -> None:
    with pytest.raises(TypeError, match="cannot encode message") as caught:
        await send(annotations={"k": object()})
    assert "body" not in str(caught.value)
