import asyncio
import threading
import time
from contextlib import suppress

import pytest
from proton import symbol

from aioartemis import (
    Client,
    ClientClosed,
    EngineFailed,
    LinkRefused,
    SendBacklogFull,
    SendOutcomeUnknown,
    SendTimedOut,
)
from fake_peer import fake_peer, free_port, url_of


def proton_threads() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name == "aioartemis" and t.is_alive()]


async def test_connection_closed_by_broker_with_error_is_reconnected() -> None:
    with fake_peer(close_with="amqp:internal-error") as peer:
        async with Client([url_of(peer)], heartbeat=1.0) as client:
            async with asyncio.timeout(10):
                while peer.connections < 2 or not client.is_connected:
                    await asyncio.sleep(0.05)

            await asyncio.wait_for(client.send("q", "after"), 5)

    assert peer.received == ["after"]


async def test_node_that_drops_every_connection_is_backed_off() -> None:
    with fake_peer(close_with="amqp:connection:redirect", close_after=0.0, close_every=True) as peer:
        client = Client([url_of(peer)], reconnect_base=0.1, reconnect_max=10.0, connect_timeout=60)
        entering = asyncio.create_task(client.__aenter__())
        await asyncio.sleep(2)
        connections = peer.connections
        await client.aclose()
        # The client may catch a moment between open and close and count as
        # connected; either way only the number of attempts matters here.
        with suppress(ClientClosed):
            await entering

    # Exponential backoff from 0.1 s allows a handful of attempts in 2 s; a
    # counter reset on every successful open would allow thousands.
    assert connections <= 10


async def test_connection_dropped_right_after_first_open_does_not_fail_startup() -> None:
    # The client may catch the first connection between its open and its close and
    # legitimately return from __aenter__ then; it must never return disconnected.
    with fake_peer(close_with="amqp:internal-error", close_after=0.0) as peer:
        async with Client([url_of(peer)], connect_timeout=10) as client:
            assert client.is_connected


async def test_startup_timeout_reports_the_last_error() -> None:
    with pytest.raises(TimeoutError, match=r"(?i)connection refused"):
        async with Client([f"amqp://127.0.0.1:{free_port()}"], connect_timeout=1.5):
            pass


async def test_cancelled_startup_leaves_no_thread_behind() -> None:
    nowhere = f"amqp://127.0.0.1:{free_port()}"
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.5), Client([nowhere]):
            pass
    assert proton_threads() == []


async def test_close_during_startup_returns_promptly() -> None:
    client = Client([f"amqp://127.0.0.1:{free_port()}"], connect_timeout=30)
    entering = asyncio.create_task(client.__aenter__())
    await asyncio.sleep(0.3)
    started = time.monotonic()
    await client.aclose()
    with pytest.raises(ClientClosed):
        await asyncio.wait_for(entering, 3)
    assert time.monotonic() - started < 3


async def test_engine_crash_fails_calls_and_closes_the_connection() -> None:
    def boom() -> None:
        raise RuntimeError("bug on the proton thread")

    with fake_peer() as peer:
        client = Client([url_of(peer)])
        await client.__aenter__()
        assert client._engine is not None
        client._engine.submit(boom)  # a command without an outcome: nothing to report it to

        with pytest.raises(EngineFailed):
            await asyncio.wait_for(client.send("q", "x"), 5)
        async with asyncio.timeout(5):
            while peer.open_connections or proton_threads():
                await asyncio.sleep(0.05)
        await client.aclose()


async def test_refused_send_fails_only_that_address() -> None:
    with fake_peer(refuse=frozenset({"missing"})) as peer:
        async with Client([url_of(peer)]) as client:
            with pytest.raises(LinkRefused, match="amqp:not-found"):
                await asyncio.wait_for(client.send("missing", "x"), 5)

            await asyncio.wait_for(client.send("present", "y"), 5)
            assert client.is_connected

    assert peer.received == ["y"]


async def test_refused_subscribe_raises_instead_of_waiting_forever() -> None:
    with fake_peer(refuse=frozenset({"missing"})) as peer:
        async with Client([url_of(peer)]) as client:
            with pytest.raises(LinkRefused):
                async with asyncio.timeout(5), client.subscribe("missing"):
                    pass
            async with asyncio.timeout(5), client.subscribe("present"):
                pass
            assert client.is_connected


async def test_unresolvable_node_is_skipped_like_an_unreachable_one() -> None:
    with fake_peer() as peer:
        urls = ["amqp://no-such-node.invalid:5672", url_of(peer)]
        async with Client(urls, shuffle=False, connect_timeout=10) as client:
            assert client.connected_url == url_of(peer)
            assert "no-such-node.invalid" in (client.last_error or "")
            await asyncio.wait_for(client.send("q", "x"), 5)


async def test_send_beyond_the_backlog_limit_fails_at_once() -> None:
    with fake_peer(credit=0) as peer:
        async with Client([url_of(peer)], max_pending_sends=2) as client:
            waiting = [asyncio.create_task(client.send("q", n)) for n in range(2)]
            await asyncio.sleep(0.2)
            with pytest.raises(SendBacklogFull):
                await asyncio.wait_for(client.send("q", "one too many"), 1)
            assert not any(task.done() for task in waiting)

            waiting[0].cancel()
            with suppress(asyncio.CancelledError):
                await waiting[0]
            third = asyncio.create_task(client.send("q", "fits again"))
            await asyncio.sleep(0.2)
            assert not third.done(), "a cancelled send must free its place in the backlog"
            third.cancel()
            waiting[1].cancel()


def test_backlog_limit_must_be_positive() -> None:
    with pytest.raises(ValueError, match="max_pending_sends"):
        Client(["amqp://a:5672"], max_pending_sends=0)


async def test_header_property_and_annotation_fields_are_sent() -> None:
    with fake_peer() as peer:
        async with Client([url_of(peer)]) as client:
            await asyncio.wait_for(
                client.send(
                    "q",
                    "x",
                    priority=9,
                    ttl=1.5,
                    correlation_id="request-1",
                    reply_to="replies",
                    subject="order.created",
                    content_type="application/json",
                    group_id="customer-7",
                    annotations={"x-opt-delivery-delay": 1000},
                ),
                5,
            )

    [sent] = peer.messages
    assert sent.priority == 9
    assert sent.ttl == 1.5
    assert sent.correlation_id == "request-1"
    assert sent.reply_to == "replies"
    assert sent.subject == "order.created"
    assert sent.content_type == "application/json"
    assert sent.group_id == "customer-7"
    assert sent.annotations is not None
    assert sent.annotations == {"x-opt-delivery-delay": 1000}
    assert all(type(key) is symbol for key in sent.annotations), "AMQP requires symbol keys"


async def test_cancelled_send_waiting_for_credit_never_reaches_the_broker() -> None:
    with fake_peer(credit=0) as peer:
        async with Client([url_of(peer)]) as client:
            cancelled = asyncio.create_task(client.send("q", "cancelled"))
            await asyncio.sleep(0.2)
            cancelled.cancel()
            with suppress(asyncio.CancelledError):
                await cancelled
            kept = asyncio.create_task(client.send("q", "kept"))
            await asyncio.sleep(0.2)

            peer.grant(5)
            await asyncio.wait_for(kept, 5)
            await asyncio.sleep(0.2)  # the cancelled one, if it went out, arrives meanwhile

    assert peer.received == ["kept"]


async def test_client_closed_before_entering_starts_nothing() -> None:
    with fake_peer() as peer:
        client = Client([url_of(peer)])
        await client.aclose()

        with pytest.raises(ClientClosed):
            await asyncio.wait_for(client.__aenter__(), 5)
        await asyncio.sleep(0.3)

        assert not proton_threads()
        assert peer.connections == 0


async def test_send_that_times_out_waiting_for_credit_is_never_sent() -> None:
    with fake_peer(credit=0) as peer:
        async with Client([url_of(peer)], send_timeout=0.3) as client:
            with pytest.raises(SendTimedOut):
                await asyncio.wait_for(client.send("q", "timed out"), 5)

            peer.grant(5)
            await asyncio.wait_for(client.send("q", "probe"), 5)

    assert peer.received == ["probe"]


async def test_send_the_broker_does_not_answer_in_time_has_an_unknown_outcome() -> None:
    with fake_peer(answer=False) as peer:
        async with Client([url_of(peer)]) as client:
            with pytest.raises(SendOutcomeUnknown) as unknown:
                await asyncio.wait_for(client.send("q", "held", message_id="m-1", timeout=0.3), 5)

    assert type(unknown.value) is SendOutcomeUnknown, "the connection did not drop"
    assert unknown.value.message_id == "m-1", "the caller needs it to retry"
    assert peer.received == ["held"]


async def test_close_waits_for_the_broker_to_answer_sends_it_holds() -> None:
    with fake_peer(answer=False) as peer:
        client = Client([url_of(peer)], close_timeout=3)
        await client.__aenter__()
        sending = asyncio.create_task(client.send("q", "held", message_id="m-1"))
        async with asyncio.timeout(5):
            while not peer.received:
                await asyncio.sleep(0.05)

        closing = asyncio.create_task(client.aclose())
        await asyncio.sleep(0.3)
        assert not sending.done(), "the broker may still answer"
        peer.accept_all()

        assert await asyncio.wait_for(sending, 5) == "m-1"
        # Well before close_timeout: the close ends with the last answer, not on the timer.
        await asyncio.wait_for(closing, 1)


async def test_close_gives_up_on_unanswered_sends_after_close_timeout() -> None:
    with fake_peer(answer=False) as peer:
        client = Client([url_of(peer)], close_timeout=0.5)
        await client.__aenter__()
        sending = asyncio.create_task(client.send("q", "held", message_id="m-1"))
        async with asyncio.timeout(5):
            while not peer.received:
                await asyncio.sleep(0.05)

        started = time.monotonic()
        await asyncio.wait_for(client.aclose(), 5)

        with pytest.raises(SendOutcomeUnknown) as unknown:
            await sending
        assert time.monotonic() - started < 1.5
        assert unknown.value.message_id == "m-1"


async def test_close_does_not_wait_for_sends_the_caller_gave_up_on() -> None:
    with fake_peer(answer=False) as peer:
        client = Client([url_of(peer)], close_timeout=5)
        await client.__aenter__()
        with pytest.raises(SendOutcomeUnknown):
            await client.send("q", "held", timeout=0.3)

        started = time.monotonic()
        await asyncio.wait_for(client.aclose(), 10)

    assert time.monotonic() - started < 1


@pytest.mark.parametrize("give_up", ["timeout", "cancel"])
async def test_close_ends_once_the_last_waiting_caller_gives_up(give_up: str) -> None:
    with fake_peer(answer=False) as peer:
        client = Client([url_of(peer)], close_timeout=5)
        await client.__aenter__()
        timeout = 0.5 if give_up == "timeout" else None
        sending = asyncio.create_task(client.send("q", "held", timeout=timeout))
        async with asyncio.timeout(5):
            while not peer.received:
                await asyncio.sleep(0.05)

        started = time.monotonic()
        closing = asyncio.create_task(client.aclose())
        await asyncio.sleep(0.1)
        if give_up == "cancel":
            sending.cancel()
        with suppress(SendOutcomeUnknown, asyncio.CancelledError):
            await sending
        await asyncio.wait_for(closing, 10)

    assert time.monotonic() - started < 1.5


async def test_cancelled_send_leaves_nothing_outstanding() -> None:
    # Every outstanding future gets ClientClosed on close; one nobody awaits any
    # more is logged by asyncio as "Future exception was never retrieved".
    with fake_peer(credit=0) as peer:
        async with Client([url_of(peer)]) as client:
            sending = asyncio.create_task(client.send("q", "x"))
            await asyncio.sleep(0.2)
            sending.cancel()
            with suppress(asyncio.CancelledError):
                await sending

            assert not client._outstanding


async def test_second_close_waits_for_the_first() -> None:
    with fake_peer(answer=False) as peer:
        client = Client([url_of(peer)], close_timeout=1)
        await client.__aenter__()
        sending = asyncio.create_task(client.send("q", "held"))
        async with asyncio.timeout(5):
            while not peer.received:
                await asyncio.sleep(0.05)

        first = asyncio.create_task(client.aclose())
        await asyncio.sleep(0.1)
        await asyncio.wait_for(client.aclose(), 5)

        assert first.done(), "the second close returned while the first still waited"
        with suppress(SendOutcomeUnknown):
            await sending
