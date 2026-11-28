from __future__ import annotations

import asyncio
import itertools
import logging
import math
import threading
import uuid
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from typing import Any

from proton import SSL, Message

from ._engine import Engine, EngineConfig, PendingSend, Received, Routing, Settlement, _Subscription
from .errors import ArtemisError, ClientClosed, EngineFailed, SendBacklogFull

log = logging.getLogger("aioartemis")

_THREAD_NAME = "aioartemis"


class _FutureOutcome:
    """Bridges a result from the proton thread into an asyncio future."""

    def __init__(self, client: Client) -> None:
        self._loop = client._running_loop()
        self.future: asyncio.Future[Any] = self._loop.create_future()
        client._outstanding.add(self.future)
        self.future.add_done_callback(client._outstanding.discard)

    def ok(self, value: Any = None) -> None:
        _call_soon(self._loop, self._set, value, None)

    def fail(self, exc: BaseException) -> None:
        _call_soon(self._loop, self._set, None, exc)

    def _set(self, value: Any, exc: BaseException | None) -> None:
        if self.future.done():
            return
        if exc is None:
            self.future.set_result(value)
        else:
            self.future.set_exception(exc)


@dataclass(frozen=True)
class IncomingMessage:
    """A received message. It stays unsettled, counting against the subscription's
    `prefetch`, until one of `accept`, `reject`, `nack` or `release` is called.

    Each of those settles the message locally and queues the outcome for the
    broker; it returns without waiting for the broker to see it. If the connection
    drops in between, the broker redelivers the message, so processing must
    tolerate duplicates even after a successful `accept`.

    Attributes:
        body: The decoded AMQP body (`str`, `bytes`, `dict`, `list`, numbers, ...).
        properties: The application properties, empty if there are none.
        message_id: The AMQP message id. Messages sent by this library always
            carry one; messages from other producers may have `None`.
        delivery_count: How many earlier deliveries of this message failed:
            0 on the first delivery, incremented by `nack` but not by `release`.
        correlation_id: The AMQP correlation id, `None` if unset.
        reply_to: The address to send a reply to, `None` if unset.
        subject: The AMQP subject, `None` if unset.
        content_type: The MIME type of the body, `None` if unset.
        group_id: The AMQP group id, `None` if unset.
        priority: The AMQP priority, 4 unless the sender set another.
        ttl: The time to live in seconds the sender set, not the time left;
            `None` if the message does not expire.
        durable: Whether the sender asked the broker to persist the message.
        annotations: The message annotations, empty if there are none. Keys
            are strings, except the numeric ones AMQP reserves. Artemis adds
            `x-opt-ORIG-ADDRESS`, `x-opt-ORIG-QUEUE` and `x-opt-ORIG-MESSAGE-ID`
            to messages it moves to a dead-letter or expiry address, and
            `x-opt-ACTUAL-EXPIRY` to expired ones.

    All four methods raise `DeliveryLost` if the message was already settled or
    came over a connection or subscription that is gone.
    """

    body: Any
    properties: dict[str, Any]
    message_id: Any
    delivery_count: int
    correlation_id: Any
    reply_to: str | None
    subject: str | None
    content_type: str | None
    group_id: str | None
    priority: int
    ttl: float | None
    durable: bool
    annotations: dict[str | int, Any]
    _client: Client
    _received: Received

    async def accept(self) -> None:
        """The message was processed; the broker removes it from the queue."""
        await self._client._settle(self._received, "accept")

    async def reject(self) -> None:
        """The message can never be processed. Artemis moves it straight to the
        address's dead-letter address, ignoring `max-delivery-attempts`, or drops
        it when none is configured. For a failure that may pass, use `nack`."""
        await self._client._settle(self._received, "reject")

    async def nack(self) -> None:
        """Processing failed: redeliver the message, counting a failed attempt, so
        the broker's `max-delivery-attempts` and dead-letter address apply."""
        await self._client._settle(self._received, "nack")

    async def release(self) -> None:
        """Hand the message back unprocessed (e.g. on shutdown) without counting
        an attempt. A message released over and over is never dead-lettered."""
        await self._client._settle(self._received, "release")


class Subscription:
    """Messages received for one `Client.subscribe` call.

    Iterate with `async for`, or call `get`. Iteration never ends by itself: leave
    it with `break`, by cancelling, or through the error the subscription fails
    with: `LinkRefused` if the broker detaches it, `ClientClosed` when the client
    closes, `EngineFailed` if the engine dies.

    Messages that arrived over a connection that has since dropped are never
    handed out: they can no longer be settled and the broker redelivers them.
    """

    def __init__(self, client: Client) -> None:
        self._client = client
        self._messages: deque[IncomingMessage] = deque()
        self._error: BaseException | None = None
        self._ready = asyncio.Event()

    async def get(self) -> IncomingMessage:
        """Wait for the next message.

        Raises:
            LinkRefused: The broker detached the subscription.
            ClientClosed: The client was closed.
            EngineFailed: The engine thread died.
        """
        while True:
            self._drop_stale()
            if self._messages:
                return self._messages.popleft()
            if self._error is not None:
                raise self._error
            self._ready.clear()
            await self._ready.wait()

    def qsize(self) -> int:
        """Number of messages ready to be returned by `get` without waiting."""
        self._drop_stale()
        return len(self._messages)

    def empty(self) -> bool:
        """Whether `get` would have to wait."""
        return self.qsize() == 0

    def _push(self, message: IncomingMessage) -> None:
        self._messages.append(message)
        self._ready.set()

    def _fail(self, error: BaseException) -> None:
        if self._error is None:
            self._error = error
        self._ready.set()

    def _drop_stale(self) -> None:
        live = self._client._live_epoch
        while self._messages and self._messages[0]._received.epoch != live:
            self._messages.popleft()

    def __aiter__(self) -> AsyncIterator[IncomingMessage]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[IncomingMessage]:
        while True:
            yield await self.get()


class Client:
    """asyncio AMQP 1.0 client for ActiveMQ Artemis with failover across nodes.

    Use it once, as an async context manager: entering connects, leaving closes.
    The client belongs to the event loop it was entered in, and runs the AMQP
    engine on a thread of its own with a single connection to one node at a time.
    Delivery is at-least-once; see the Delivery guarantees page.

    Args:
        urls: Every node to use, as `amqp://host:port` (or one load balancer).
        user: User name for SASL authentication.
        password: Password for SASL authentication. Over `amqp://` it is sent in
            clear text.
        heartbeat: AMQP idle timeout in seconds: a connection that carries no
            traffic for this long is considered dead. `None` disables it.
        connect_timeout: Seconds `async with Client(...)` waits for the first
            connection before raising `TimeoutError`.
        open_timeout: Seconds a single node may take to open a connection before
            the client gives up on it and tries the next one.
        close_timeout: Seconds closing waits, in all, for the broker to answer
            the sends it holds and to confirm the close, before dropping the
            connection.
        reconnect_base: Seconds of the first backoff step between passes over
            the nodes.
        reconnect_max: Cap of the backoff, in seconds. A connection must also
            stay up this long before the backoff resets.
        shuffle: Shuffle `urls` once per client, to spread clients over nodes.
        auth_retry_window: Seconds during which refused credentials are retried
            like an unreachable node, for brokers whose authentication backend
            (LDAP, ...) refuses valid credentials while it restarts: counted from
            the start before the first login, and after it from the first refusal
            once every node has refused. `None` raises `AuthenticationFailed` at
            the first refusal before a login, and once every node has refused
            after it.
        max_pending_sends: How many `send` calls may wait for the broker at
            once, including those queued while no node is reachable. A send
            beyond it raises `SendBacklogFull` at once. `None` removes the limit.
        send_timeout: Seconds a `send` may take unless it passes its own
            `timeout`. `None` lets sends wait for a node to come back forever.

    Raises:
        ValueError: `urls` is empty, or a setting is out of range: the timings
            must be finite, `connect_timeout`, `open_timeout` and
            `reconnect_base` above 0, `reconnect_max` at least
            `reconnect_base`, `heartbeat` at most about 49.7 days, and
            `max_pending_sends` an integer of at least 1.
        RuntimeError: An `amqps://` URL was given, but python-qpid-proton was built
            without OpenSSL.
    """

    def __init__(
        self,
        urls: list[str],
        *,
        user: str | None = None,
        password: str | None = None,
        heartbeat: float | None = 10.0,
        connect_timeout: float = 30.0,
        open_timeout: float = 10.0,
        close_timeout: float = 5.0,
        reconnect_base: float = 0.1,
        reconnect_max: float = 10.0,
        shuffle: bool = True,
        auth_retry_window: float | None = None,
        max_pending_sends: int | None = 10_000,
        send_timeout: float | None = 30.0,
    ) -> None:
        if not urls:
            raise ValueError("at least one url is required")
        if max_pending_sends is not None and not _is_int(max_pending_sends, 1):
            raise ValueError("max_pending_sends must be an integer of at least 1")
        if heartbeat is not None:
            _check_seconds("heartbeat", heartbeat, 0, _MAX_MILLIS)
        _check_seconds("connect_timeout", connect_timeout, 0, math.inf, above_minimum=True)
        _check_seconds("open_timeout", open_timeout, 0, math.inf, above_minimum=True)
        _check_seconds("close_timeout", close_timeout, 0, math.inf)
        _check_seconds("reconnect_base", reconnect_base, 0, math.inf, above_minimum=True)
        _check_seconds("reconnect_max", reconnect_max, reconnect_base, math.inf)
        if auth_retry_window is not None:
            _check_seconds("auth_retry_window", auth_retry_window, 0, math.inf)
        if send_timeout is not None:
            _check_seconds("send_timeout", send_timeout, 0, math.inf, above_minimum=True)
        if any(url.startswith("amqps://") for url in urls) and not SSL.present():
            # python-qpid-proton builds without TLS, silently, when the OpenSSL headers
            # are missing; amqps:// would otherwise fail later on the engine thread.
            raise RuntimeError(
                "amqps:// needs TLS, but python-qpid-proton was built without OpenSSL. Install "
                "pkg-config and the OpenSSL headers (libssl-dev on Debian/Ubuntu, openssl-dev on "
                "Alpine), then rebuild it: pip install --force-reinstall --no-cache-dir python-qpid-proton"
            )
        self._config = EngineConfig(
            urls=list(urls),
            user=user,
            password=password,
            heartbeat=heartbeat,
            open_timeout=open_timeout,
            close_timeout=close_timeout,
            reconnect_base=reconnect_base,
            reconnect_max=reconnect_max,
            auth_retry_window=auth_retry_window,
        )
        self._shuffle = shuffle
        self._connect_timeout = connect_timeout
        self._max_pending_sends = max_pending_sends
        self._send_timeout = send_timeout
        self._pending_sends = 0
        self._loop: asyncio.AbstractEventLoop | None = None
        self._engine: Engine | None = None
        self._thread: threading.Thread | None = None
        self._connected = asyncio.Event()
        self._failure: BaseException | None = None
        self._failed = asyncio.Event()
        self._closed = False
        self._closing = asyncio.Event()
        self._close_done = asyncio.Event()
        self._last_error: str | None = None
        self._live_epoch: int | None = None
        self._outstanding: set[asyncio.Future[Any]] = set()
        self._subscriptions: dict[int, Subscription] = {}
        self._subscription_ids = itertools.count()
        self._connected_url: str | None = None

    @property
    def is_connected(self) -> bool:
        """Whether a connection to a node is open right now."""
        return self._connected.is_set()

    @property
    def connected_url(self) -> str | None:
        """URL of the node of the current connection, or of the last one while
        reconnecting; `None` before the first connection."""
        return self._connected_url

    @property
    def last_error(self) -> str | None:
        """Why the last connection attempt failed or the last connection dropped."""
        return self._last_error

    async def __aenter__(self) -> Client:
        """Start the engine and wait for the first connection.

        Raises:
            TimeoutError: No node could be reached within `connect_timeout`; the
                message includes the last error.
            AuthenticationFailed: The credentials were refused, and kept being
                refused for `auth_retry_window` if one is set.
            ClientClosed: `aclose` was called before or while connecting.
            RuntimeError: The client was already entered once.
        """
        if self._thread is not None:
            raise RuntimeError("a Client can be entered only once")
        if self._closed:
            raise ClientClosed("client closed")
        self._loop = asyncio.get_running_loop()
        engine = self._engine = Engine(self._config, _Listener(self), shuffle=self._shuffle)
        self._thread = threading.Thread(target=self._run, args=(engine,), name=_THREAD_NAME, daemon=True)
        self._thread.start()
        try:
            await self._wait_until_connected()
        except BaseException:
            # Covers cancellation too: __aexit__ never runs when __aenter__ fails,
            # and the proton thread would otherwise reconnect forever.
            await asyncio.shield(self.aclose())
            raise
        return self

    async def _wait_until_connected(self) -> None:
        try:
            async with asyncio.timeout(self._connect_timeout):
                # A loop, not a single wait: the first connection may open and
                # drop again before this task gets to look at it.
                while not self.is_connected:
                    if self._failure is not None:
                        raise self._failure
                    if self._closing.is_set():
                        raise ClientClosed("client closed while connecting")
                    await _first_of(self._connected, self._failed, self._closing)
        except TimeoutError as exc:
            reason = f": {self._last_error}" if self._last_error else ""
            raise TimeoutError(
                f"could not connect to any of {self._config.urls} in {self._connect_timeout}s{reason}"
            ) from exc

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Close the client; leaving `async with` does this. Idempotent.

        Sends not yet handed to the broker and subscriptions fail with
        `ClientClosed`. Sends the broker holds get up to `close_timeout` for its
        answer; those it does not answer in time raise `SendOutcomeUnknown`. A
        second call waits for the first. Waits at most `close_timeout` plus two
        seconds.
        """
        if self._closed:
            await self._close_done.wait()
            return
        self._closed = True
        self._closing.set()
        try:
            engine, thread = self._engine, self._thread
            if engine is None or thread is None:
                return
            with suppress(ClientClosed):
                engine.submit(engine.shutdown)
            await asyncio.to_thread(thread.join, self._config.close_timeout + 2)
            if thread.is_alive():
                log.warning("proton thread did not exit within the close timeout")
            self._fail_outstanding(ClientClosed("client closed"))
        finally:
            self._close_done.set()

    async def send(
        self,
        address: str,
        body: Any,
        *,
        properties: dict[str, Any] | None = None,
        message_id: str | bytes | uuid.UUID | int | None = None,
        durable: bool = True,
        routing: Routing = "queue",
        priority: int | None = None,
        ttl: float | None = None,
        correlation_id: str | bytes | uuid.UUID | int | None = None,
        reply_to: str | None = None,
        subject: str | None = None,
        content_type: str | None = None,
        group_id: str | None = None,
        annotations: dict[str, Any] | None = None,
        # Not asyncio.timeout: that cannot report the message id of a send it cut off.
        timeout: float | None = None,  # noqa: ASYNC109
    ) -> Any:
        """Send a message and wait until the broker has accepted it.

        While the client is reconnecting the message waits in a local queue of at
        most `max_pending_sends` sends. Bound a send with `timeout` rather than
        by cancelling it: a cancelled send that was already handed to the broker
        ends in `CancelledError` or `TimeoutError`, without the message id a
        retry needs.

        Args:
            address: The Artemis address to send to.
            body: The AMQP body: `str`, `bytes`, `dict`, `list`, numbers, ...
            properties: AMQP application properties.
            message_id: Id for consumers to deduplicate by: a `str`, `bytes`,
                `UUID` or an `int` from 0 to 2**64 - 1; a UUID string by default.
                Pass the same id when retrying after `SendOutcomeUnknown`. Artemis
                itself does not deduplicate by it: for that, also set the
                `_AMQ_DUPL_ID` property.
            durable: Ask the broker to persist the message.
            routing: `"queue"` (anycast) or `"topic"` (multicast). Decides how
                Artemis auto-creates the address.
            priority: AMQP priority, 4 when unset. Artemis uses 0-9 and is
                likely to deliver higher ones first, but not ahead of messages
                already sent to a subscription within its `prefetch`.
            ttl: Seconds until the broker expires the message, moving it to
                the address's expiry address or dropping it; from 0.001 to about
                49.7 days. Artemis may clamp it to the address's
                `min-expiry-delay` and `max-expiry-delay`. `None` never expires.
            correlation_id: AMQP correlation id, e.g. the id of the request
                this message answers. Same types as `message_id`.
            reply_to: Address the receiver should reply to.
            subject: AMQP subject.
            content_type: MIME type of the body.
            group_id: AMQP group id: Artemis delivers the messages of a group
                to one subscription while it stays attached; this does not make
                processing serial (see the delivery guarantees).
            annotations: AMQP message annotations with string keys, for broker
                features with no parameter of their own, e.g. the integers
                `x-opt-delivery-delay` (ms) or `x-opt-delivery-time` (ms since
                the epoch) to schedule delivery. Artemis ignores a delay given
                as a string.
            timeout: Seconds to wait for the broker's answer; the client's
                `send_timeout` when `None`.

        Returns:
            The message id.

        Raises:
            SendOutcomeUnknown: The outcome is unknown; retry with the same id.
                `ConnectionLost` when the connection dropped.
            SendTimedOut: `timeout` passed before the message was handed to the
                broker; it was not sent.
            SendRejected: The broker refused the message.
            SendReleased: The broker did not take the message; safe to resend.
            SendBacklogFull: `max_pending_sends` sends are already waiting; this
                one was not sent.
            LinkRefused: The broker refused the link for this address.
            ClientClosed: The client was closed.
            AuthenticationFailed: The credentials were refused by every node.
            EngineFailed: The engine thread died.
            TypeError: AMQP cannot encode the message, or an id is not a `str`,
                `bytes`, `UUID` or `int`.
            ValueError: `timeout`, `ttl`, `priority` or an `int` id is out of
                range.
        """
        message_id = message_id if message_id is not None else str(uuid.uuid4())
        _check_id("message_id", message_id)
        if correlation_id is not None:
            _check_id("correlation_id", correlation_id)
        if ttl is not None and not _MIN_TTL <= ttl <= _MAX_TTL:
            raise ValueError(f"ttl must be between {_MIN_TTL} and {_MAX_TTL} seconds, not {ttl}")
        if priority is not None and not (isinstance(priority, int) and 0 <= priority <= 255):
            raise ValueError(f"priority must be an integer from 0 to 255, not {priority!r}")
        if timeout is not None:
            _check_seconds("timeout", timeout, 0, math.inf, above_minimum=True)
        if annotations is not None and not all(type(key) is str for key in annotations):
            raise TypeError("annotation keys must be strings")
        optional = {
            "priority": priority,
            "ttl": ttl,
            "correlation_id": correlation_id,
            "reply_to": reply_to,
            "subject": subject,
            "content_type": content_type,
            "group_id": group_id,
            "annotations": annotations,
        }
        message = Message(
            body=body,
            properties=properties,
            id=message_id,
            durable=durable,
            **{name: value for name, value in optional.items() if value is not None},
        )
        try:
            encoded = message.encode()
        except Exception as exc:
            raise TypeError(f"cannot encode message: {exc}") from exc

        engine = self._usable_engine()
        if self._max_pending_sends is not None and self._pending_sends >= self._max_pending_sends:
            raise SendBacklogFull(f"{self._pending_sends} sends are already waiting for the broker")

        outcome = _FutureOutcome(self)
        item = PendingSend(encoded, message_id, outcome)
        engine.submit(lambda: engine.send(address, routing, item), outcome)
        self._pending_sends += 1
        deadline = timeout if timeout is not None else self._send_timeout
        try:
            if deadline is not None:
                done, _ = await asyncio.wait({outcome.future}, timeout=deadline)
                if not done:
                    # The engine decides, since only it knows whether the message
                    # has gone to the broker; if it is gone, closing fails the future.
                    with suppress(ArtemisError):
                        engine.submit(lambda: engine.expire(address, routing, item, deadline))
            return await outcome.future
        except asyncio.CancelledError:
            item.abandoned = True
            # asyncio.wait does not cancel what it waits on; a future left pending
            # stays outstanding and gets an exception nobody will retrieve.
            outcome.future.cancel()
            with suppress(ArtemisError):
                engine.submit(lambda: engine.forget(address, routing, item))
            raise
        finally:
            self._pending_sends -= 1

    @asynccontextmanager
    async def subscribe(
        self, address: str, *, prefetch: int = 10, routing: Routing = "queue"
    ) -> AsyncGenerator[Subscription, None]:
        """Receive messages from an address; use as
        `async with client.subscribe(...) as subscription`.

        Entering waits until the broker attaches the link, which while the client
        is reconnecting lasts until it is back; bound it with `asyncio.timeout` if
        that matters. The subscription is re-attached after every failover, but
        not after the broker detaches it. Leaving closes it; messages not yet
        settled are redelivered by the broker.

        With `routing="topic"` the broker keeps a queue for the subscription only
        while it is attached: messages published while the client is
        reconnecting are not delivered to it.

        Args:
            address: The Artemis address (queue) to receive from.
            prefetch: How many messages may be delivered but not yet settled.
            routing: `"queue"` (anycast, consumers compete) or `"topic"`
                (multicast, each subscription gets every message).

        Raises:
            LinkRefused: The broker refused the subscription.
            ClientClosed: The client was closed.
            ValueError: `prefetch` is not an integer from 1 to 2**31 - 1.
        """
        if not _is_int(prefetch, 1, 2**31 - 1):
            raise ValueError(f"prefetch must be an integer from 1 to 2**31 - 1, not {prefetch!r}")
        engine = self._usable_engine()
        subscription = Subscription(self)
        subscription_id = next(self._subscription_ids)
        loop = self._running_loop()

        def deliver(received: Received) -> None:
            _call_soon(loop, self._deliver, subscription, received)

        def fail(exc: BaseException) -> None:
            _call_soon(loop, subscription._fail, exc)

        opened = _FutureOutcome(self)
        # Built on the proton thread: it will hold a proton Link, and the last
        # reference to a proton object must not be dropped on this thread.
        engine.submit(
            lambda: engine.subscribe(
                _Subscription(subscription_id, address, routing, prefetch, deliver, fail, opened)
            ),
            opened,
        )
        self._subscriptions[subscription_id] = subscription
        try:
            await opened.future
            yield subscription
        finally:
            del self._subscriptions[subscription_id]
            with suppress(ArtemisError):
                engine.submit(lambda: engine.unsubscribe(subscription_id))

    # -- internals ----------------------------------------------------------------

    def _deliver(self, subscription: Subscription, received: Received) -> None:
        subscription._push(
            IncomingMessage(
                body=received.body,
                properties=received.properties,
                message_id=received.message_id,
                delivery_count=received.delivery_count,
                correlation_id=received.correlation_id,
                reply_to=received.reply_to,
                subject=received.subject,
                content_type=received.content_type,
                group_id=received.group_id,
                priority=received.priority,
                ttl=received.ttl,
                durable=received.durable,
                annotations=received.annotations,
                _client=self,
                _received=received,
            )
        )

    async def _settle(self, received: Received, how: Settlement) -> None:
        engine = self._usable_engine()
        outcome = _FutureOutcome(self)
        engine.submit(
            lambda: engine.settle_received(
                received.subscription_id, received.delivery_id, received.epoch, how, outcome
            ),
            outcome,
        )
        await outcome.future

    def _usable_engine(self) -> Engine:
        if self._failure is not None:
            raise self._failure
        if self._closed:
            raise ClientClosed("client closed")
        if self._engine is None:
            raise RuntimeError("use the Client as an async context manager first")
        return self._engine

    def _running_loop(self) -> asyncio.AbstractEventLoop:
        if self._loop is None:
            raise RuntimeError("use the Client as an async context manager first")
        return self._loop

    def _run(self, engine: Engine) -> None:
        loop = self._running_loop()
        container = engine.new_container()
        try:
            container.run()
        except BaseException as exc:
            log.exception("proton thread died")
            _call_soon(loop, self._mark_failed, EngineFailed(f"proton thread died: {exc!r}"))
            engine.crash_cleanup(container)
        finally:
            engine.release_fds()
            _call_soon(loop, self._engine_exited)

    def _engine_exited(self) -> None:
        self._connected.clear()
        self._live_epoch = None
        error = self._failure or ClientClosed("client closed")
        self._fail_outstanding(error)
        for subscription in self._subscriptions.values():
            subscription._fail(error)

    def _fail_outstanding(self, error: BaseException) -> None:
        for future in list(self._outstanding):
            if not future.done():
                future.set_exception(error)

    def _mark_connected(self, url: str, epoch: int) -> None:
        self._connected_url = url
        self._live_epoch = epoch
        self._connected.set()

    def _mark_disconnected(self) -> None:
        self._live_epoch = None
        self._connected.clear()

    def _mark_failed(self, exc: BaseException) -> None:
        self._failure = exc
        self._failed.set()

    def _record_error(self, reason: str) -> None:
        self._last_error = reason


class _Listener:
    def __init__(self, client: Client) -> None:
        self._client = client
        self._loop = client._running_loop()

    def connected(self, url: str, epoch: int) -> None:
        _call_soon(self._loop, self._client._mark_connected, url, epoch)

    def disconnected(self) -> None:
        _call_soon(self._loop, self._client._mark_disconnected)

    def fatal(self, exc: BaseException) -> None:
        _call_soon(self._loop, self._client._mark_failed, exc)

    def error(self, reason: str) -> None:
        _call_soon(self._loop, self._client._record_error, reason)


async def _first_of(*events: asyncio.Event) -> None:
    waiters = [asyncio.ensure_future(event.wait()) for event in events]
    try:
        await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for waiter in waiters:
            waiter.cancel()


def _call_soon(loop: asyncio.AbstractEventLoop, callback: Any, *args: Any) -> None:
    # The loop may already be closed if the application exited without closing us.
    with suppress(RuntimeError):
        loop.call_soon_threadsafe(callback, *args)


# AMQP carries a ttl, like the idle timeout behind the heartbeat, as whole
# milliseconds in a uint; proton reads a ttl of 0 as "no ttl".
_MAX_MILLIS = (2**32 - 1) / 1000
_MIN_TTL = 0.001
_MAX_TTL = _MAX_MILLIS


def _is_int(value: Any, minimum: int, maximum: float = math.inf) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and minimum <= value <= maximum


def _check_seconds(
    name: str, value: float, minimum: float, maximum: float, *, above_minimum: bool = False
) -> None:
    """A bad timing setting would otherwise kill the proton thread or make it
    reconnect in a tight loop."""
    low_ok = value > minimum if above_minimum else value >= minimum
    if isinstance(value, bool) or not (math.isfinite(value) and low_ok and value <= maximum):
        bound = "above" if above_minimum else "at least"
        raise ValueError(f"{name} must be a finite number of seconds {bound} {minimum}, not {value}")


def _check_id(name: str, value: Any) -> None:
    """Proton sends an id of any other type as no id at all, without an error."""
    if isinstance(value, bool) or not isinstance(value, str | bytes | uuid.UUID | int):
        raise TypeError(f"{name} must be str, bytes, UUID or int, not {type(value).__name__}")
    if isinstance(value, int) and not 0 <= value < 2**64:
        raise ValueError(f"{name} as an int must be from 0 to 2**64 - 1, not {value}")
