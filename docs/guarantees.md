# Delivery guarantees

aioartemis delivers **at least once**. A message is never silently lost by the client, but it can arrive
more than once and out of order. Write consumers so that processing the same message twice is harmless.

## Where duplicates come from

1. **Redelivery of unsettled messages.** A message that was delivered but not settled when the
   connection dropped, the subscription closed or the consumer crashed is delivered again, possibly to
   another consumer.
2. **`accept()` does not wait for the broker.** It settles the message locally and queues the outcome;
   if the connection drops before the broker sees it, the broker redelivers the message. A successful
   `accept()` is not proof that the broker will not deliver the message again.
3. **Retried sends.** When a message was handed to the broker but the broker did not answer, because the
   connection dropped (`ConnectionLost`), the client closed or the send timed out, `send()` raises
   `SendOutcomeUnknown`: the message may or may not have arrived. If you send it again, it may arrive
   twice.

## Deduplicating

Every message sent with aioartemis carries a `message_id`, a UUID unless you pass your own. `send()`
returns it and `SendOutcomeUnknown.message_id` carries it, so a retry can reuse the same id:

```python
from aioartemis import SendOutcomeUnknown

try:
    await client.send("orders", order, message_id=order["id"])
except SendOutcomeUnknown as lost:
    await client.send("orders", order, message_id=lost.message_id)
```

On the consumer side, record the ids of processed messages in the same transaction as the effect of
processing them, and skip a message whose id is already recorded. Messages from other producers may have
no `message_id` (`None`); deduplicate those by a business key instead.

Artemis itself does not deduplicate by `message_id`: two sends with the same id are two messages. Its
[duplicate detection](https://activemq.apache.org/components/artemis/documentation/latest/duplicate-detection.html)
keys on the `_AMQ_DUPL_ID` application property instead. The broker accepts a resend carrying an id it has
already seen and drops it:

```python
await client.send("orders", order, message_id=order["id"], properties={"_AMQ_DUPL_ID": order["id"]})
```

The broker remembers a bounded number of ids per address (`id-cache-size`, 20,000 by default), so this
narrows the window for duplicates from retried sends; it does not replace deduplication by consumers,
which also covers redeliveries.

## Ordering

Order is not guaranteed. A redelivered message arrives after messages that were sent later, and
competing consumers of one queue interleave.

Artemis delivers the messages sent with one `group_id` to a single subscription while it stays
attached. That does not make their processing serial:

- when the subscription closes, or the client fails over and re-attaches it, the group moves to another
  consumer, and the old one's unsettled messages are redelivered alongside newer ones;
- within one subscription, up to `prefetch` messages of a group arrive before any is settled, and an
  application that hands them to separate tasks processes them in parallel.

With `routing="topic"` every subscription has a queue of its own, and grouping applies within each.

## Sending

`send()` returns once the broker has **accepted** the message. If the broker refuses it, `send()` raises
`SendRejected`; if the broker does not take it, `SendReleased`. See [Errors](errors.md).

While no node is reachable, sends wait in a local queue and go out once the client has reconnected. At
most `max_pending_sends` sends (10,000 by default) wait for the broker at once, queued or already handed
over; one more raises `SendBacklogFull` at once, without sending anything.

Every send gives up after `timeout` seconds, the client's `send_timeout` (30 by default) unless the call
passes its own. A message still in the local queue then is removed from it and `send()` raises
`SendTimedOut`: it was not sent. A message already handed to the broker cannot be recalled, so `send()`
raises `SendOutcomeUnknown` with its `message_id`. Use `timeout` rather than `asyncio.timeout` or
cancelling the call: those end in `TimeoutError` or `CancelledError`, which cannot say whether the
message went out, nor carry its id.

`aclose()` fails the sends still in the local queue with `ClientClosed`, then waits up to `close_timeout`
for the broker to answer the ones it holds, and only then closes the connection. Sends the broker does not
answer in time raise `SendOutcomeUnknown`.

## Settling received messages

A received message stays unsettled until you call one of:

| Method | Meaning | Effect in Artemis | `delivery_count` on redelivery |
| --- | --- | --- | --- |
| `accept()` | processed | removed from the queue | — |
| `nack()` | processing failed, may succeed later | redelivered; after `max-delivery-attempts` failures moved to the dead-letter address | incremented |
| `release()` | not processed, e.g. shutting down | redelivered | unchanged |
| `reject()` | can never be processed | moved to the dead-letter address at once (dropped if none is configured) | — |

If the connection the message came over has dropped since, these raise `DeliveryLost`: the broker
redelivers the message, possibly to another consumer, so there is nothing left to settle. Catch it in a
consumer loop, or the error ends the loop and the subscription with it:

```python
from contextlib import suppress

from aioartemis import DeliveryLost

async for message in orders:
    process(message.body)
    with suppress(DeliveryLost):
        await message.accept()
```

`delivery_count` is the number of earlier deliveries that failed. Use `nack()` for failures: a message
that is only ever `release()`d is redelivered forever and never reaches the dead-letter address.

At most `prefetch` messages per subscription are delivered but not yet settled; the broker sends more as
you settle them.

## Resending a received message

Every attribute of `IncomingMessage` except `delivery_count` is a `send()` parameter of the same name, so
a message, e.g. one taken from a dead-letter queue, can be sent on by passing them through. Before you do:

- **`ttl`** is the time to live the sender set, not the time left: resending starts it over.
- **`annotations`** of a dead-lettered or expired message carry the `x-opt-ORIG-*` and
  `x-opt-ACTUAL-EXPIRY` entries Artemis added; drop them, or they go back to the broker with the message.
- **`_AMQ_DUPL_ID`** in `properties` makes Artemis drop the resend if the address still remembers that
  id; remove it, or give the resend a new one.
- AMQP fields the client neither sends nor exposes are lost: `content_encoding`, `creation_time`,
  `user_id`, `absolute_expiry_time`, `group_sequence`, `reply_to_group_id` and delivery annotations.

## Queues and topics

By default an address is a **queue** (`routing="queue"`, anycast): messages sent before any consumer
exists are kept, and the consumers of one address share its messages, each message going to one of them.

With `routing="topic"` (multicast) each subscription gets every message, but the broker keeps a queue
for a subscription only while it is attached: messages published while the client is disconnected or
failing over are not delivered to it.

Routing matters most when Artemis creates the address on first use: without it, Artemis' default would
make every new address a topic.

## Messages from a lost connection

When a connection drops, messages that arrived over it but have not been handed to your code are
discarded: they can no longer be settled, and the broker redelivers them. Settling a message you did get
from a connection that has since dropped raises `DeliveryLost`.
