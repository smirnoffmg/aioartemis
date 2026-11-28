# Errors

Every exception the library defines derives from `ArtemisError`. The ones a later retry can cure also
derive from `RetryableError`: catch that to retry, and leave the rest alone. A few failures use built-in
exceptions instead, so `except ArtemisError` does not catch them; they are listed at the end.

## Library errors

| Exception | Raised by | Means | What to do |
| --- | --- | --- | --- |
| `SendOutcomeUnknown` (retryable) | `send` | The message was handed to the broker, and the broker did not answer: the broker detached the address's link, the client closed, or the send's `timeout` passed. The message may or may not have arrived. | Retry with `message_id=error.message_id`; consumers deduplicate by it. Artemis does not, unless the message also carries `_AMQ_DUPL_ID`; see [Deduplicating](guarantees.md#deduplicating). After a timeout the broker may still take the original, so retry after a delay. |
| `ConnectionLost` (a `SendOutcomeUnknown`) | `send` | The connection dropped after the message was handed to the broker and before it answered. | As for `SendOutcomeUnknown`. Unless the client is closing, it reconnects by itself, and the retry goes out over the new connection, possibly to another node. |
| `SendTimedOut` (retryable) | `send` | The send's `timeout` (the client's `send_timeout`, 30 s by default) passed while the message waited to be handed to the broker, usually because no node is reachable. Nothing was sent. | Send it again later, or shed the load. |
| `SendRejected` | `send` | The broker refused the message; the reason is in the error text. | Fix the cause; resending unchanged fails again. |
| `SendReleased` (retryable) | `send` | The broker did not take the message. | Safe to send again. |
| `LinkRefused` | `send`, `subscribe`, `Subscription.get` | The broker refused or detached the link for the address, e.g. it does not exist or access is denied. | For `send`: the next call tries a new link. A subscription is not re-attached: subscribe again once the cause is fixed. |
| `DeliveryLost` | `accept`, `nack`, `release`, `reject` | The message was already settled, or the connection or subscription it came over is gone. | Nothing: the broker redelivers it. Catch it in a consumer loop, or it ends the subscription. |
| `SendBacklogFull` (retryable) | `send` | `max_pending_sends` sends are already waiting for the broker, usually because no node is reachable. Nothing was sent. | Send it again later, or shed the load. |
| `AuthenticationFailed` | `async with Client(...)`; after a login, any call and subscriptions | The credentials were refused before the client ever logged in, or after it by every node, and kept being refused for `auth_retry_window` if one is set. | Fix the credentials; the client cannot be used. |
| `ClientClosed` | any call after `aclose`; sends not yet handed to the broker and subscriptions when the client closes; `async with Client(...)` after or interrupted by `aclose` | The client is closed. Such sends were not sent. | Use a new client. |
| `EngineFailed` | any call | The engine thread died of an unexpected error, logged on the `aioartemis` logger. | Use a new client and report the bug. |

## Built-in exceptions

| Exception | Raised by | Means |
| --- | --- | --- |
| `TimeoutError` | `async with Client(...)` | No node could be reached within `connect_timeout`; the message includes the last error. |
| `TypeError` | `send` | AMQP cannot encode the message, or an id is not a `str`, `bytes`, `UUID` or `int`. |
| `ValueError` | `Client(...)`, `send`, `subscribe` | An argument is out of range: `urls` is empty, a timing setting is not a positive finite number of seconds, `prefetch` is not an integer from 1 to 2**31 − 1, ... The message names it. |
| `RuntimeError` | `async with Client(...)`, any call | The client was entered twice, or used before being entered. |
| `RuntimeError` | `Client(...)` | An `amqps://` URL was given, but python-qpid-proton was built without OpenSSL; see [Installation](index.md#installation). |

`Client.last_error` tells why the last connection attempt failed or the last connection dropped, also
while the client is reconnecting.
