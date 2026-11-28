"""asyncio AMQP 1.0 client for ActiveMQ Artemis with failover across nodes."""

from .client import Client, IncomingMessage, Subscription
from .errors import (
    ArtemisError,
    AuthenticationFailed,
    ClientClosed,
    ConnectionLost,
    DeliveryLost,
    EngineFailed,
    LinkRefused,
    RetryableError,
    SendBacklogFull,
    SendOutcomeUnknown,
    SendRejected,
    SendReleased,
    SendTimedOut,
)

__version__ = "0.4.1"

__all__ = [
    "ArtemisError",
    "AuthenticationFailed",
    "Client",
    "ClientClosed",
    "ConnectionLost",
    "DeliveryLost",
    "EngineFailed",
    "IncomingMessage",
    "LinkRefused",
    "RetryableError",
    "SendBacklogFull",
    "SendOutcomeUnknown",
    "SendRejected",
    "SendReleased",
    "SendTimedOut",
    "Subscription",
    "__version__",
]
