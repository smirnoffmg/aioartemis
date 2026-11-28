from aioartemis import (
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


def test_only_errors_a_retry_can_cure_are_retryable() -> None:
    # The Litestar plugin and users' retry loops classify errors by this base.
    retryable = {SendOutcomeUnknown, ConnectionLost, SendReleased, SendBacklogFull, SendTimedOut}
    permanent = {SendRejected, LinkRefused, DeliveryLost, AuthenticationFailed, EngineFailed, ClientClosed}

    assert all(issubclass(error, RetryableError) for error in retryable)
    assert not any(issubclass(error, RetryableError) for error in permanent)
    assert issubclass(ConnectionLost, SendOutcomeUnknown), "catching the base must cover a dropped connection"
