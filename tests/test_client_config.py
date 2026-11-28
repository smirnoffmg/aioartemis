import math
from typing import Any

import proton
import pytest

from aioartemis import Client


def test_amqps_without_tls_support_fails_with_instructions(monkeypatch: pytest.MonkeyPatch) -> None:
    # python-qpid-proton silently builds without TLS when the OpenSSL headers are
    # missing; amqps:// would then only fail later, on the engine thread.
    monkeypatch.setattr(proton.SSL, "present", staticmethod(lambda: False))
    with pytest.raises(RuntimeError, match="built without OpenSSL"):
        Client(["amqp://a:5672", "amqps://b:5671"])


def test_plain_amqp_does_not_need_tls_support(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(proton.SSL, "present", staticmethod(lambda: False))
    Client(["amqp://a:5672"])


@pytest.mark.parametrize(
    ("name", "setting"),
    [
        ("heartbeat", {"heartbeat": -1.0}),
        ("heartbeat", {"heartbeat": 4294967.296}),
        ("connect_timeout", {"connect_timeout": 0}),
        ("open_timeout", {"open_timeout": math.nan}),
        ("close_timeout", {"close_timeout": -1}),
        ("reconnect_base", {"reconnect_base": 0}),
        ("reconnect_max", {"reconnect_base": 1.0, "reconnect_max": 0.5}),
        ("auth_retry_window", {"auth_retry_window": -1}),
        ("max_pending_sends", {"max_pending_sends": True}),
        ("send_timeout", {"send_timeout": 0}),
        ("send_timeout", {"send_timeout": True}),
    ],
)
def test_setting_the_engine_cannot_work_with_is_refused(name: str, setting: dict[str, Any]) -> None:
    # Each of these used to kill the proton thread (EngineFailed) or reconnect in a
    # tight loop; none may get as far as the engine.
    with pytest.raises(ValueError, match=name):
        Client(["amqp://a:5672"], **setting)


@pytest.mark.parametrize(
    "setting",
    # heartbeat=0 and None worked before the checks and must keep working.
    [{"heartbeat": None}, {"heartbeat": 0}, {"close_timeout": 0}],
)
def test_boundary_settings_are_accepted(setting: dict[str, Any]) -> None:
    Client(["amqp://a:5672"], **setting)


# 1.5 and 2**31 reached proton's link.flow and killed the engine thread.
@pytest.mark.parametrize("prefetch", [True, 1.5, 2**31])
async def test_prefetch_the_link_cannot_carry_is_refused(prefetch: Any) -> None:
    with pytest.raises(ValueError, match="prefetch"):
        async with Client(["amqp://a:5672"]).subscribe("q", prefetch=prefetch):
            pass
