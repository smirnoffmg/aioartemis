from typing import Any

from proton import UNDESCRIBED, Array, Data, Described, Message, symbol, ulong

from aioartemis._engine import message_fields, owned


def decoded(**fields: Any) -> Message:
    message = Message()
    message.decode(Message(**fields).encode())
    return message


def test_binary_values_are_copied_out_of_proton_buffers() -> None:
    message = decoded(body={"k": b"v", "l": [b"x"]}, properties={"p": b"bin"}, id=b"id")

    assert owned(message.body) == {"k": b"v", "l": [b"x"]}
    assert type(owned(message.body)["k"]) is bytes
    assert type(owned(message.body)["l"][0]) is bytes
    assert type(owned(message.properties)["p"]) is bytes
    assert type(owned(message.id)) is bytes


def test_binary_body_is_copied() -> None:
    message = decoded(body=b"raw")
    body = owned(message.body)
    assert type(body) is bytes
    assert body == b"raw"


def test_other_values_pass_through() -> None:
    assert owned(decoded(body={"n": 1, "s": "x"}).body) == {"n": 1, "s": "x"}


def test_header_and_property_fields_are_read() -> None:
    message = decoded(
        body="b",
        correlation_id=b"corr",
        reply_to="replies",
        subject="order.created",
        content_type="application/json",
        group_id="customer-7",
        priority=7,
        ttl=60,
        durable=True,
        annotations={"x-opt-ORIG-ADDRESS": "orders"},
    )

    fields = message_fields(message)

    assert fields["correlation_id"] == b"corr"
    assert type(fields["correlation_id"]) is bytes
    assert fields["reply_to"] == "replies"
    assert fields["subject"] == "order.created"
    assert fields["content_type"] == "application/json"
    assert fields["group_id"] == "customer-7"
    assert fields["priority"] == 7
    assert fields["ttl"] == 60
    assert fields["durable"] is True
    assert fields["annotations"] == {"x-opt-ORIG-ADDRESS": "orders"}


def test_absent_fields_are_none() -> None:
    fields = message_fields(decoded(body="b"))

    # proton reports a missing content type as the symbol "None"
    assert fields["content_type"] is None
    assert fields["correlation_id"] is None
    assert fields["reply_to"] is None
    assert fields["subject"] is None
    assert fields["group_id"] is None
    assert fields["annotations"] == {}
    assert fields["priority"] == 4, "the AMQP default"
    assert fields["ttl"] is None, "proton reports no ttl as inf"
    assert fields["durable"] is False


def test_ulong_annotation_key_stays_a_number() -> None:
    fields = message_fields(decoded(body="b", annotations={ulong(3): "reserved", "x-opt-a": 1}))
    assert fields["annotations"] == {3: "reserved", "x-opt-a": 1}
    assert type(next(iter(fields["annotations"]))) is int


def test_binary_values_inside_arrays_and_described_values_are_copied() -> None:
    undescribed: Any = UNDESCRIBED  # proton's annotations do not admit its own constant
    message = decoded(
        body=[
            Array(undescribed, Data.BINARY, b"aa", b"bb"),
            Described(symbol("x"), [b"in-described"]),
        ]
    )
    array, described = owned(message.body)

    assert type(array) is Array
    assert list(array.elements) == [b"aa", b"bb"]
    assert all(type(e) is bytes for e in array.elements)
    assert type(described) is Described
    assert described.descriptor == symbol("x")
    assert isinstance(described.value, list)
    assert described.value == [b"in-described"]
    assert type(described.value[0]) is bytes
