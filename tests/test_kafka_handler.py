from __future__ import annotations

import base64
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any, cast

import pytest

from framework.handlers.utils import kafka_handler


def make_dummy_message(offset: int, value: Any = None, **overrides: Any) -> Any:
    message_data: dict[str, Any] = {
        "offset": offset,
        "value": b'{"offset": 1}' if value is None else value,
        "topic": "topic",
        "partition": 0,
        "timestamp": 1000,
        "timestamp_type": 1,
        "key": None,
        "headers": [],
    }
    message_data.update(overrides)
    if message_data["headers"] is None:
        message_data["headers"] = []
    return SimpleNamespace(**message_data)


class DummyConsumer:
    def __init__(self, messages: list[Any]) -> None:
        self._messages = messages
        self.assigned: list[Any] = []
        self.seek_calls: list[Any] = []

    def assign(self, partitions: list[Any]) -> None:
        self.assigned = partitions

    def seek(self, partition: Any, offset: int) -> None:
        self.seek_calls.append((partition, offset))

    def __iter__(self) -> Iterator[Any]:
        return iter(self._messages)


class DummyProducer:
    def __init__(self) -> None:
        self.sent: list[Any] = []
        self.flushed = False

    def send(self, topic: str, key: bytes, value: Any) -> str:
        self.sent.append((topic, key, value))
        return "sent"

    def flush(self) -> str:
        self.flushed = True
        return "flushed"


def _patch_consumer(
    monkeypatch: pytest.MonkeyPatch,
    messages: list[Any],
    calls: list[tuple[Any, dict[str, Any]]] | None = None,
) -> DummyConsumer:
    consumer = DummyConsumer(messages)

    def fake_consumer(*args: Any, **kwargs: Any) -> DummyConsumer:
        if calls is not None:
            calls.append((args, kwargs))
        return consumer

    monkeypatch.setattr(kafka_handler, "KafkaConsumer", fake_consumer)
    return consumer


def _init_consumer(handler: kafka_handler.KafkaHandler, **overrides: Any) -> None:
    kwargs: dict[str, Any] = {
        "topic": "t",
        "kafka_bootstrap_servers": "b",
        "kafka_ts_group_id": "g",
        "kafka_ts_offset_reset": "earliest",
        "kafka_ts_auto_commit": True,
        "polling_interval_secs": 0.0,
    }
    kwargs.update(overrides)
    handler.init_consumer(**kwargs)


def test_kafka_handler_assign_and_seek_stops_at_end_and_populates_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    consumer = _patch_consumer(
        monkeypatch,
        [
            make_dummy_message(1, value=b'{"offset": 1}', topic="a", partition=0, key=b"key1", headers=[("h1", b"v1")]),
            make_dummy_message(2, value=b'{"offset": 2}', topic="a", partition=0),
            make_dummy_message(3, value=b'{"offset": 3}', topic="a", partition=0),
        ],
    )

    results = list(kafka_handler.KafkaHandler().assign_and_seek(start=1, end=2, topic="t", kafka_bootstrap_servers="b"))

    assert consumer.seek_calls[0][1] == 1
    assert [msg["metadata"]["offset"] for msg in results] == [1, 2]
    assert results[0]["data"] == {"offset": 1}
    assert results[0]["error"] is None
    assert results[0]["metadata"]["topic"] == "a"
    assert results[0]["metadata"]["subscription_topic"] == "t"
    assert results[0]["metadata"]["partition"] == 0
    assert results[0]["metadata"]["payload_format"] == "json"
    assert results[0]["metadata"]["key_text"] == "key1"
    assert results[0]["metadata"]["key_bytes_b64"] == base64.b64encode(b"key1").decode("ascii")
    assert results[0]["metadata"]["headers"] == [
        {"key": "h1", "value_text": "v1", "value_bytes_b64": base64.b64encode(b"v1").decode("ascii")}
    ]


def test_kafka_handler_assign_and_seek_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_consumer(monkeypatch, [])
    assert not list(
        kafka_handler.KafkaHandler().assign_and_seek(start=1, end=2, topic="t", kafka_bootstrap_servers="b")
    )


def test_kafka_handler_assign_and_seek_handles_parse_errors_and_binary_fields(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _patch_consumer(
        monkeypatch,
        [
            make_dummy_message(1, value=b"not-json", topic="raw-topic", key=b"\xff", headers=[("h", b"\xff")]),
            make_dummy_message(2, value=b"\x80", topic="raw-topic", key=b""),
        ],
    )

    with caplog.at_level("WARNING"):
        results = list(
            kafka_handler.KafkaHandler().assign_and_seek(start=1, end=2, topic="t", kafka_bootstrap_servers="b")
        )

    assert len(results) == 2
    bad_json, bad_utf8 = results
    assert bad_json["data"] == b"not-json"
    assert bad_json["error"] is not None and bad_json["error"]["type"] == "json_decode_error"
    assert bad_json["metadata"]["payload_format"] == "raw_bytes"
    assert bad_json["metadata"]["key_text"] is None
    assert bad_json["metadata"]["key_bytes_b64"] == base64.b64encode(b"\xff").decode("ascii")
    assert bad_json["metadata"]["headers"] == [
        {"key": "h", "value_text": None, "value_bytes_b64": base64.b64encode(b"\xff").decode("ascii")}
    ]

    assert bad_utf8["data"] == b"\x80"
    assert bad_utf8["error"] is not None and bad_utf8["error"]["type"] == "unicode_decode_error"
    assert bad_utf8["metadata"]["payload_format"] == "raw_bytes"
    assert bad_utf8["metadata"]["key_text"] == ""
    assert bad_utf8["metadata"]["key_bytes_b64"] == ""
    assert "json_decode_error" in caplog.text
    assert "unicode_decode_error" in caplog.text


def test_kafka_handler_normalizes_payload_key_and_header_variants(monkeypatch: pytest.MonkeyPatch) -> None:
    non_list_headers = make_dummy_message(1, value=bytearray(b'{"n": 1}'), key=bytearray(b"k"))
    non_list_headers.headers = cast(Any, ("not", "a", "list"))

    mixed_headers = make_dummy_message(2, value='"txt"')
    mixed_headers.key = cast(Any, "s-key")
    mixed_headers.headers = cast(Any, [("h1", None), ("bad",), "bad"])

    int_payload = make_dummy_message(3, value=123)

    _patch_consumer(monkeypatch, [non_list_headers, mixed_headers, int_payload])
    results = list(kafka_handler.KafkaHandler().assign_and_seek(start=1, end=3, topic="t", kafka_bootstrap_servers="b"))

    assert results[0]["data"] == {"n": 1}
    assert results[0]["metadata"]["key_text"] == "k"
    assert results[0]["metadata"]["headers"] == []

    assert results[1]["data"] == "txt"
    assert results[1]["metadata"]["key_text"] == "s-key"
    assert results[1]["metadata"]["headers"] == [{"key": "h1", "value_text": None, "value_bytes_b64": None}]

    assert results[2]["data"] == 123
    assert kafka_handler.KafkaHandler._normalize_payload(None) == b""  # pylint: disable=protected-access


def test_kafka_handler_produce_and_flush(monkeypatch: pytest.MonkeyPatch) -> None:
    producer = DummyProducer()
    monkeypatch.setattr(kafka_handler, "KafkaProducer", lambda *_a, **_kw: producer)

    handler = kafka_handler.KafkaHandler()
    handler.init_producer(topic_name="t", bootstrap_servers="b")
    result = handler.produce("k", {"v": 1})
    handler.flush()

    assert result == "sent"
    assert producer.flushed is True
    assert producer.sent == [("t", b"k", {"v": 1})]


def test_kafka_handler_consume_loop_reuses_consumer_logs_errors_and_sleeps(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    calls: list[tuple[Any, dict[str, Any]]] = []
    _patch_consumer(
        monkeypatch,
        [
            make_dummy_message(1, value=b'{"offset": 1}', topic="loop-topic"),
            make_dummy_message(2, value=b"not-json", topic="loop-topic"),
        ],
        calls=calls,
    )

    handler = kafka_handler.KafkaHandler()
    _init_consumer(handler)

    def stop_on_sleep(_seconds: float) -> None:
        raise RuntimeError("stop")

    monkeypatch.setattr(kafka_handler.time, "sleep", stop_on_sleep)

    gen = handler.consume()
    with caplog.at_level("WARNING"):
        first = next(gen)
        second = next(gen)

    assert len(calls) == 1
    assert first["data"] == {"offset": 1}
    assert first["error"] is None
    assert first["metadata"]["topic"] == "loop-topic"
    assert second["data"] == b"not-json"
    assert second["error"] is not None and second["error"]["type"] == "json_decode_error"
    assert "json_decode_error" in caplog.text

    with pytest.raises(RuntimeError, match="stop"):
        next(gen)


@pytest.mark.parametrize("action", ["consume", "produce", "flush"])
def test_kafka_handler_requires_initialization(action: str) -> None:
    handler = kafka_handler.KafkaHandler()
    with pytest.raises(RuntimeError, match="not initialized"):
        if action == "consume":
            next(handler.consume())
        elif action == "produce":
            handler.produce("k", {"v": 1})
        else:
            handler.flush()


@pytest.mark.parametrize(
    ("overrides", "expected_records", "expected_interval"),
    [
        ({}, kafka_handler.MAX_POLL_RECORDS, kafka_handler.MAX_POLL_INTERVAL_MS),
        ({"max_poll_records": 7, "max_poll_interval_ms": 123_000}, 7, 123_000),
    ],
)
def test_kafka_handler_init_consumer_poll_bounds(
    monkeypatch: pytest.MonkeyPatch,
    overrides: dict[str, Any],
    expected_records: int,
    expected_interval: int,
) -> None:
    """Keep a full batch within max_poll_interval_ms without a rebalance eviction."""
    calls: list[tuple[Any, dict[str, Any]]] = []
    _patch_consumer(monkeypatch, [], calls=calls)

    _init_consumer(kafka_handler.KafkaHandler(), **overrides)

    captured = calls[0][1]
    assert captured["max_poll_records"] == expected_records
    assert captured["max_poll_interval_ms"] == expected_interval
    if not overrides:
        # kafka-python defaults leave ~600ms/record before poll timeout; stay clear
        assert captured["max_poll_records"] < 500
        assert captured["max_poll_interval_ms"] >= 300_000


def _record_client_kwargs(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []

    def fake_consumer(*_args: Any, **kwargs: Any) -> DummyConsumer:
        calls.append(kwargs)
        return DummyConsumer([])

    def fake_producer(**kwargs: Any) -> DummyProducer:
        calls.append(kwargs)
        return DummyProducer()

    monkeypatch.setattr(kafka_handler, "KafkaConsumer", fake_consumer)
    monkeypatch.setattr(kafka_handler, "KafkaProducer", fake_producer)
    return calls


def test_kafka_subclass_without_super_keeps_plaintext(monkeypatch: pytest.MonkeyPatch) -> None:
    class CustomKafkaHandler(kafka_handler.KafkaHandler):
        def __init__(self) -> None:  # pylint: disable=super-init-not-called
            self.custom = True

    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    calls = _record_client_kwargs(monkeypatch)

    CustomKafkaHandler().init_producer("topic", "broker:9092")

    assert len(calls) == 1
    assert "security_protocol" not in calls[0]
    assert "sasl_plain_password" not in calls[0]


@pytest.mark.parametrize("mechanism", ["PLAIN", "SCRAM-SHA-256"])
def test_kafka_handler_uses_sasl_ssl_for_opted_in_clients(
    monkeypatch: pytest.MonkeyPatch,
    mechanism: str,
) -> None:
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SASL_MECHANISM", mechanism)
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "test-user")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "test-secret")
    monkeypatch.setenv("KAFKA_SSL_CAFILE", "/tmp/test-ca.pem")
    calls = _record_client_kwargs(monkeypatch)
    handler = kafka_handler.PlatformKafkaHandler()
    handler.init_consumer("topic", "broker:9094", "group", "latest", True, 1.0)
    list(handler.assign_and_seek(0, 0, "topic", "broker:9094"))
    handler.init_producer("topic", "broker:9094")

    assert len(calls) == 3
    for call in calls:
        assert call["security_protocol"] == "SASL_SSL"
        assert call["sasl_mechanism"] == mechanism
        assert call["sasl_plain_username"] == "test-user"
        assert call["sasl_plain_password"] == "test-secret"
        assert call["ssl_cafile"] == "/tmp/test-ca.pem"
        assert call["ssl_check_hostname"] is True


@pytest.mark.parametrize(
    ("environment", "message"),
    [
        ({}, "require KAFKA_SECURITY_PROTOCOL=SASL_SSL"),
        ({"KAFKA_SECURITY_PROTOCOL": "PLAINTEXT"}, "require KAFKA_SECURITY_PROTOCOL=SASL_SSL"),
        ({"KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT"}, "require KAFKA_SECURITY_PROTOCOL=SASL_SSL"),
        ({"KAFKA_SECURITY_PROTOCOL": "SASL_SSL"}, "requires KAFKA_SASL_USERNAME"),
        (
            {"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_USERNAME": "u", "KAFKA_SASL_PASSWORD": "p"},
            "requires KAFKA_SASL_USERNAME",
        ),
        ({"KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "GSSAPI"}, "Unsupported"),
    ],
)
def test_kafka_handler_rejects_insecure_or_incomplete_security_settings(
    monkeypatch: pytest.MonkeyPatch,
    environment: dict[str, str],
    message: str,
) -> None:
    for key in (
        "KAFKA_SECURITY_PROTOCOL",
        "KAFKA_SASL_MECHANISM",
        "KAFKA_SASL_USERNAME",
        "KAFKA_SASL_PASSWORD",
        "KAFKA_SSL_CAFILE",
    ):
        monkeypatch.delenv(key, raising=False)
    for key, value in environment.items():
        monkeypatch.setenv(key, value)

    with pytest.raises(ValueError, match=message):
        kafka_handler.PlatformKafkaHandler().init_producer("topic", "broker:9094")


def test_kafka_handler_does_not_send_platform_credentials_to_untrusted_broker(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "platform-user")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "platform-secret")
    monkeypatch.setenv("KAFKA_SSL_CAFILE", "/tmp/platform-ca.pem")
    calls = _record_client_kwargs(monkeypatch)
    handler = kafka_handler.KafkaHandler()
    handler.init_consumer("external-topic", "tenant-selected-host:9092", "group", "latest", True, 1.0)
    list(handler.assign_and_seek(0, 0, "external-topic", "kafka1.platform:9094"))
    handler.init_producer("external-topic", "tenant-selected-host:9092")

    assert len(calls) == 3
    for call in calls:
        assert "security_protocol" not in call
        assert "sasl_plain_username" not in call
        assert "sasl_plain_password" not in call
