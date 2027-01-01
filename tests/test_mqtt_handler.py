from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any, cast

import pytest

from framework.handlers.utils import mqtt_handler


def make_dummy_message(payload: Any, **overrides: Any) -> Any:
    message_data: dict[str, Any] = {
        "payload": payload,
        "topic": "topic",
        "qos": 0,
        "retain": False,
        "mid": 1,
        "dup": False,
    }
    message_data.update(overrides)
    return SimpleNamespace(**message_data)


class DummyClient:
    def __init__(self, client_id: str = "") -> None:
        self.client_id = client_id
        self.connect_calls: list[tuple[str, int, int]] = []
        self.subscribe_calls: list[tuple[str, int]] = []
        self.reconnect_calls = 0
        self.disconnect_calls = 0
        self.loop_count = 0
        self.connect_result: int = mqtt_handler.mqtt.MQTT_ERR_SUCCESS
        self.reconnect_result: int = mqtt_handler.mqtt.MQTT_ERR_SUCCESS
        self.subscribe_result: int = mqtt_handler.mqtt.MQTT_ERR_SUCCESS
        self.username_pw: tuple[str | None, str | None] | None = None
        self.logger: Any = None
        self.max_queued_messages: int | None = None
        self.events: list[tuple[str, Any]] = []
        self.on_connect: Any = None
        self.on_disconnect: Any = None
        self.on_message: Any = None

    def enable_logger(self, logger: Any = None) -> None:
        self.logger = logger

    def username_pw_set(self, username: str | None, password: str | None = None) -> None:
        self.username_pw = (username, password)

    def reconnect_delay_set(self, min_delay: int = 1, max_delay: int = 120) -> None:
        _ = (min_delay, max_delay)

    def max_queued_messages_set(self, max_queued_messages: int) -> None:
        self.max_queued_messages = max_queued_messages

    def connect(self, host: str, port: int = 1883, keepalive: int = 60) -> int:
        self.connect_calls.append((host, port, keepalive))
        return self.connect_result

    def reconnect(self) -> int:
        self.reconnect_calls += 1
        return self.reconnect_result

    def subscribe(self, topic: str, qos: int = 0) -> tuple[int, int]:
        self.subscribe_calls.append((topic, qos))
        return self.subscribe_result, len(self.subscribe_calls)

    def loop(self, timeout: float = 1.0) -> int:
        _ = timeout
        self.loop_count += 1
        if not self.events:
            raise KeyboardInterrupt()

        event_name, event_value = self.events.pop(0)
        if event_name == "connect":
            callback = self.on_connect
            if callable(callback):
                callback(self, None, SimpleNamespace(session_present=event_value), 0, None)
            return mqtt_handler.mqtt.MQTT_ERR_SUCCESS
        if event_name == "connect_error":
            callback = self.on_connect
            if callable(callback):
                callback(self, None, SimpleNamespace(session_present=False), event_value, None)
            return mqtt_handler.mqtt.MQTT_ERR_SUCCESS
        if event_name == "message":
            callback = self.on_message
            if callable(callback):
                callback(self, None, event_value)
            return mqtt_handler.mqtt.MQTT_ERR_SUCCESS
        if event_name == "disconnect":
            callback = self.on_disconnect
            if callable(callback):
                callback(self, None, None, event_value, None)
            return mqtt_handler.mqtt.MQTT_ERR_SUCCESS
        if event_name == "call":
            event_value()
            return mqtt_handler.mqtt.MQTT_ERR_SUCCESS
        if event_name == "loop_error":
            return cast(int, event_value)
        if event_name == "loop_exception":
            raise OSError(str(event_value))
        raise AssertionError(f"Unknown event: {event_name}")

    def disconnect(self, *_args: Any, **_kwargs: Any) -> int:
        self.disconnect_calls += 1
        return mqtt_handler.mqtt.MQTT_ERR_SUCCESS


def install_dummy_client(monkeypatch: pytest.MonkeyPatch, events: list[tuple[str, Any]]) -> DummyClient:
    client = DummyClient()
    client.events = list(events)

    def fake_client(*_args: Any, **kwargs: Any) -> DummyClient:
        if "client_id" in kwargs:
            client.client_id = kwargs["client_id"]
        return client

    monkeypatch.setattr(mqtt_handler.mqtt, "Client", fake_client)
    return client


def consumer_state(handler: mqtt_handler.MqttHandler) -> Any:
    return cast(Any, handler)._MqttHandler__consumer_state


def set_consumer_state(handler: mqtt_handler.MqttHandler, state: Any) -> None:
    cast(Any, handler)._MqttHandler__consumer_state = state


def record_retry_waits(handler: mqtt_handler.MqttHandler) -> list[float]:
    waits: list[float] = []
    state = consumer_state(handler)

    def record_wait(delay: float) -> bool:
        waits.append(delay)
        return False

    state.closed.wait = record_wait
    return waits


def test_mqtt_handler_consume_json_object(monkeypatch: pytest.MonkeyPatch) -> None:
    client = install_dummy_client(
        monkeypatch,
        [
            ("connect", False),
            ("message", make_dummy_message(b'{"k": 1}', topic="sensor/a", qos=1, retain=True, mid=12, dup=False)),
        ],
    )

    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")

    result = next(handler.consume())
    assert result["data"] == {"k": 1}
    assert result["error"] is None
    metadata = result["metadata"]
    assert metadata["topic"] == "sensor/a"
    assert metadata["subscription_topic"] == "t"
    assert metadata["host"] == "h"
    assert metadata["qos"] == 1
    assert metadata["retain"] is True
    assert metadata["mid"] == 12
    assert metadata["dup"] is False
    assert metadata["payload_size_bytes"] == len(b'{"k": 1}')
    assert metadata["payload_format"] == "json"
    assert isinstance(metadata["received_at_ms"], int)
    assert isinstance(metadata["received_at_iso"], str)
    assert client.connect_calls == [("h", 1883, 25)]
    assert client.subscribe_calls == [("t", 0)]
    assert client.username_pw == ("u", "p")
    assert client.client_id.startswith("dsdk-")


def test_mqtt_handler_consumer_asks_for_a_clean_session(monkeypatch: pytest.MonkeyPatch) -> None:
    """A kept session would stay on the broker, and be queued for, after this process is gone."""
    client = install_dummy_client(monkeypatch, [("connect", False), ("message", make_dummy_message(b"42"))])
    constructed: list[dict[str, Any]] = []

    def create_client(**kwargs: Any) -> DummyClient:
        constructed.append(kwargs)
        return client

    monkeypatch.setattr(mqtt_handler, "create_mqtt_client", create_client)
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")

    assert next(handler.consume())["data"] == 42
    assert constructed[0]["clean_session"] is True


def test_mqtt_handler_consumer_uses_verified_tls_and_custom_ca(monkeypatch: pytest.MonkeyPatch) -> None:
    client = install_dummy_client(monkeypatch, [("connect", False), ("message", make_dummy_message(b"42"))])
    constructed: list[dict[str, Any]] = []

    def create_client(**kwargs: Any) -> DummyClient:
        constructed.append(kwargs)
        return client

    monkeypatch.setattr(mqtt_handler, "create_mqtt_client", create_client)
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer(
        "topic",
        "emqx-listeners.platform.svc.cluster.local",
        "user",
        "password",
        port=8883,
        tls=True,
        ca_file="/etc/mqtt/tls/ca.crt",
    )

    assert next(handler.consume())["data"] == 42
    assert constructed[0]["tls"] is True
    assert constructed[0]["ca_file"] == "/etc/mqtt/tls/ca.crt"
    assert client.connect_calls == [("emqx-listeners.platform.svc.cluster.local", 8883, 25)]


@pytest.mark.parametrize(
    ("kwargs", "exc_type", "match"),
    [
        ({"ca_file": "/ca.crt"}, ValueError, "CA file requires TLS"),
        ({"tls": cast(Any, "false")}, TypeError, "TLS flag must be a boolean"),
        ({"port": 0}, ValueError, "port must be an integer"),
        ({"port": 65536}, ValueError, "port must be an integer"),
        ({"port": cast(Any, "not-a-port")}, ValueError, "port must be an integer"),
        ({"port": True}, ValueError, "port must be an integer"),
    ],
)
def test_mqtt_handler_rejects_invalid_transport_and_preserves_existing_consumer(
    kwargs: dict[str, Any],
    exc_type: type[Exception],
    match: str,
) -> None:
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("active", "host", "user", "password")
    existing_state = consumer_state(handler)

    with pytest.raises(exc_type, match=match):
        handler.init_consumer("topic", "host", "user", "password", **kwargs)

    assert consumer_state(handler) is existing_state
    assert not existing_state.closed.is_set()


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (b'"raw-value"', ("raw-value", None, "json")),
        (bytearray(b'{"a": 1}'), ({"a": 1}, None, "json")),
        (99, (99, None, "json")),
        (None, (b"", "json_decode_error", "raw_bytes")),
        (b"plain-text", (b"plain-text", "json_decode_error", "raw_bytes")),
        (b"\xff\xfe\xfd", (b"\xff\xfe\xfd", "unicode_decode_error", "raw_bytes")),
    ],
)
def test_mqtt_handler_consume_payload_normalization_and_parse_errors(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    payload: Any,
    expected: tuple[Any, str | None, str],
) -> None:
    expected_data, expected_error, expected_format = expected
    install_dummy_client(monkeypatch, [("connect", False), ("message", make_dummy_message(payload, topic="sensor/b"))])

    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")

    gen = handler.consume()
    with caplog.at_level("WARNING"):
        result = next(gen)

    assert result["data"] == expected_data
    assert result["metadata"]["payload_format"] == expected_format
    if expected_error is None:
        assert result["error"] is None
    else:
        assert result["error"] is not None
        assert result["error"]["type"] == expected_error
        assert expected_error in caplog.text

    with pytest.raises(KeyboardInterrupt):
        next(gen)


def test_mqtt_handler_reuses_client_and_subscribes_once_across_messages_and_generators(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = install_dummy_client(
        monkeypatch,
        [
            ("connect", False),
            ("message", make_dummy_message(b'{"k": 1}', topic="sensor/1")),
            ("message", make_dummy_message(b'{"k": 2}', topic="sensor/2")),
            ("message", make_dummy_message(b'{"k": 3}', topic="sensor/3")),
        ],
    )

    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")

    gen = handler.consume()
    assert next(gen)["data"] == {"k": 1}
    assert next(gen)["data"] == {"k": 2}
    # A new consume() generator reuses the same connected client.
    assert next(handler.consume())["data"] == {"k": 3}
    assert client.connect_calls == [("h", 1883, 25)]
    assert client.subscribe_calls == [("t", 0)]
    assert client.reconnect_calls == 0


def test_mqtt_handler_consume_resubscribes_on_resumed_session(monkeypatch: pytest.MonkeyPatch) -> None:
    """A resumed session is no proof the subscription survived: subscribe anyway."""
    client = install_dummy_client(
        monkeypatch,
        [("connect", True), ("message", make_dummy_message(b'{"k": 3}', topic="sensor/resume"))],
    )

    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")

    assert next(handler.consume())["data"] == {"k": 3}
    assert client.subscribe_calls == [("t", 0)]


def test_mqtt_handler_consume_reconnect_resubscribes_even_when_session_resumed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression for the 18 Oct 2026 outage: a connection that dropped between CONNACK and SUBACK left a
    persistent session with no subscriptions on the broker; the reconnect saw session_present=True and never
    subscribed, so the worker stayed connected but received nothing. Every connect must subscribe."""
    client = install_dummy_client(
        monkeypatch,
        [
            ("connect", False),
            ("disconnect", 1),
            ("connect", True),
            ("message", make_dummy_message(b'{"k": 4}', topic="sensor/reconnect")),
        ],
    )

    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")

    assert next(handler.consume())["data"] == {"k": 4}
    assert client.subscribe_calls == [("t", 0), ("t", 0)]
    assert client.reconnect_calls == 1


def test_mqtt_handler_produce_logs_error_and_flush_is_noop(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    monkeypatch.setattr(mqtt_handler.publish, "single", lambda *a, **kw: calls.append((a, kw)))

    handler = mqtt_handler.MqttHandler()
    handler.flush()
    handler.init_producer("t", "h", "u", "p")
    handler.produce({"k": 1})

    assert calls == [
        (
            ("t",),
            {
                "payload": json.dumps({"k": 1}),
                "qos": 1,
                "hostname": "h",
                "auth": {"username": "u", "password": "p"},
                "tls": None,
                "client_id": "",
            },
        )
    ]

    def raise_single(*_args: Any, **_kwargs: Any) -> None:
        raise RuntimeError("publish fail")

    monkeypatch.setattr(mqtt_handler.publish, "single", raise_single)
    with caplog.at_level("ERROR"):
        handler.produce({"k": 2})
    assert "publish fail" in caplog.text


def test_mqtt_handler_requires_init() -> None:
    handler = mqtt_handler.MqttHandler()
    with pytest.raises(RuntimeError, match="not initialized"):
        next(handler.consume())
    with pytest.raises(RuntimeError, match="not initialized"):
        handler.produce({"k": 1})


def test_mqtt_handler_close_consumer_disconnects_client(monkeypatch: pytest.MonkeyPatch) -> None:
    client = install_dummy_client(monkeypatch, [("connect", False)])

    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")
    with pytest.raises(KeyboardInterrupt):
        next(handler.consume())

    handler.close_consumer()
    assert client.disconnect_calls == 1
    assert consumer_state(handler) is None


def test_mqtt_handler_callbacks_without_state_are_noops() -> None:
    handler = mqtt_handler.MqttHandler()
    client = cast(Any, DummyClient())
    handler._on_connect(client, None, cast(Any, SimpleNamespace(session_present=False)), 0, None)
    handler._on_disconnect(client, None, None, 0, None)
    handler._on_message(client, None, make_dummy_message(b"ignored"))


@pytest.mark.parametrize(
    ("init_topic", "reason_code", "subscribe_rc", "expected_error"),
    [
        (False, 5, mqtt_handler.mqtt.MQTT_ERR_SUCCESS, "failed: 5"),
        (False, 0, mqtt_handler.mqtt.MQTT_ERR_SUCCESS, "topic not configured"),
        (True, 0, 7, "subscribe failed"),
    ],
)
def test_mqtt_handler_on_connect_error_conditions(
    init_topic: bool,
    reason_code: int,
    subscribe_rc: int,
    expected_error: str,
) -> None:
    handler = mqtt_handler.MqttHandler()
    client = DummyClient()
    if init_topic:
        handler.init_consumer("t", "h", "u", "p")
        consumer_state(handler).client = client
    else:
        set_consumer_state(handler, mqtt_handler._MqttConsumerState(client_id="client-id", client=cast(Any, client)))

    client.subscribe_result = subscribe_rc
    handler._on_connect(cast(Any, client), None, cast(Any, SimpleNamespace(session_present=False)), reason_code, None)

    state = consumer_state(handler)
    assert state.connected is False
    assert state.connect_error is not None
    assert expected_error in str(state.connect_error)


@pytest.mark.parametrize("reason_code", [0, None])
def test_mqtt_handler_on_disconnect_handles_clean_disconnect(reason_code: int | None) -> None:
    handler = mqtt_handler.MqttHandler()
    client = cast(Any, DummyClient())
    set_consumer_state(handler, mqtt_handler._MqttConsumerState(client_id="client-id", client=client, connected=True))

    handler._on_disconnect(client, None, None, reason_code, None)
    assert consumer_state(handler).connected is False
