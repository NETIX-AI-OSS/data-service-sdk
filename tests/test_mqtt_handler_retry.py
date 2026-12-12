from __future__ import annotations

# pylint: disable=protected-access
from collections.abc import Callable
from typing import Any, cast

import pytest
from test_mqtt_handler import (
    DummyClient,
    consumer_state,
    install_dummy_client,
    make_dummy_message,
    record_retry_waits,
    set_consumer_state,
)

from framework.handlers.utils import mqtt_handler


def _make_flaky(outcomes: list[int | Exception], fallback: Callable[..., int]) -> Callable[..., int]:
    pending = iter(outcomes)

    def wrapped(*args: Any, **kwargs: Any) -> int:
        outcome = next(pending, None)
        if isinstance(outcome, Exception):
            raise outcome
        if outcome is not None:
            return outcome
        return fallback(*args, **kwargs)

    return wrapped


def test_mqtt_handler_ensure_consumer_client_connect_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MQTT_GIVE_UP_SECS", "0")
    client = install_dummy_client(monkeypatch, [])
    client.connect_result = 4

    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")

    with pytest.raises(RuntimeError, match="could not connect within 0s"):
        handler._ensure_consumer_client()
    assert client.connect_calls == [("h", 1883, 25)]


def test_mqtt_handler_zero_deadline_allows_immediate_handshake(monkeypatch: pytest.MonkeyPatch) -> None:
    client = install_dummy_client(monkeypatch, [("connect", False), ("message", make_dummy_message(b"42"))])
    monkeypatch.setenv("MQTT_GIVE_UP_SECS", "0")
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("topic", "host", "user", "pass")

    assert next(handler.consume())["data"] == 42
    assert client.connect_calls == [("host", 1883, 25)]


def test_mqtt_handler_finite_deadline_bounds_silent_initial_handshake(monkeypatch: pytest.MonkeyPatch) -> None:
    client = install_dummy_client(monkeypatch, [])
    polls: list[float] = []

    def silent_loop(timeout: float = 1.0) -> int:
        polls.append(timeout)
        return mqtt_handler.mqtt.MQTT_ERR_SUCCESS

    client.loop = silent_loop  # type: ignore[method-assign]
    monkeypatch.setenv("MQTT_GIVE_UP_SECS", "0")
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("topic", "host", "user", "pass")

    with pytest.raises(RuntimeError, match="could not connect within 0s"):
        next(handler.consume())
    assert client.connect_calls == [("host", 1883, 25)]
    assert polls == [1.0]


@pytest.mark.parametrize(
    ("outcomes", "expected_waits"),
    [
        ([OSError("DNS unavailable"), OSError("DNS unavailable")], [1.0, 2.0]),
        ([mqtt_handler.mqtt.MQTT_ERR_NO_CONN], [1.0]),
    ],
)
def test_mqtt_handler_initial_connection_retries_transient_failures(
    monkeypatch: pytest.MonkeyPatch,
    outcomes: list[int | Exception],
    expected_waits: list[float],
) -> None:
    client = install_dummy_client(monkeypatch, [("connect", False), ("message", make_dummy_message(b"42"))])
    client.connect = _make_flaky(outcomes, client.connect)  # type: ignore[method-assign]
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("topic", "host", "user", "pass")
    waits = record_retry_waits(handler)

    assert next(handler.consume())["data"] == 42
    assert waits == expected_waits
    assert client.subscribe_calls == [("topic", 0)]


def test_mqtt_handler_retries_rejected_handshake_and_failed_subscription(monkeypatch: pytest.MonkeyPatch) -> None:
    client = install_dummy_client(
        monkeypatch,
        [("connect_error", 5), ("connect", False), ("connect", False), ("message", make_dummy_message(b"42"))],
    )
    subscribe = client.subscribe

    def flaky_subscribe(*args: Any, **kwargs: Any) -> tuple[int, int]:
        if not client.subscribe_calls:
            client.subscribe_calls.append((args[0], kwargs["qos"]))
            return mqtt_handler.mqtt.MQTT_ERR_NO_CONN, 0
        return subscribe(*args, **kwargs)

    client.subscribe = flaky_subscribe  # type: ignore[method-assign]
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("topic", "host", "user", "pass")
    waits = record_retry_waits(handler)

    assert next(handler.consume())["data"] == 42
    assert waits == [1.0, 2.0]
    assert len(client.connect_calls) == 3
    assert len(client.subscribe_calls) == 2


def test_mqtt_handler_close_stops_initial_connection_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    client = install_dummy_client(monkeypatch, [])
    client.connect_result = mqtt_handler.mqtt.MQTT_ERR_NO_CONN
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("topic", "host", "user", "pass")
    state = consumer_state(handler)

    def close_during_wait(_delay: float) -> bool:
        handler.close_consumer()
        return cast(bool, state.closed.is_set())

    state.closed.wait = close_during_wait

    with pytest.raises(RuntimeError, match="consumer closed"):
        next(handler.consume())
    assert client.connect_calls == [("host", 1883, 25)]
    assert client.disconnect_calls == 1


def test_mqtt_handler_close_during_initial_handshake_stops_consumer(monkeypatch: pytest.MonkeyPatch) -> None:
    client = install_dummy_client(monkeypatch, [])
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("topic", "host", "user", "pass")

    def close_on_loop(timeout: float = 1.0) -> int:
        _ = timeout
        handler.close_consumer()
        return int(mqtt_handler.mqtt.MQTT_ERR_SUCCESS)

    client.loop = close_on_loop  # type: ignore[method-assign]

    with pytest.raises(RuntimeError, match="consumer closed"):
        next(handler.consume())
    assert client.connect_calls == [("host", 1883, 25)]
    assert client.disconnect_calls == 1


def test_mqtt_handler_close_during_failed_connect_stops_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    client = install_dummy_client(monkeypatch, [])
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("topic", "host", "user", "pass")

    def fail_after_close(*_args: Any, **_kwargs: Any) -> int:
        handler.close_consumer()
        raise OSError("socket closed")

    client.connect = fail_after_close  # type: ignore[method-assign]

    with pytest.raises(RuntimeError, match="consumer closed"):
        next(handler.consume())
    assert client.disconnect_calls == 1


def test_mqtt_handler_closed_state_skips_connect_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    client = install_dummy_client(monkeypatch, [])
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("topic", "host", "user", "pass")
    consumer_state(handler).closed.set()

    with pytest.raises(RuntimeError, match="consumer closed"):
        next(handler.consume())
    assert not client.connect_calls


def test_mqtt_handler_initial_loop_interrupt_is_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    client = install_dummy_client(monkeypatch, [])
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("topic", "host", "user", "pass")

    with pytest.raises(KeyboardInterrupt):
        next(handler.consume())
    assert client.connect_calls == [("host", 1883, 25)]


def test_mqtt_handler_wait_for_connection_error_paths() -> None:
    handler = mqtt_handler.MqttHandler()
    set_consumer_state(
        handler,
        mqtt_handler._MqttConsumerState(client_id="client-id", connect_error=RuntimeError("boom")),
    )
    with pytest.raises(RuntimeError, match="boom"):
        handler._wait_for_connection(cast(Any, DummyClient()))
    assert consumer_state(handler).connect_error is None

    client = DummyClient()
    client.events = [("loop_error", 6)]
    with pytest.raises(RuntimeError, match="loop failed during connect"):
        handler._wait_for_connection(cast(Any, client))


def test_mqtt_handler_internal_methods_require_initialized_state(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = mqtt_handler.MqttHandler()
    dummy = cast(Any, DummyClient())

    with pytest.raises(RuntimeError, match="not initialized"):
        handler._wait_for_connection(dummy)
    with pytest.raises(RuntimeError, match="not initialized"):
        handler._get_next_message()
    with pytest.raises(RuntimeError, match="not initialized"):
        handler._reconnect_with_backoff(dummy)

    monkeypatch.setattr(handler, "_ensure_consumer_client", lambda: dummy)
    with pytest.raises(RuntimeError, match="not initialized"):
        handler._get_next_message()

    state = mqtt_handler._MqttConsumerState(client_id="client-id")
    state.messages = cast(Any, None)
    set_consumer_state(handler, state)
    with pytest.raises(RuntimeError, match="message queue not initialized"):
        handler._get_next_message()


def test_mqtt_handler_get_next_message_recovers_from_stored_connect_error(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("topic", "host", "user", "pass")
    set_consumer_state(
        handler,
        mqtt_handler._MqttConsumerState(
            client_id="client-id",
            messages=mqtt_handler.queue.Queue(),
            connected=True,
            connect_error=RuntimeError("connect boom"),
        ),
    )

    client = DummyClient()
    client.events = [("connect", True), ("message", make_dummy_message(b"42"))]
    client.on_connect = handler._on_connect
    client.on_message = handler._on_message
    monkeypatch.setattr(handler, "_ensure_consumer_client", lambda: client)

    assert handler._get_next_message().payload == b"42"
    assert consumer_state(handler).connect_error is None
    assert client.reconnect_calls == 1


def test_mqtt_handler_get_next_message_raises_on_reconnect_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MQTT_GIVE_UP_SECS", "0")
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("topic", "host", "user", "pass")
    client = DummyClient()
    client.reconnect_result = 9
    set_consumer_state(
        handler,
        mqtt_handler._MqttConsumerState(client_id="client-id", messages=mqtt_handler.queue.Queue(), connected=False),
    )
    monkeypatch.setattr(handler, "_ensure_consumer_client", lambda: client)

    with pytest.raises(RuntimeError, match="reconnect failed"):
        handler._get_next_message()


def test_mqtt_handler_close_consumer_clears_state_without_client() -> None:
    handler = mqtt_handler.MqttHandler()
    set_consumer_state(handler, mqtt_handler._MqttConsumerState(client_id="client-id"))
    handler.close_consumer()
    assert consumer_state(handler) is None


@pytest.mark.parametrize("failure_event", [("loop_error", 4), ("loop_exception", "socket closed")])
def test_mqtt_handler_consume_recovers_after_loop_failure(
    monkeypatch: pytest.MonkeyPatch,
    failure_event: tuple[str, Any],
) -> None:
    client = install_dummy_client(
        monkeypatch,
        [("connect", False), failure_event, ("connect", True), ("message", make_dummy_message(b'{"k": 5}'))],
    )
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")

    assert next(handler.consume())["data"] == {"k": 5}
    assert client.reconnect_calls == 1


def test_mqtt_handler_close_during_message_loop_stops_consumer(monkeypatch: pytest.MonkeyPatch) -> None:
    client = install_dummy_client(monkeypatch, [("connect", False), ("message", make_dummy_message(b"42"))])
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("topic", "host", "user", "pass")
    generator = handler.consume()
    assert next(generator)["data"] == 42

    def close_on_loop(timeout: float = 1.0) -> int:
        _ = timeout
        handler.close_consumer()
        return int(mqtt_handler.mqtt.MQTT_ERR_SUCCESS)

    client.loop = close_on_loop  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="consumer closed"):
        next(generator)
    assert client.disconnect_calls == 1


@pytest.mark.parametrize(
    ("outcomes", "session_present", "expected_waits"),
    [
        ([OSError("dns failure"), OSError("dns failure")], False, [1.0, 2.0]),
        ([mqtt_handler.mqtt.MQTT_ERR_NO_CONN], True, [1.0]),
        ([OSError("down")] * 7, True, [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0]),
    ],
)
def test_mqtt_handler_reconnect_retries_with_capped_backoff_and_resubscribes(
    monkeypatch: pytest.MonkeyPatch,
    outcomes: list[int | Exception],
    session_present: bool,
    expected_waits: list[float],
) -> None:
    """Retry transient reconnect errors with capped exponential backoff and always resubscribe."""
    client = install_dummy_client(
        monkeypatch,
        [
            ("connect", False),
            ("message", make_dummy_message(b'{"k": 1}', topic="sensor/a")),
            ("disconnect", 1),
            ("connect", session_present),
            ("message", make_dummy_message(b'{"k": 2}', topic="sensor/a")),
        ],
    )
    client.reconnect = _make_flaky(outcomes, client.reconnect)  # type: ignore[method-assign]
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("sensor/a", "host", "user", "pass")
    waits = record_retry_waits(handler)
    generator = handler.consume()

    assert next(generator)["data"] == {"k": 1}
    assert next(generator)["data"] == {"k": 2}
    assert waits == expected_waits
    assert [topic for topic, _qos in client.subscribe_calls] == ["sensor/a", "sensor/a"]


def test_mqtt_handler_reconnect_gives_up_after_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    """A prolonged disconnection raises so the worker can restart."""
    client = install_dummy_client(
        monkeypatch,
        [("connect", False), ("message", make_dummy_message(b'{"k": 1}', topic="sensor/a")), ("disconnect", 1)],
    )

    def always_down() -> int:
        raise OSError("broker unreachable")

    client.reconnect = always_down  # type: ignore[method-assign]
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("sensor/a", "host", "user", "pass")
    generator = handler.consume()
    next(generator)
    monkeypatch.setenv("MQTT_RECONNECT_GIVE_UP_SECS", "0")

    with pytest.raises(RuntimeError, match="could not reconnect within"):
        next(generator)


def test_mqtt_handler_reconnect_give_up_env_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MQTT_RECONNECT_GIVE_UP_SECS", "not-a-number")
    assert mqtt_handler.MqttHandler._reconnect_give_up_secs() == mqtt_handler.DEFAULT_RECONNECT_GIVE_UP_SECS
