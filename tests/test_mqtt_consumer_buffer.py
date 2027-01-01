"""The hand-over between the MQTT reader thread and the caller."""

from __future__ import annotations

import threading
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from test_mqtt_handler import DummyClient, consumer_state, install_dummy_client, make_dummy_message

from framework.handlers.utils import mqtt_handler


def _payloads(buffer: mqtt_handler._MessageBuffer, count: int) -> list[Any]:
    return [buffer.get()[0].payload for _ in range(count)]


def test_buffer_drops_the_oldest_messages_past_the_count_limit_and_limits_warnings(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    now = 1000.0
    monkeypatch.setattr(mqtt_handler.time, "monotonic", lambda: now)
    monkeypatch.setattr(mqtt_handler, "MAX_BUFFERED_MESSAGES", 2)
    buffer = mqtt_handler._MessageBuffer()

    with caplog.at_level("WARNING"):
        for payload in (b"1", b"2", b"3", b"4", b"5"):
            buffer.put(make_dummy_message(payload))
        assert [record.args for record in caplog.records] == [(1,)]

        now += mqtt_handler.DROP_WARNING_INTERVAL_SECS
        buffer.put(make_dummy_message(b"6"))
        assert [record.args for record in caplog.records] == [(1,), (3,)]

    assert _payloads(buffer, 2) == [b"5", b"6"]


def test_buffer_limits_bytes_but_always_keeps_the_newest_message(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mqtt_handler, "MAX_BUFFERED_BYTES", 10)
    buffer = mqtt_handler._MessageBuffer()

    buffer.put(make_dummy_message(b"a" * 6))
    buffer.put(make_dummy_message(b"b" * 6))
    assert _payloads(buffer, 1) == [b"b" * 6]
    buffer.put(make_dummy_message(b"c" * 50))
    assert _payloads(buffer, 1) == [b"c" * 50]
    # Reading frees the space again.
    buffer.put(make_dummy_message(b"d" * 5))
    buffer.put(make_dummy_message(b"e" * 5))
    assert _payloads(buffer, 2) == [b"d" * 5, b"e" * 5]


def test_buffer_stays_closed_when_a_callback_delivers_late() -> None:
    buffer = mqtt_handler._MessageBuffer()
    buffer.put(make_dummy_message(b"waiting"))
    buffer.close()
    buffer.put(make_dummy_message(b"late"))

    for _ in range(2):
        with pytest.raises(RuntimeError, match="consumer closed"):
            buffer.get()
    assert buffer.claim_reader() is False


def test_no_new_reader_starts_before_the_last_failure_was_raised() -> None:
    buffer = mqtt_handler._MessageBuffer()
    assert buffer.claim_reader() is True
    buffer.put(make_dummy_message(b"1"))
    buffer.put(make_dummy_message(b"2"))
    buffer.fail(ValueError("reader failed"))

    assert _payloads(buffer, 1) == [b"1"]
    assert buffer.claim_reader() is False
    assert _payloads(buffer, 1) == [b"2"]
    with pytest.raises(ValueError, match="reader failed"):
        buffer.get()
    assert buffer.claim_reader() is True


def test_received_at_is_the_arrival_time_not_the_time_the_caller_reads_it(monkeypatch: pytest.MonkeyPatch) -> None:
    arrived: list[datetime] = []
    all_read = threading.Event()

    def after_second_message() -> None:
        arrived.append(datetime.now(UTC))
        all_read.set()

    install_dummy_client(
        monkeypatch,
        [
            ("connect", False),
            ("message", make_dummy_message(b"1")),
            ("message", make_dummy_message(b"2")),
            ("call", after_second_message),
        ],
    )
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")
    messages = handler.consume()

    assert next(messages)["data"] == 1
    assert all_read.wait(5)
    second = next(messages)
    assert second["data"] == 2
    assert datetime.fromisoformat(second["metadata"]["received_at_iso"]) <= arrived[0]


def test_closing_from_another_thread_wakes_a_waiting_caller(monkeypatch: pytest.MonkeyPatch) -> None:
    handler = mqtt_handler.MqttHandler()
    release = threading.Event()
    install_dummy_client(monkeypatch, [("connect", False), ("call", lambda: release.wait(5))])
    handler.init_consumer("t", "h", "u", "p")
    closer = threading.Timer(0.05, handler.close_consumer)
    closer.start()
    try:
        with pytest.raises(RuntimeError, match="consumer closed"):
            next(handler.consume())
    finally:
        release.set()
        closer.join()


def test_a_replaced_consumer_cannot_touch_the_new_one() -> None:
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("old", "h", "u", "p")
    old_client = cast(Any, DummyClient())
    consumer_state(handler).client = old_client
    handler.init_consumer("new", "h", "u", "p")
    state = consumer_state(handler)
    state.client = DummyClient()
    state.connected = True

    handler._on_message(old_client, None, make_dummy_message(b"late"))
    handler._on_disconnect(old_client, None, None, 1, None)
    handler._on_connect(old_client, None, cast(Any, None), 0, None)

    assert state.connected is True
    assert old_client.subscribe_calls == []
    state.messages.fail(RuntimeError("empty"))
    with pytest.raises(RuntimeError, match="empty"):
        state.messages.get()


def test_consuming_again_after_a_failure_starts_a_new_reader(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MQTT_GIVE_UP_SECS", "0")
    client = install_dummy_client(
        monkeypatch,
        [("connect", False), ("disconnect", 1), ("connect_error", 5), ("connect", False)],
    )
    client.events.append(("message", make_dummy_message(b"42")))
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")

    with pytest.raises(RuntimeError, match="could not reconnect"):
        next(handler.consume())
    assert next(handler.consume())["data"] == 42


def test_consuming_again_works_after_the_reader_thread_could_not_start(monkeypatch: pytest.MonkeyPatch) -> None:
    install_dummy_client(monkeypatch, [("connect", False), ("message", make_dummy_message(b"42"))])
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")

    def cannot_start(_thread: threading.Thread) -> None:
        raise RuntimeError("can't start new thread")

    with monkeypatch.context() as patch:
        patch.setattr(threading.Thread, "start", cannot_start)
        with pytest.raises(RuntimeError, match="can't start new thread"):
            next(handler.consume())
    assert next(handler.consume())["data"] == 42


def test_a_message_loop_that_ends_because_of_close_does_not_warn(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    client = install_dummy_client(monkeypatch, [("connect", False)])
    handler = mqtt_handler.MqttHandler()
    handler.init_consumer("t", "h", "u", "p")
    handler._ensure_consumer_client()

    def closed_socket(timeout: float = 1.0) -> int:
        _ = timeout
        handler.close_consumer()
        return int(mqtt_handler.mqtt.MQTT_ERR_NO_CONN)

    client.loop = closed_socket  # type: ignore[method-assign]
    with caplog.at_level("WARNING"), pytest.raises(RuntimeError, match="consumer closed"):
        next(handler.consume())
    assert "reconnecting" not in caplog.text
