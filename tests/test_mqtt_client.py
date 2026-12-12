"""MQTT publisher and client construction without a live broker."""

from __future__ import annotations

import math
import ssl
import threading
import time
from typing import Any
from unittest.mock import Mock, call

import paho.mqtt.client as mqtt
import pytest
from data_service_sdk.handlers.utils import mqtt_client  # pylint: disable=import-error

from framework.handlers.utils.mqtt_client import MqttPublisher, MqttPublishStalledError


@pytest.fixture(name="clock")
def clock_fixture(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    now = [0.0]
    monkeypatch.setattr(mqtt_client.time, "monotonic", lambda: now[0])
    return now


def _pending_client(*, connected: bool = False) -> tuple[Mock, Mock]:
    info = Mock(rc=mqtt.MQTT_ERR_SUCCESS)
    info.is_published.return_value = False
    client = Mock()
    client.is_connected.return_value = connected
    client.publish.return_value = info
    return client, info


def test_public_and_legacy_imports_are_the_same_module() -> None:
    assert mqtt_client.MqttPublisher is MqttPublisher


def test_client_factory_configures_v2_auth_tls_and_reconnect(monkeypatch: pytest.MonkeyPatch) -> None:
    factory = Mock(return_value=Mock())
    monkeypatch.setattr(mqtt_client.mqtt, "Client", factory)
    client = mqtt_client.create_mqtt_client(
        client_id="worker", clean_session=False, username="user", password="secret", tls=True, ca_file="ca.pem"
    )
    factory.assert_called_once_with(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="worker",
        clean_session=False,
        reconnect_on_failure=True,
    )
    client.username_pw_set.assert_called_once_with("user", "secret")
    client.tls_set.assert_called_once_with(
        ca_certs="ca.pem", cert_reqs=ssl.CERT_REQUIRED, tls_version=ssl.PROTOCOL_TLS_CLIENT
    )
    client.tls_insecure_set.assert_called_once_with(False)
    client.reconnect_delay_set.assert_called_once_with(min_delay=1, max_delay=30)
    client.max_queued_messages_set.assert_called_once_with(mqtt_client.MAX_PENDING_PUBLISHES)


def test_client_factory_without_auth_and_with_insecure_tls(monkeypatch: pytest.MonkeyPatch) -> None:
    factory = Mock(return_value=Mock())
    monkeypatch.setattr(mqtt_client.mqtt, "Client", factory)
    client = mqtt_client.create_mqtt_client(tls=True, tls_insecure=True)
    client.username_pw_set.assert_not_called()
    client.tls_set.assert_called_once_with(cert_reqs=ssl.CERT_NONE)
    client.tls_insecure_set.assert_called_once_with(True)


@pytest.mark.parametrize(
    ("env", "expected", "expected_log"),
    [
        ({}, math.inf, None),
        ({"MQTT_PUBLISH_GIVE_UP_SECS": "12"}, 12.0, "deprecated"),
        ({"MQTT_RECONNECT_GIVE_UP_SECS": "13"}, 13.0, "deprecated"),
        ({"MQTT_GIVE_UP_SECS": "14", "MQTT_PUBLISH_GIVE_UP_SECS": "12"}, 14.0, None),
        ({"MQTT_GIVE_UP_SECS": "0"}, 0.0, None),
        ({"MQTT_GIVE_UP_SECS": "inf"}, math.inf, None),
        ({"MQTT_GIVE_UP_SECS": "nan"}, math.inf, "Invalid"),
        ({"MQTT_GIVE_UP_SECS": "-1"}, math.inf, "Invalid"),
        ({"MQTT_GIVE_UP_SECS": "not-a-number"}, math.inf, "Invalid"),
    ],
)
def test_give_up_setting_parsing_and_legacy_names(
    env: dict[str, str],
    expected: float,
    expected_log: str | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level("WARNING"):
        result = mqtt_client.mqtt_give_up_secs(env)
    if math.isinf(expected):
        assert math.isinf(result)
    else:
        assert result == expected
    if expected_log is not None:
        assert expected_log in caplog.text
    else:
        assert not caplog.text


def test_publisher_resolves_legacy_deadline_once(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("MQTT_PUBLISH_GIVE_UP_SECS", "12")
    monkeypatch.delenv("MQTT_GIVE_UP_SECS", raising=False)
    client = Mock()
    client.publish.return_value.rc = mqtt.MQTT_ERR_SUCCESS
    client.publish.return_value.is_published.return_value = True

    publisher = MqttPublisher(client)
    assert publisher.give_up_secs == 12
    publisher.publish("telemetry", "1")
    publisher.publish("telemetry", "2")
    publisher.check_health()
    publisher.check_health()
    assert caplog.text.count("MQTT_PUBLISH_GIVE_UP_SECS is deprecated") == 1

    caplog.clear()
    explicit = MqttPublisher(client, give_up_secs=5)
    explicit.publish("telemetry", "3")
    explicit.check_health()
    assert explicit.give_up_secs == 5
    assert "deprecated" not in caplog.text


def test_publisher_keeps_failure_streak_and_recovers(clock: list[float]) -> None:
    clock[0] = 10.0
    client = Mock()
    client.publish.return_value.rc = mqtt.MQTT_ERR_NO_CONN
    publisher = MqttPublisher(client, name="gateway", give_up_secs=5)

    assert publisher.publish("cmd", "{}", qos=0) is None
    assert publisher.first_failure_time == 10.0
    clock[0] = 11.0
    assert publisher.publish("cmd", "{}", qos=0) is None
    assert publisher.first_failure_time == 10.0

    clock[0] = 12.0
    client.publish.return_value.rc = mqtt.MQTT_ERR_SUCCESS
    assert publisher.publish("cmd", "{}", qos=0) is client.publish.return_value
    assert publisher.first_failure_time is None


def test_publisher_raises_after_deadline_with_original_error(clock: list[float]) -> None:
    clock[0] = 400.0
    client = Mock()
    client.publish.side_effect = OSError("socket gone")
    publisher = MqttPublisher(client, name="EQ01", give_up_secs=300)
    publisher.first_failure_time = 99.0
    with pytest.raises(MqttPublishStalledError, match="EQ01") as caught:
        publisher.publish("telemetry", "{}")
    assert isinstance(caught.value.__cause__, OSError)


def test_queued_success_without_ack_eventually_stalls(clock: list[float]) -> None:
    client, info = _pending_client()
    publisher = MqttPublisher(client, name="gateway", give_up_secs=300)

    assert publisher.publish("cmd", "{}") is info
    clock[0] = 301.0
    with pytest.raises(MqttPublishStalledError, match="unacknowledged message"):
        publisher.publish("cmd", "{}")
    assert client.publish.call_count == 1


def test_idle_health_check_catches_unacknowledged_message(clock: list[float]) -> None:
    client, _info = _pending_client()
    publisher = MqttPublisher(client, give_up_secs=30)
    publisher.publish("cmd", "{}")
    clock[0] = 31.0
    with pytest.raises(MqttPublishStalledError, match="unacknowledged message"):
        publisher.check_health()


def test_idle_health_check_catches_failed_publish(clock: list[float]) -> None:
    client = Mock()
    client.publish.return_value.rc = mqtt.MQTT_ERR_NO_CONN
    publisher = MqttPublisher(client, give_up_secs=30)
    publisher.publish("cmd", "{}", qos=0)
    publisher.check_health()  # A recent failure stays within the recovery window.
    clock[0] = 31.0
    with pytest.raises(MqttPublishStalledError, match="failed for 31s"):
        publisher.check_health()


def test_acknowledged_message_is_removed_from_pending_queue(clock: list[float]) -> None:
    clock[0] = 10.0
    client, info = _pending_client()
    info.is_published.side_effect = [False, False, True, True]
    publisher = MqttPublisher(client, give_up_secs=300)
    publisher.publish("telemetry", "1")
    assert len(publisher._pending) == 1  # pylint: disable=protected-access
    publisher.publish("telemetry", "2")
    assert len(publisher._pending) == 0  # pylint: disable=protected-access


def test_pending_queue_has_a_hard_limit(monkeypatch: pytest.MonkeyPatch, clock: list[float]) -> None:
    monkeypatch.setattr(mqtt_client, "MAX_PENDING_PUBLISHES", 1)
    clock[0] = 10.0
    client, _info = _pending_client()
    publisher = MqttPublisher(client, give_up_secs=300)
    with pytest.raises(MqttPublishStalledError, match="1 pending"):
        publisher.publish("telemetry", "1")


def test_concurrent_health_checks_do_not_pop_the_same_message_twice() -> None:
    client, info = _pending_client()
    publisher = MqttPublisher(client, give_up_secs=300)
    publisher.publish("cmd", "{}")

    entered = threading.Event()
    release = threading.Event()
    second_started = threading.Event()
    calls: list[int] = []
    errors: list[Exception] = []

    def published() -> bool:
        calls.append(1)
        entered.set()
        assert release.wait(timeout=2)
        return True

    info.is_published.side_effect = published

    def check(started: threading.Event | None = None) -> None:
        if started is not None:
            started.set()
        try:
            publisher.check_health()
        except Exception as exc:  # pylint: disable=broad-exception-caught
            errors.append(exc)

    first = threading.Thread(target=check)
    second = threading.Thread(target=check, args=(second_started,))
    first.start()
    assert entered.wait(timeout=2)
    second.start()
    assert second_started.wait(timeout=2)
    time.sleep(0.01)
    assert len(calls) == 1
    release.set()
    first.join(timeout=2)
    second.join(timeout=2)
    assert not first.is_alive() and not second.is_alive()
    assert not errors


def test_publisher_starts_and_stops_network_loop() -> None:
    client = Mock()
    publisher = MqttPublisher(client)
    publisher.check_health()
    publisher.connect("broker", 1883, keepalive=25)
    client.connect_async.assert_called_once_with("broker", 1883, keepalive=25)
    client.loop_start.assert_called_once_with()
    publisher.stop()
    client.loop_stop.assert_called_once_with()
    client.disconnect.assert_called_once_with()
    assert client.mock_calls.index(call.disconnect()) < client.mock_calls.index(call.loop_stop())


@pytest.mark.parametrize(
    ("give_up_secs", "connect_kwargs", "expect_async", "expected_port"),
    [
        (None, {"port": 8883, "asynchronous": True}, True, 8883),
        (20, {}, False, 1883),
        (None, {"asynchronous": False}, False, 1883),
    ],
)
def test_publisher_connect_sync_vs_async_selection(
    give_up_secs: float | None,
    connect_kwargs: dict[str, Any],
    expect_async: bool,
    expected_port: int,
) -> None:
    client = Mock()
    publisher = MqttPublisher(client, give_up_secs=give_up_secs)
    publisher.connect("broker", **connect_kwargs)
    if expect_async:
        client.connect_async.assert_called_once_with("broker", expected_port, keepalive=60)
        client.connect.assert_not_called()
    else:
        client.connect.assert_called_once_with("broker", expected_port, keepalive=60)
        client.connect_async.assert_not_called()


def test_real_paho_offline_qos_one_is_accepted_and_later_drained() -> None:
    client = mqtt_client.create_mqtt_client()
    publisher = MqttPublisher(client)
    info = publisher.publish("telemetry", "value", qos=1)
    assert info is not None
    assert info.rc == mqtt.MQTT_ERR_NO_CONN
    assert len(publisher._pending) == 1  # pylint: disable=protected-access
    # Paho retains this packet while offline. Its public is_published() still
    # raises after an acknowledgement because the initial rc remains NO_CONN.
    info._set_as_published()  # pylint: disable=protected-access
    publisher.check_health()
    assert len(publisher._pending) == 0  # pylint: disable=protected-access


def test_paho_queue_full_returns_backpressure_when_another_user_filled_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mqtt_client, "MAX_PENDING_PUBLISHES", 1)
    client = mqtt_client.create_mqtt_client()
    assert client.publish("other", "first", qos=1).rc == mqtt.MQTT_ERR_NO_CONN
    publisher = MqttPublisher(client)
    assert publisher.publish("telemetry", "second", qos=1) is None
    assert not publisher._pending  # pylint: disable=protected-access


def test_infinite_outage_applies_backpressure_and_recovers_without_clearing_queue(
    monkeypatch: pytest.MonkeyPatch,
    clock: list[float],
) -> None:
    monkeypatch.setattr(mqtt_client, "MAX_PENDING_PUBLISHES", 1)
    client, info = _pending_client(connected=False)
    publisher = MqttPublisher(client)
    publisher.connect("broker")
    assert publisher.publish("telemetry", "first") is info
    assert publisher.publish("telemetry", "second") is None
    assert client.publish.call_count == 1
    clock[0] = 301.0
    publisher.check_health()
    assert len(publisher._pending) == 1  # pylint: disable=protected-access
    client.disconnect.assert_called_once_with()
    client.loop_stop.assert_called_once_with()
    assert client.connect_async.call_count == 2
    assert client.loop_start.call_count == 2
    publisher.check_health()  # Recovery is throttled during a sustained outage.
    assert client.loop_stop.call_count == 1
    info.is_published.return_value = True
    assert publisher.publish("telemetry", "second") is info
    assert client.publish.call_count == 2


def test_infinite_failed_publish_recovers_and_explicit_stop_cancels_recovery(clock: list[float]) -> None:
    client = Mock()
    client.is_connected.return_value = False
    client.publish.return_value.rc = mqtt.MQTT_ERR_NO_CONN
    publisher = MqttPublisher(client)
    publisher.connect("broker")
    assert publisher.publish("telemetry", "value", qos=0) is None
    clock[0] = 301.0
    publisher.check_health()
    assert client.loop_stop.call_count == 1
    publisher.stop()
    clock[0] = 1000.0
    publisher.check_health()
    assert client.loop_stop.call_count == 2  # Recovery and explicit stop only.
    with pytest.raises(RuntimeError, match="stopped"):
        publisher.publish("telemetry", "after stop")


def test_disconnection_starts_a_new_recovery_window(clock: list[float]) -> None:
    client = Mock()
    client.is_connected.return_value = True
    publisher = MqttPublisher(client)
    publisher.connect("broker")
    clock[0] = 500.0
    publisher.check_health()  # A healthy connection clears startup outage time.
    client.is_connected.return_value = False
    publisher.check_health()
    clock[0] = 799.0
    publisher.check_health()
    client.loop_stop.assert_not_called()
    clock[0] = 801.0
    publisher.check_health()
    client.loop_stop.assert_called_once_with()


def test_recovery_failure_retries_on_later_health_check(clock: list[float]) -> None:
    client = Mock()
    client.is_connected.return_value = False
    client.disconnect.side_effect = [OSError("socket failed"), None]
    publisher = MqttPublisher(client)
    publisher.connect("broker")
    clock[0] = 301.0
    publisher.check_health()  # A failed restart is logged, not fatal.
    assert client.loop_stop.call_count == 0
    clock[0] = 602.0
    publisher.check_health()
    assert client.loop_stop.call_count == 1


def test_stop_during_recovery_wait_does_not_restart_client(clock: list[float]) -> None:
    client = Mock()
    client.is_connected.return_value = False
    publisher = MqttPublisher(client)
    publisher.connect("broker")
    clock[0] = 301.0
    lock = publisher._lifecycle_lock  # pylint: disable=protected-access
    finished = threading.Event()

    def check() -> None:
        publisher.check_health()
        finished.set()

    thread = threading.Thread(target=check)
    with lock:
        thread.start()
        for _ in range(1000):
            if publisher._last_recovery_time is not None:  # pylint: disable=protected-access
                break
            time.sleep(0.001)
        assert publisher._last_recovery_time == 301.0  # pylint: disable=protected-access
        with publisher._state_lock:  # pylint: disable=protected-access
            publisher._stopped = True  # pylint: disable=protected-access
            publisher._connection = None  # pylint: disable=protected-access
    thread.join(timeout=2)
    assert finished.is_set()
    client.loop_stop.assert_not_called()


def test_callback_stop_during_recovery_join_does_not_deadlock_or_reconnect(clock: list[float]) -> None:
    client = Mock()
    client.is_connected.return_value = False
    publisher = MqttPublisher(client)
    publisher.connect("broker")
    clock[0] = 301.0
    joining = threading.Event()
    callback_done = threading.Event()

    def loop_stop() -> None:
        if threading.current_thread() is not client._thread:  # pylint: disable=protected-access
            joining.set()
            assert callback_done.wait(timeout=2)

    client.loop_stop.side_effect = loop_stop

    def stop_from_callback() -> None:
        assert joining.wait(timeout=2)
        publisher.stop()
        callback_done.set()

    callback_thread = threading.Thread(target=stop_from_callback, daemon=True)
    client._thread = callback_thread  # pylint: disable=protected-access
    callback_thread.start()
    recovery_thread = threading.Thread(target=publisher.check_health, daemon=True)
    recovery_thread.start()
    recovery_thread.join(timeout=2)
    callback_thread.join(timeout=2)
    assert not recovery_thread.is_alive()
    assert not callback_thread.is_alive()
    assert callback_done.is_set()
    client.connect_async.assert_called_once_with("broker", 1883, keepalive=60)
    publisher.check_health()  # Cancellation also suppresses later watchdog work.
