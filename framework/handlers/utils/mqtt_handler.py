from __future__ import annotations

import hashlib
import json
import logging
import os
import threading
import time
from collections import deque
from collections.abc import Generator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, cast

import paho.mqtt.client as mqtt
from paho.mqtt import publish

from framework.handlers.utils.mqtt_client import (
    DEFAULT_GIVE_UP_SECS,
    create_mqtt_client,
    mqtt_give_up_secs,
)
from framework.handlers.utils.payload import normalize_payload, parse_payload
from framework.types import MqttConsumedMessage, MqttPacketMetadata

logger = logging.getLogger(__name__)

# Manual-reconnect backoff (consumer's sync loop bypasses paho's auto-reconnect)
RECONNECT_BACKOFF_MIN_SECS = 1.0
RECONNECT_BACKOFF_MAX_SECS = 30.0
# The shared default retries indefinitely; a finite MQTT_GIVE_UP_SECS can bound retries.
DEFAULT_RECONNECT_GIVE_UP_SECS = DEFAULT_GIVE_UP_SECS
# Received messages waiting for the caller. Past either limit the oldest are dropped, so memory stays bounded.
MAX_BUFFERED_MESSAGES = 20_000
MAX_BUFFERED_BYTES = 64 * 1024 * 1024
DROP_WARNING_INTERVAL_SECS = 60.0


class _MessageBuffer:
    """Hand messages from the reader thread to the caller, in order and within fixed limits."""

    def __init__(self) -> None:
        self._ready = threading.Condition()
        self._items: deque[tuple[Any, datetime, int]] = deque()
        self._bytes = 0
        self._failure: BaseException | None = None
        self._has_reader = False
        self._closed = False
        self._dropped = 0
        self._next_drop_warning = 0.0

    def claim_reader(self) -> bool:
        """Return True when the caller must start a reader: none runs, and the last one's failure was raised."""
        with self._ready:
            if self._has_reader or self._closed:
                return False
            self._has_reader = True
            return True

    def put(self, message: Any) -> None:
        payload = message.payload
        size = len(payload) if isinstance(payload, (bytes, bytearray)) else 0
        dropped = 0
        with self._ready:
            if self._closed:
                return
            self._items.append((message, datetime.now(UTC), size))
            self._bytes += size
            # The newest message always stays: one over the byte limit by itself is delivered, not lost.
            while len(self._items) > 1 and (
                len(self._items) > MAX_BUFFERED_MESSAGES or self._bytes > MAX_BUFFERED_BYTES
            ):
                self._bytes -= self._items.popleft()[2]
                self._dropped += 1
            if self._dropped and time.monotonic() >= self._next_drop_warning:
                dropped, self._dropped = self._dropped, 0
                self._next_drop_warning = time.monotonic() + DROP_WARNING_INTERVAL_SECS
            self._ready.notify()
        if dropped:
            logger.warning("MQTT consumer is too slow: dropped the %s oldest unread message(s)", dropped)

    def get(self) -> tuple[Any, datetime]:
        """Wait for a message. A reader failure is raised once, after the messages that came before it."""
        with self._ready:
            while not self._items:
                if self._closed:
                    raise RuntimeError("MQTT consumer closed")
                if self._failure is not None:
                    failure, self._failure = self._failure, None
                    self._has_reader = False
                    raise failure
                self._ready.wait()
            message, received_at, size = self._items.popleft()
            self._bytes -= size
            return message, received_at

    def fail(self, error: BaseException) -> None:
        with self._ready:
            self._failure = error
            self._ready.notify()

    def close(self) -> None:
        """Discard what is waiting and refuse anything a callback still delivers."""
        with self._ready:
            self._closed = True
            self._items.clear()
            self._bytes = 0
            self._ready.notify_all()


@dataclass
class _MqttConsumerState:
    client_id: str
    client: mqtt.Client | None = None
    messages: _MessageBuffer = field(default_factory=_MessageBuffer)
    connected: bool = False
    connect_error: RuntimeError | None = None
    closed: threading.Event = field(default_factory=threading.Event)


class MqttHandler:
    __topic_name: str | None = None
    __host: str | None = None
    __port: int = 1883
    __tls: bool = False
    __ca_file: str | None = None
    __auth: dict[str, str] | None = None
    __consumer_state: _MqttConsumerState | None = None

    def init_consumer(
        self,
        topic: str,
        host: str,
        user: str,
        password: str,
        *,
        port: int = 1883,
        tls: bool = False,
        ca_file: str | None = None,
    ) -> None:
        """Configure a consumer connection after validating its transport settings.

        Validation errors leave the previous consumer running. Call
        close_consumer explicitly to stop it.
        """
        if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
            raise ValueError("MQTT consumer port must be an integer from 1 to 65535")
        if not isinstance(tls, bool):
            raise TypeError("MQTT consumer TLS flag must be a boolean")
        if ca_file and not tls:
            raise ValueError("MQTT consumer CA file requires TLS")

        self.close_consumer()
        self.__auth = {"username": user, "password": password}
        self.__topic_name = topic
        self.__host = host
        self.__port = port
        self.__tls = tls
        self.__ca_file = ca_file
        self.__consumer_state = _MqttConsumerState(client_id=self._build_consumer_client_id(topic, host))

    def _build_consumer_client_id(self, topic: str, host: str) -> str:
        seed = f"{os.uname().nodename}:{os.getpid()}:{id(self)}:{topic}:{host}".encode("utf-8", errors="replace")
        digest = hashlib.sha1(seed).hexdigest()[:16]
        return f"dsdk-{digest}"

    @staticmethod
    def _extract_message_metadata(
        msg_obj: Any, subscription_topic: str, host: str, payload: bytes, received_at: datetime
    ) -> MqttPacketMetadata:
        return {
            "topic": str(msg_obj.topic or ""),
            "subscription_topic": subscription_topic,
            "host": host,
            "qos": cast(int | None, msg_obj.qos),
            "retain": bool(msg_obj.retain),
            "mid": cast(int | None, msg_obj.mid),
            "dup": bool(msg_obj.dup),
            "payload_size_bytes": len(payload),
            "received_at_ms": int(received_at.timestamp() * 1000),
            "received_at_iso": received_at.isoformat(),
            "payload_format": "json",
        }

    def _state_of(self, client: mqtt.Client) -> _MqttConsumerState | None:
        """Return the consumer state this client belongs to; None once it was closed or replaced."""
        state = self.__consumer_state
        return state if state is not None and state.client is client else None

    def _on_connect(
        self,
        client: mqtt.Client,
        _userdata: Any,
        flags: mqtt.ConnectFlags,
        reason_code: Any,
        _properties: Any,
    ) -> None:
        state = self._state_of(client)
        if state is None:
            return
        if reason_code != 0:
            state.connected = False
            state.connect_error = RuntimeError(f"MQTT consumer connection failed: {reason_code}")
            return

        state.connected = True
        session_present = bool(flags.session_present)

        if self.__topic_name is None:
            state.connected = False
            state.connect_error = RuntimeError("MQTT consumer topic not configured")
            return

        # Always subscribe, even if the broker reports a resumed session: that is no proof the subscription exists,
        # and without one the consumer stays connected but silent. A duplicate SUBSCRIBE is harmless.
        result, _mid = client.subscribe(self.__topic_name, qos=0)
        if result != mqtt.MQTT_ERR_SUCCESS:
            state.connected = False
            state.connect_error = RuntimeError(f"MQTT consumer subscribe failed: {mqtt.error_string(result)}")
            return

        logger.info(
            "MQTT consumer subscribed topic=%s session_present=%s",
            self.__topic_name,
            session_present,
        )

    def _on_disconnect(
        self,
        client: mqtt.Client,
        _userdata: Any,
        _flags: Any,
        reason_code: Any,
        _properties: Any,
    ) -> None:
        state = self._state_of(client)
        if state is not None:
            state.connected = False
        if reason_code not in (0, None):
            logger.warning("MQTT consumer disconnected: %s", reason_code)

    def _on_message(self, client: mqtt.Client, _userdata: Any, message: Any) -> None:
        state = self._state_of(client)
        if state is not None:
            state.messages.put(message)

    def _ensure_consumer_client(self) -> mqtt.Client:
        state = self.__consumer_state
        if self.__topic_name is None or self.__host is None or self.__auth is None or state is None:
            raise RuntimeError("MQTT consumer not initialized")

        if state.client is not None:
            return state.client

        client = create_mqtt_client(
            client_id=state.client_id,
            # QoS 0 gains nothing from a kept session, and the broker would queue for it long after this process ended.
            clean_session=True,
            username=self.__auth["username"],
            password=self.__auth["password"],
            tls=self.__tls,
            ca_file=self.__ca_file,
        )
        client.enable_logger(logger)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message

        state.connected = False
        state.connect_error = None
        state.client = client

        self._connect_with_backoff(client, initial=True)
        return client

    def _wait_for_connection(self, client: mqtt.Client, *, deadline: float = float("inf")) -> None:
        state = self._state_of(client)
        if state is None:
            raise RuntimeError("MQTT consumer not initialized")

        polled = False
        while True:
            if state.closed.is_set():
                raise RuntimeError("MQTT consumer closed")
            if state.connect_error is not None:
                error = state.connect_error
                state.connect_error = None
                raise error
            if state.connected:
                return
            if polled and time.monotonic() >= deadline:
                raise RuntimeError("MQTT consumer connection handshake timed out")

            result = client.loop(timeout=1.0)
            polled = True
            if result != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"MQTT consumer loop failed during connect: {mqtt.error_string(result)}")

    def _get_next_message(self) -> tuple[Any, datetime]:
        client = self._ensure_consumer_client()
        state = self._state_of(client)
        if state is None:
            raise RuntimeError("MQTT consumer not initialized")
        if state.messages.claim_reader():
            try:
                threading.Thread(
                    target=self._read_until_closed, args=(client, state), name="mqtt-consumer-reader", daemon=True
                ).start()
            except BaseException as error:
                # Raised by get() below, which also lets the next call try again.
                state.messages.fail(error)
        return state.messages.get()

    def _read_until_closed(self, client: mqtt.Client, state: _MqttConsumerState) -> None:
        """Keep reading the socket while the caller works: a broker drops a client that stops reading."""
        try:
            self._read_messages(client, state)
        except BaseException as error:
            state.messages.fail(error)

    def _read_messages(self, client: mqtt.Client, state: _MqttConsumerState) -> None:
        while True:
            if state.closed.is_set():
                raise RuntimeError("MQTT consumer closed")

            if state.connect_error is not None:
                state.connect_error = None
                state.connected = False

            if not state.connected:
                self._reconnect_with_backoff(client)
                continue

            try:
                result = client.loop(timeout=1.0)
            except (OSError, RuntimeError) as error:
                logger.warning("MQTT consumer loop failed (%s), reconnecting", error)
                state.connected = False
                continue
            if result != mqtt.MQTT_ERR_SUCCESS and not state.closed.is_set():
                logger.warning(
                    "MQTT consumer loop returned %s, reconnecting",
                    mqtt.error_string(result),
                )
                state.connected = False

    def _reconnect_with_backoff(self, client: mqtt.Client) -> None:
        """Retry a dropped connection until a configured finite deadline."""
        self._connect_with_backoff(client, initial=False)

    def _connect_with_backoff(self, client: mqtt.Client, *, initial: bool) -> None:
        state = self._state_of(client)
        if state is None or self.__host is None:
            raise RuntimeError("MQTT consumer not initialized")
        give_up_secs = mqtt_give_up_secs()
        deadline = time.monotonic() + give_up_secs
        delay = RECONNECT_BACKOFF_MIN_SECS
        attempt = 0
        action = "connect" if initial else "reconnect"
        while True:
            if state.closed.is_set():
                raise RuntimeError("MQTT consumer closed")
            attempt += 1
            state.connect_error = None
            state.connected = False
            error: Exception
            try:
                result = client.connect(self.__host, port=self.__port, keepalive=25) if initial else client.reconnect()
                if result == mqtt.MQTT_ERR_SUCCESS:
                    # Re-runs connect handshake; _on_connect re-subscribes on every connect
                    self._wait_for_connection(client, deadline=deadline)
                    logger.info("MQTT consumer connected after %s attempt(s)", attempt)
                    return
                error = RuntimeError(f"MQTT consumer {action} failed: {mqtt.error_string(result)}")
            except (OSError, RuntimeError) as exc:
                if state.closed.is_set():
                    raise RuntimeError("MQTT consumer closed") from exc
                error = exc
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    f"MQTT consumer could not {action} within "
                    f"{give_up_secs:g}s ({attempt} attempt(s)); last error: {error}"
                ) from error
            logger.warning(
                "MQTT consumer %s attempt %s failed (%s); retrying in %ss",
                action,
                attempt,
                error,
                delay,
            )
            if state.closed.wait(delay):
                raise RuntimeError("MQTT consumer closed")
            delay = min(delay * 2, RECONNECT_BACKOFF_MAX_SECS)

    def close_consumer(self) -> None:
        state = self.__consumer_state
        if state is None:
            return
        state.closed.set()
        if state.client is not None:
            state.client.disconnect()
        self.__consumer_state = None
        state.messages.close()

    def consume(self) -> Generator[MqttConsumedMessage]:
        logger.debug("Mqtt consume created")
        if self.__topic_name is None or self.__host is None or self.__auth is None:
            raise RuntimeError("MQTT consumer not initialized")

        topic = self.__topic_name
        host = self.__host
        while True:
            msg_obj, received_at = self._get_next_message()
            payload = normalize_payload(msg_obj.payload)
            metadata = self._extract_message_metadata(msg_obj, topic, host, payload, received_at)
            data, parse_error, payload_format = parse_payload(payload)
            metadata["payload_format"] = payload_format

            consumed_message: MqttConsumedMessage = {
                "data": data,
                "metadata": metadata,
                "error": parse_error,
            }

            if parse_error is None:
                logger.debug(
                    "MQTT message consumed topic=%s format=%s payload_size=%s",
                    metadata["topic"],
                    metadata["payload_format"],
                    metadata["payload_size_bytes"],
                )
            else:
                logger.warning(
                    "MQTT payload parse issue topic=%s format=%s error=%s",
                    metadata["topic"],
                    metadata["payload_format"],
                    parse_error["type"],
                )

            yield consumed_message

    def init_producer(self, topic: str, host: str, user: str, password: str) -> None:
        self.__auth = {"username": user, "password": password}
        self.__topic_name = topic
        self.__host = host

    def produce(self, msg: Any) -> None:
        logger.debug("Mqtt publisher created")
        if self.__topic_name is None or self.__host is None or self.__auth is None:
            raise RuntimeError("MQTT producer not initialized")
        topic = self.__topic_name
        host = self.__host
        auth = self.__auth
        try:
            publish.single(
                topic,
                payload=json.dumps(msg),
                qos=1,  # Quality of Service (0, 1, or 2)
                hostname=host,
                auth=cast(Any, auth),  # Use the authentication credentials
                tls=None,  # You can configure TLS/SSL here if needed
                client_id="",  # Client ID (leave empty for automatic generation)
            )
        except Exception as error:
            logger.error("Error : %s", error)

    def flush(self) -> None:
        return None
