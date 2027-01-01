"""Consume through real Paho from a loopback MQTT peer that, like a real broker, drops a client that stops reading."""

from __future__ import annotations

import socket
import threading
from typing import Any, BinaryIO, cast

from framework.handlers.utils.mqtt_handler import MqttHandler

BURST = 4000
PADDING = "x" * 4000
SEND_TIMEOUT_SECS = 5


def _read_packet(stream: BinaryIO) -> tuple[int, bytes]:
    header = stream.read(2)
    assert len(header) == 2, "connection closed before an MQTT header arrived"
    assert header[1] < 128, "this fixture expects a one-byte remaining length"
    return header[0], stream.read(header[1])


def _publish_packet(number: int) -> bytes:
    topic = b"telemetry"
    body = len(topic).to_bytes(2, "big") + topic + f'{{"n": {number}, "pad": "{PADDING}"}}'.encode()
    assert 128 <= len(body) < 16384, "this fixture writes a two-byte remaining length"
    return bytes([0x30, len(body) % 128 | 0x80, len(body) // 128]) + body


def test_burst_is_read_while_the_caller_is_busy() -> None:
    burst_sent = threading.Event()
    errors: list[Exception] = []
    connect_flags: list[int] = []

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(10)

        def broker() -> None:
            try:
                connection, _address = listener.accept()
                with connection, connection.makefile("rb") as stream:
                    connection.settimeout(SEND_TIMEOUT_SECS)
                    packet_type, connect = _read_packet(stream)
                    assert packet_type == 0x10
                    connect_flags.append(connect[7])
                    connection.sendall(b"\x20\x02\x00\x00")  # Successful CONNACK.
                    packet_type, subscribe = _read_packet(stream)
                    assert packet_type == 0x82
                    connection.sendall(b"\x90\x03" + subscribe[:2] + b"\x00")  # SUBACK, QoS 0.
                    for number in range(BURST):
                        connection.sendall(_publish_packet(number))
                    burst_sent.set()
                    connection.settimeout(30)
                    assert _read_packet(stream) == (0xE0, b"")
            except Exception as error:
                errors.append(error)

        worker = threading.Thread(target=broker, daemon=True)
        worker.start()
        handler = MqttHandler()
        handler.init_consumer("telemetry", "127.0.0.1", "user", "password", port=int(listener.getsockname()[1]))
        try:
            numbers = (cast(dict[str, Any], message["data"])["n"] for message in handler.consume())
            assert next(numbers) == 0
            # The caller is busy with the first message and asks for no other until the whole burst is out.
            assert burst_sent.wait(SEND_TIMEOUT_SECS + 5), f"the burst was not read: {errors}"
            assert [next(numbers) for _ in range(BURST - 1)] == list(range(1, BURST))
        finally:
            handler.close_consumer()
            worker.join(timeout=11)

    assert not worker.is_alive()
    assert not errors
    assert connect_flags[0] & 0x02, "the consumer must ask for a clean session"
