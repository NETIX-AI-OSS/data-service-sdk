"""Payload decoding shared by the Kafka and MQTT consumers."""

from __future__ import annotations

import json
from typing import Any

from framework.types import MqttConsumeError, MqttPayloadFormat


def normalize_payload(payload: Any) -> bytes:
    """Return the payload as bytes; None becomes an empty payload."""
    if isinstance(payload, bytes):
        return payload
    if isinstance(payload, bytearray):
        return bytes(payload)
    if payload is None:
        return b""
    return str(payload).encode("utf-8", errors="replace")


# The Kafka error and format types have the same shape, so both consumers can use this result.
def parse_payload(payload: bytes) -> tuple[Any, MqttConsumeError | None, MqttPayloadFormat]:
    """Decode JSON, or return the raw bytes with the reason they could not be decoded."""
    try:
        return json.loads(payload), None, "json"
    except UnicodeDecodeError as error:
        return payload, {"type": "unicode_decode_error", "message": str(error)}, "raw_bytes"
    except json.JSONDecodeError as error:
        return payload, {"type": "json_decode_error", "message": str(error)}, "raw_bytes"
