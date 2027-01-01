# Handler Utilities

## Purpose
Document reusable low-level integrations for DB writes, Kafka IO, and MQTT IO used by handlers and workers.

## Key Classes and Functions
- `data_service_sdk.handlers.utils.db_handler.TableHandler`
- `data_service_sdk.handlers.utils.db_handler.DataHandler`
- `data_service_sdk.handlers.utils.kafka_handler.KafkaHandler`
- `data_service_sdk.handlers.utils.mqtt_handler.MqttHandler`
- `data_service_sdk.handlers.utils.mqtt_client.create_mqtt_client`
- `data_service_sdk.handlers.utils.mqtt_client.MqttPublisher`

`MqttPublisher` starts an asynchronous network loop and keeps retrying broker
connections by default. It checks queued delivery during `publish()` and
`check_health()` and restarts a stalled network loop after 300 seconds without
discarding Paho's queued QoS 1/2 packets. Call `check_health()` from an idle
worker's regular poll loop. Set `MQTT_GIVE_UP_SECS` to a finite number of seconds
to restore the previous fail-after-deadline behavior; `0` means fail on the
first error. Explicit `inf` means retry indefinitely. The older
`MQTT_PUBLISH_GIVE_UP_SECS` and `MQTT_RECONNECT_GIVE_UP_SECS` names remain
supported, with deprecation warnings. The SDK's MQTT consumer uses the same
setting.

The outgoing queue is capped at 4,096 QoS 1/2 packets. `publish()` returns
`None` when it cannot confirm acceptance (for example, QoS 0 while offline,
a full queue, or a socket exception); the caller must retry or persist that
payload. A socket exception can occur after enqueueing, so retries can produce
duplicates and consumers should handle them idempotently. A returned
`MQTTMessageInfo` means Paho accepted the packet, not that the broker
acknowledged it. An offline QoS 1/2 packet can return an info object with
`rc=MQTT_ERR_NO_CONN` while remaining in Paho's queue. Its
`is_published()`/`wait_for_publish()` methods may raise because of that original
return code, even after delivery; `check_health()` tracks it separately. Delivery
across process restarts requires a durable upstream queue; QoS 0 can be lost
during disconnection. `stop()` cancels recovery and disconnects the client.

## Minimal Configuration Example
DB handlers:

```python
from data_service_sdk.handlers.utils.db_handler import TableHandler, DataHandler

table = TableHandler("<user>", "<password>", "<host>", "5432", "dataservice")
_ = table.make_table_if_not_exists(
    "timeseries_values",
    [
        {"col_name": "id", "type": "BIGINT", "pkey": True},
        {"col_name": "timestamp", "type": "BIGINT", "pkey": True},
        {"col_name": "value", "type": "DOUBLE_PRECISION"},
    ],
)

data = DataHandler("<user>", "<password>", "<host>", "5432", "dataservice")
data.set_table("timeseries_values")
data.insert_tsdb([{"id": 1, "timestamp": 1700000000000, "value": 9.2}])
```

Kafka consume envelope (typed by `KafkaConsumedMessage`):

```python
{
    "data": {"k": "v"} | b"raw" | None,
    "metadata": {
        "topic": "...",
        "subscription_topic": "...",
        "partition": 0,
        "offset": 10,
        "timestamp": 1700000000000,
        "timestamp_type": 1,
        "key_text": "device-1",
        "key_bytes_b64": "...",
        "headers": [{"key": "h", "value_text": "v", "value_bytes_b64": "..."}],
        "payload_size_bytes": 12,
        "received_at_ms": 1700000000001,
        "received_at_iso": "2026-01-01T00:00:00+00:00",
        "payload_format": "json" | "raw_bytes",
    },
    "error": {"type": "json_decode_error", "message": "..."} | None,
}
```

Kafka clients use PLAINTEXT by default, including tenant-selected subscription
brokers. For an internal platform broker connection, construct
`PlatformKafkaHandler()` (or `KafkaHandler(use_env_security=True)`) and set
`KAFKA_SECURITY_PROTOCOL=SASL_SSL`, `KAFKA_SASL_MECHANISM` (defaults to `PLAIN`),
`KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`, and `KAFKA_SSL_CAFILE` (path to a
trusted CA bundle). Inject the username and password from a Secret. The TLS
certificate must cover every advertised broker hostname; hostname validation
stays enabled. Only explicitly opted-in handlers use these settings, for
consumers, producers, and offset reads. Never opt a tenant-selected Kafka
subscriber into platform credentials.
Platform handlers require an explicit `SASL_SSL` protocol and complete
credentials and CA configuration before connecting.

MQTT consume envelope (typed by `MqttConsumedMessage`) mirrors the same pattern with MQTT-specific metadata fields.
If MQTT transport settings fail validation during reconfiguration, the previous
consumer stays active. Call `close_consumer()` to stop it explicitly.

From the first message on, a background thread reads the MQTT connection while the
caller works, so a burst is read at once even when handling it takes longer. Messages
wait in order in memory, at most 20,000 of them or 64 MiB. Past either limit the oldest
are dropped and a warning with the count is logged at most once a minute. A single
message larger than 64 MiB is still delivered.
`received_at_ms` and `received_at_iso` are the time the message arrived. Messages still
waiting when the consumer is closed or the process ends are lost, as is normal for QoS 0.

## Known Constraints and Edge Cases
- DB `insert_tsdb` falls back to row-by-row inserts when the database rejects the batch (`IntegrityError`, `DataError`,
  `NotSupportedError`). Rows it still rejects are skipped with a warning; the other rows are inserted.
- DB inserts try up to 3 times on connection errors (`OperationalError`, `InterfaceError`), opening a new session between
  tries, then raise the last error. If the new session cannot be opened, that error is raised at once.
- Apart from the rejected rows and connection errors above, every DB insert error, such as a missing column or
  permission, is raised at once. Handle the exception in the caller.
- When a row-by-row insert raises, the rows before the failing one are already committed. Sending the whole batch again
  can store them twice if the table has no unique key.
- Kafka/MQTT payload parsing attempts JSON first; non-JSON and decode failures are preserved as raw bytes with error metadata.
- Kafka/MQTT producer/consumer usage requires explicit initialization, otherwise runtime errors are raised.
- Kafka metadata includes base64 key/header preservation for non-UTF8 payloads.
