# Changelog

> Reconstructed from git history on 2026-09-14. Entries before this date were derived from
> commit subjects between release tags rather than written at release time, so they summarise
> what changed but may not capture every user-visible detail. Entries from the next release
> onward are written as part of the release.

This project uses two-component release tags (`v1.5`) and three-component package versions
(`1.5.0`); the two refer to the same release.

## 3.0.0: 2027-01-01 (tag `v3.0`)

### Changed: BREAKING

- Requires Python 3.15 or newer.
- **Migration note:** A service on 3.14 has to move to 3.15, including `requires-python` in its `pyproject.toml`, before
  it can take this release, or stay pinned on tag `v2.0`. No import, class or function changes.
- The MQTT consumer asks for a clean session. It subscribes with QoS 0, so a kept session did not protect messages sent
  while it was away, but each restarted process left one behind on the broker, which kept offering it every message
  until the session expired.
- **Migration note:** Nothing to change. Messages published while a consumer is disconnected are not delivered after it
  reconnects. MQTT never promised them at QoS 0, but a broker may have queued some for the kept session.

### Changed

- `received_at_ms` and `received_at_iso` of an MQTT message are the time it arrived, not the time the caller read it.

### Fixed

- The MQTT consumer no longer loses the rest of a burst when the caller is slow. It read its connection only between
  messages, so a broker that closes clients which stop reading disconnected it. A background thread now reads while the
  caller works. Up to 20,000 messages or 64 MiB wait in memory; past that the oldest are dropped with a warning.

## 2.0.0: 2026-12-31 (tag `v2.0`)

### Removed: BREAKING

- Removed unused legacy modules and their `data_service_sdk.*` aliases:
  `framework.handlers.input.*`, `framework.utils.expression`,
  `framework.handlers.output.*`, and `framework.worker.state_handler.*`, along
  with their unused `transitions` and `requests` runtime dependencies.
- **Migration note:** Consumers that still import any of the removed modules should stay
  pinned on tag `v1.10`, or switch to the direct low-level utilities that remain supported
  (`handlers.utils.db_handler`, `handlers.utils.kafka_handler`,
  `handlers.utils.mqtt_handler`, `handlers.utils.mqtt_client`,
  `handlers.subscription.manager`, and `utils.timeseries` / `utils.timeseries_manager`).
  `WorkerHandler.build_full_config` intentionally continues serializing the caller's
  worker `input_controller_type` and `output_handlers_config` keys into `config.json`, as
  worker runtimes consume that configuration schema directly without importing the removed
  SDK controller modules.

### Added

- `DataHandler.close()` closes the session and disposes the engine that `set_table` created.

### Changed

- `DataHandler.insert_tsdb` and `insert_tsdb_linear` now raise errors that persist, where before the call
  never returned. Callers must handle the exception.
- Rows the database rejects as invalid (`DataError`) are skipped with a warning, like rows it reports as unsupported.
  The other rows in the batch are still inserted.

### Fixed

- `DataHandler` inserts no longer retry forever. Connection errors (`OperationalError`, `InterfaceError`) are tried up to
  3 times in total, and a failed reconnect is raised at once, whatever its class. Rows the database rejects
  (`IntegrityError`, `DataError`, `NotSupportedError`) are not raised: a rejected batch is inserted row by row, and a
  rejected row is skipped with a warning. Any other error is raised at once.
- `DataHandler` disposes the engine it created when it reconnects, instead of leaving its connections open. An engine
  supplied by the caller is left alone.

### Security

- `ConfigHandler` no longer writes whole configs, which can hold credentials, to the debug log.

## 1.10.0: 2026-12-23 (tag `v1.10`)

### Added

- `REDIS_USERNAME` signs in to Redis as that ACL user. Unset, the password authenticates as the default user, as
  before.

### Fixed

- `Timeseries.redis_timeseries_producer` and `TimeseriesQuery.redis_timeseries` now resolve the
  shared Redis client lazily on first attribute access instead of at module import time, avoiding
  import-time `RedisClusterUnreachableError` failures when Redis is transiently unreachable.

## 1.9.0: 2026-12-10 (tag `v1.9`)

No change to SDK code; upgrading from 1.8.0 needs no action.

### Changed

- Pins k8s-utils-py v1.3 (maintenance release; no library change from v1.2).
- Runtime dependency minimums are back to the 1.8.0 values (`redis[hiredis]>=5.0.1`,
  `kafka-python>=2.3.2`, `sqlalchemy>=2.0.30`, `kubernetes>=28.1.0`, `paho-mqtt>=2.0,<3`). Grouped
  Dependabot updates after 1.8.0 had raised them to the newest releases, which would have forced
  every client onto those versions. kafka-python 3 in particular conflicts with clients that cap
  it below 3, and the SDK uses no API that needs the newer versions.

## 1.8.0: 2026-11-29 (tag `v1.8`)

### Fixed

- MQTT consumer now re-subscribes on every connect, including when the broker resumes a persistent
  session. A connection that dropped between CONNACK and SUBACK used to leave the worker connected
  to a session with no subscriptions, receiving nothing until its pod was restarted.

## 1.7.0: 2026-10-14 (tag `v1.7`)

### Fixed

- `WorkerHandler.deploy` works with kubernetes 37. The SDK now pins k8s-utils-py v1.2, which
  builds `V1Deployment` whole and keeps the ConfigMap namespace in `metadata`. k8s-utils-py v1.0
  failed on 37's pydantic client with `spec Field required` and
  `body.namespace Extra inputs are not permitted`.

### Changed

- Worker deployment is also tested through the real k8s-utils-py and kubernetes client classes,
  with only the HTTP pool stubbed.
- The dev lock moves to kubernetes 37.0.1.

## 1.6.0: 2026-09-27 (tag `v1.6`)

### Added

- A shared paho v2 MQTT client factory and long-lived publisher that recovers indefinitely by
  default. Recovery is bounded by `MQTT_GIVE_UP_SECS`; `MQTT_PUBLISH_GIVE_UP_SECS` and
  `MQTT_RECONNECT_GIVE_UP_SECS` remain as deprecated aliases.

### Changed

- Requires paho-mqtt `>=2,<3`.
- Collapsed multi-line comments to single-line across the package.
- Cleaned up docs, license headers and docstrings.
- CI: migrated `ubuntu-latest` jobs to the `build-only` runner.

## 1.5.0: 2026-08-15 (tag `v1.5`)

### Fixed

- Redis cluster clients no longer strand on stale node addresses after a topology change.

## 1.4.0: 2026-07-16 (tag `v1.4`)

### Added

- `Timeseries.delete()` and `Timeseries.delete_by_id()`.
- An environment-driven default retention for timeseries keys.

### Fixed

- Retention is now carried on `TS.ADD`, so auto-created keys are never left unbounded.
- Aligned `DummyTimeseries` attribute types with `Timeseries.retention_msecs` for mypy.

### Changed

- Declared the project venv for pyright in `pyproject.toml`.
- Added a mypy pre-commit hook.
- Added explicit workflow permissions to CI (security hardening).

## 1.3.0: 2026-06-12 (tag `v1.3`)

### Fixed

- The MQTT consumer reconnects with backoff and gives up loudly rather than silently.

### Changed

- Kafka and MQTT handlers access message attributes directly instead of via redundant `getattr`.
- Dropped black; formatting is ruff-only.
- Removed redundant int casts flagged by CI mypy.

## 1.2.0: 2026-03-23 (tag `v1.2`)

### Changed

- The MQTT handler reuses client instances and manages connections more carefully.
- Coverage configuration omits test files from coverage reports.

## 1.1.0: 2026-03-23 (tag `v1.1`)

### Changed

- MQTT message retention is set to true in the consumer.

## 1.0.0: 2026-03-16 (tag `v1.0`)

- Initial open-source release.
