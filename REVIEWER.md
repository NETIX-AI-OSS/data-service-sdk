# Review guide: data-service-sdk

## What this is
Public (AGPL) Python 3.15 library, `uv`-managed, that data-service workers and several backend
services import: Kafka and MQTT consumers and producers, Redis TimeSeries utilities, database
helpers, and Kubernetes worker deployment through k8s-utils-py. Services install it from a git tag
(`data-service-sdk @ git+...@v3.0`), so a bug here lands in every worker on the next pin bump:
silent consumers, unbounded Redis keys, plaintext credentials or a worker deployed without its
organisation.

## Map
- `framework/` the real package; `data_service_sdk/__init__.py` re-exports it under the public name through `_MODULE_ALIASES`
- `framework/handlers/utils/kafka_handler.py` `KafkaHandler`, `PlatformKafkaHandler`; `framework/handlers/utils/mqtt_handler.py` consumer; `framework/handlers/utils/mqtt_client.py` `create_mqtt_client`, `MqttPublisher`
- `framework/handlers/subscription/` consumer factory and manager
- `framework/utils/timeseries.py` `Timeseries` (retention), `framework/utils/redis_timeseries.py` client singleton, `framework/utils/timeseries_manager.py`
- `framework/worker/deployment/deployment_handler.py` `WorkerHandler`; `framework/worker/utils/config_handler.py`
- `framework/types.py` TypedDict contracts; `docs/` the only documentation tree; `CHANGELOG.md`

## Invariants
- INV-1 Both import paths stay importable: every module under `framework/` has a `data_service_sdk.*` entry in `_MODULE_ALIASES`, and no public module, class or function is renamed or removed without a major version. Why: services import both `framework.*` and `data_service_sdk.*` (for example `PlatformKafkaHandler`, `MqttPublishStalledError`, `TimeseriesManger`, `WorkerHandler`). Check: a new file under `framework/` has a matching alias line; `tests/test_protocol_coverage.py` still passes; `rg -n "^def |^class " <changed file>` against the base for removals.
- INV-2 Tenant-configured Kafka clients never read platform credentials. `KafkaHandler()` defaults to `use_env_security=False` and returns no security options; only `PlatformKafkaHandler` reads `KAFKA_SASL_*`, and it requires `KAFKA_SECURITY_PROTOCOL=SASL_SSL`, a CA file and `ssl_check_hostname: True`. Why: a tenant-supplied bootstrap server would otherwise receive the platform SASL password (#33, #35). Check: `rg -n "use_env_security|PlatformKafkaHandler" framework`; the subscription factory still builds plain `KafkaHandler()`.
- INV-3 TLS stays verified by default. `create_mqtt_client` uses `CERT_REQUIRED` unless the caller passes `tls_insecure=True`; `MqttHandler.init_consumer` rejects a CA file without TLS and validates the port before closing the running consumer. Why: verified MQTT TLS was added for consumers in #34. Check: `git diff <base> -- framework/handlers/utils/mqtt_client.py framework/handlers/utils/mqtt_handler.py` adds no `CERT_NONE` path that is on by default.
- INV-4 The MQTT consumer subscribes in `_on_connect` on every successful connect, even when `session_present` is true, and the consumer client keeps `clean_session=True` with a stable `dsdk-` client id. Why: a drop between CONNACK and SUBACK left workers connected but silent until restart (#29); a kept session stays on the broker, which goes on offering it every message, after the process that owned it is gone. Check: the `client.subscribe(` call in `_on_connect` is not made conditional.
- INV-12 The MQTT consumer reads its socket on its own thread, never between the caller's messages, and hands over through `_MessageBuffer`, which stays bounded by count and bytes. Why: brokers close a client that stops reading, so a slow caller lost the rest of each burst. Check: `tests/test_mqtt_consumer_integration.py` passes; only `_wait_for_connection` and `_read_messages` call `client.loop(`.
- INV-5 `MqttPublisher` keeps its locking rules: never hold `_state_lock` across `loop_stop()`, `stop()` takes no SDK lock on the paho thread, the pending queue is bounded by `MAX_PENDING_PUBLISHES`, and recovery is indefinite unless `MQTT_GIVE_UP_SECS` (or a legacy alias) is finite. Why: holding a lock while joining the network thread deadlocks against a paho callback; an unbounded queue grows without limit while offline (#19). Check: read lock scopes in the changed methods of `framework/handlers/utils/mqtt_client.py`.
- INV-6 Every Redis TimeSeries write carries retention: `Timeseries.__init__` creates with `retention_msecs` (default `REDIS_TS_RETENTION_MS`, three hours) and `publish` passes `retention_msecs` on `TS.ADD`. Why: auto-created keys got retention 0 and grew forever (#6). Check: any new `.ts().add(` or `.ts().create(` call in the diff passes `retention_msecs`.
- INV-7 `RedisTimeseries` stays a process singleton built from `REDIS_*` env, keeps socket timeouts, and keeps `_DYNAMIC_STARTUP_NODES = False` for cluster mode. Why: dynamic startup nodes stranded cluster clients on stale pod addresses and wedged workers (#7). Check: `git diff <base> -- framework/utils/redis_timeseries.py`.
- INV-8 Worker deployment keeps its contract: ConfigMap `<base>-<id>-config` with key `config.json` mounted at `/etc/config/` (read by `ConfigHandler.get_config`), `ORGANIZATION_ID` set from `DeployOptions.organization_id` (read by `BaseWorker.organization_id`), and deletes treat a 404 as done. Why: a worker deployed without its `ORGANIZATION_ID` runs with organisation `0`, so its data is attributed to no tenant. Check: `rg -n "ORGANIZATION_ID|config.json|/etc/config" framework`; a new deploy path passes `organization_id`.
- INV-9 k8s-utils-py stays pinned to a tag that works with the locked kubernetes client (`v1.3` for kubernetes 37); bumping either moves both and keeps `tests/test_worker_handler_kubernetes.py` green. Why: v1.0 failed with `spec Field required` on kubernetes 37 (#24). Check: `rg -n "k8s-utils-py|kubernetes" pyproject.toml`.
- INV-10 Never use `eval`, `exec` or dynamic imports on config values. Check: `rg -n "\beval\(|\bexec\(|__import__" framework` prints nothing.
- INV-11 A release moves `version` in `pyproject.toml`, `__version__` in `data_service_sdk/__init__.py`, `uv.lock` and a dated `CHANGELOG.md` section together, tagged `vX.Y` (two components). Fixes land under `## Unreleased` first. Why: consumers pin the tag and read the changelog to bump. Check: `git diff <base> -- pyproject.toml data_service_sdk/__init__.py CHANGELOG.md`.

## Quality checks
- Q-1 Coverage stays at 100% with branch coverage (`pytest.ini`). New code needs tests; `# pragma: no cover` only on live-database or live-cluster paths, as in `framework/handlers/utils/db_handler.py`.
- Q-2 Unit tests mock Kafka, MQTT, Redis, Postgres and Kubernetes; no test connects beyond loopback (`tests/test_mqtt_publisher_integration.py`).
- Q-3 Use module loggers with `%s` arguments, never `print`; do not log passwords or full config dicts that hold credentials.
- Q-4 New handler contracts are typed in `framework/types.py` and exported unchanged through the alias map.
- Q-5 One-line `#` comments; no new module-local readme under `framework/`; docs go under `docs/`.
- Q-6 A new env var gets a safe default and a line in the matching `docs/` page.

## Cross-repo contracts
- Consumers pin a tag: data-service (workers and API), gateway-service, simulator-service and stormbreaker_backend. A breaking change needs a major version and a migration note.
- `SUBSCRIPTION_TYPE` ids and the output controller ids (kafka `"1"`, tsdb `"2"`, api `"3"`, mqtt `"4"`) are stored in data-service rows; never renumber them. This library no longer defines the output ids, but `WorkerHandler.build_full_config` still copies them into `output_handlers_config`.
- Message envelopes (`KafkaConsumedMessage`, `MqttConsumedMessage` with `data`, `metadata`, `error`) are read by data-service workers; adding a key is fine, renaming one is breaking.
- `PlatformKafkaHandler` env names (`KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_*`, `KAFKA_SSL_CAFILE`) and `REDIS_*`, `MQTT_GIVE_UP_SECS` are set by the consumers' Kubernetes ConfigMaps and Secrets.
- k8s-utils-py is another NETIX-AI-OSS library pinned by git tag in `pyproject.toml`.

## Verify
- `uv sync` first.
- `uv run pytest tests/<file>.py --no-cov` one file; `uv run pytest` for the 100% gate.
- `uv run ruff check framework tests` and `uv run ruff format --check framework tests`.
- `uv run mypy --config-file mypy.ini framework tests`.

## Do not flag
- `TimeseriesManger` (sic): a public class name consumers import.
- Broad `except Exception` in handlers: deliberate crash isolation (`BLE001` is ignored in `pyproject.toml`).
- `except AttributeError, TypeError, json.JSONDecodeError:` without parentheses: valid since Python 3.14.
- Commented-out code in the subscription factory: legacy behaviour consumers depend on.
- `ConfigHandler.get_example_config` path: used only by consumer images.
- `uv.lock` churn from Dependabot.
