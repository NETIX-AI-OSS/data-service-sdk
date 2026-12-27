from __future__ import annotations

import io
import json
from types import SimpleNamespace
from typing import Any, cast

import pytest
from kubernetes.client import ApiException

from framework.worker import base_worker
from framework.worker.deployment import deployment_handler
from framework.worker.state_handler import state_handler
from framework.worker.utils import config_handler


class DummyTimeseries:
    def __init__(self) -> None:
        self.values: list[Any] = []

    def get_last_n(self, _count: int) -> list[Any]:
        return self.values[-1:] if self.values else []

    def add(self, value: Any) -> None:
        self.values.append((0, value))


class DummyTimeseriesManager:
    def __init__(self) -> None:
        self.created: dict[str, DummyTimeseries] = {}

    def get_timeseries_create_if_not_present(self, ts_id: str) -> DummyTimeseries:
        return self.created.setdefault(ts_id, DummyTimeseries())


@pytest.fixture(name="state_manager")
def state_manager_fixture(monkeypatch: pytest.MonkeyPatch) -> DummyTimeseriesManager:
    manager = DummyTimeseriesManager()
    monkeypatch.setattr(state_handler, "TimeseriesManger", lambda: manager)
    monkeypatch.setattr(state_handler.StateHandler, "timeseries_manager", cast(Any, manager))
    return manager


def _make_worker(
    worker_id: int = 1,
    *,
    output: bool = False,
    outputs: list[dict[str, Any]] | None = None,
    **overrides: Any,
) -> Any:
    output_objs = [SimpleNamespace(config=cfg) for cfg in (outputs or [])]
    config: dict[str, Any] = {"output": output}
    if output:
        config["output_config"] = {"output_handlers_config": []}
    fields: dict[str, Any] = {
        "id": worker_id,
        "input_type": SimpleNamespace(input_id_internal="input"),
        "output_destinations": SimpleNamespace(all=lambda: output_objs),
        "config": config,
        "full_config": {},
        "image": "",
        "command": "",
        "namespace": "",
        "type": SimpleNamespace(image="type-img", command="type-cmd --run", namespace="type-ns"),
    }
    fields.update(overrides)
    return SimpleNamespace(**fields)


def test_state_handler_get_default_and_roundtrip(state_manager: DummyTimeseriesManager) -> None:
    handler = state_handler.StateHandler()

    assert handler.get_state("worker", "state", default=0) == 0
    handler.set_state("worker", "state", 123)
    assert handler.get_state("worker", "state", default=0) == 123
    assert "worker/state" in state_manager.created


def test_worker_offset_handler_returns_current_ms_and_persists(
    monkeypatch: pytest.MonkeyPatch,
    state_manager: DummyTimeseriesManager,
) -> None:
    monkeypatch.setattr(state_handler.time, "time", lambda: 1700.123)
    monkeypatch.setattr(state_handler.WorkerOffsetHandler, "state_handler", state_handler.StateHandler())
    offset_handler = state_handler.WorkerOffsetHandler()

    now_ms = offset_handler.get_offset("worker", retention_ts_sec=60)
    assert now_ms == 1700123
    offset_handler.set_offset("worker", now_ms + 5)

    assert state_manager.created["worker/worker_offset_timestamp"].values == [(0, 1700128)]


def test_config_handler_reads_config(monkeypatch: pytest.MonkeyPatch) -> None:
    data = {"a": 1}
    monkeypatch.setattr("builtins.open", lambda *_a, **_kw: io.StringIO(json.dumps(data)))

    assert config_handler.ConfigHandler.get_config("config.json") == data
    assert config_handler.ConfigHandler.get_example_config("config.json") == data


@pytest.mark.parametrize("method", ["get_config", "get_example_config"])
def test_config_handler_does_not_log_config_values(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, method: str
) -> None:
    data = {"password": "not-a-real-password"}
    monkeypatch.setattr("builtins.open", lambda *_a, **_kw: io.StringIO(json.dumps(data)))

    with caplog.at_level("DEBUG"):
        assert getattr(config_handler.ConfigHandler, method)("config.json") == data

    assert "not-a-real-password" not in caplog.text


def test_base_worker_config_and_abstract_loop() -> None:
    class DemoWorker(base_worker.BaseWorker):
        def loop(self) -> None:
            return None

    worker = DemoWorker()
    worker.set_config({"a": 1})
    assert worker.config == {"a": 1}

    with pytest.raises(NotImplementedError):
        base_worker.BaseWorker.loop(object())  # type: ignore[arg-type]


def test_worker_handler_builds_full_config_without_mutating_source() -> None:
    worker = _make_worker(1, output=True, outputs=[{"k": "v"}])
    full_config = deployment_handler.WorkerHandler.build_full_config(worker)

    assert full_config["input_controller_type"] == "input"
    assert full_config["output_config"]["output_handlers_config"] == [{"k": "v"}]
    assert "input_controller_type" not in worker.config
    assert worker.config["output_config"]["output_handlers_config"] == []
    assert deployment_handler.WorkerHandler.get_worker_name(worker) == "worker-1"
    assert deployment_handler.WorkerHandler.get_config_map_name(worker) == "worker-1-config"


def test_worker_handler_deploy_update_delete_and_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[tuple[str, Any]] = []

    class DummyApiException(Exception):
        def __init__(self, body: str) -> None:
            super().__init__(body)
            self.body = body

    class DummyDeployment:
        def __init__(self, app_name: str, namespace: str, sa_enabled: bool, config_file: str) -> None:
            events.append(("deploy_init", (app_name, namespace, sa_enabled, config_file)))
            self.delete_calls = 0

        def add_env_from(self, env_from: str) -> None:
            events.append(("env_from", env_from))

        def create(self, **kwargs: Any) -> None:
            events.append(("deploy_create", kwargs))

        def update(self, **kwargs: Any) -> None:
            events.append(("deploy_update", kwargs))

        def delete(self) -> None:
            self.delete_calls += 1
            events.append(("deploy_delete", self.delete_calls))
            if self.delete_calls == 1:
                raise DummyApiException(json.dumps({"code": 500}))

    class DummyConfigMap:
        def __init__(self, name: str, sa_enabled: bool, namespace: str, config_file: str) -> None:
            events.append(("cm_init", (name, sa_enabled, namespace, config_file)))
            self.delete_calls = 0

        def create(self, filename: str, content: str) -> None:
            events.append(("cm_create", (filename, json.loads(content))))

        def update(self, filename: str, content: str) -> None:
            events.append(("cm_update", (filename, json.loads(content))))

        def delete(self) -> None:
            self.delete_calls += 1
            events.append(("cm_delete", self.delete_calls))
            if self.delete_calls == 1:
                raise DummyApiException(json.dumps({"code": 500}))
            raise DummyApiException(json.dumps({"code": 404}))

    monkeypatch.setattr(deployment_handler, "ApiException", DummyApiException)
    monkeypatch.setattr(deployment_handler, "Deployment", DummyDeployment)
    monkeypatch.setattr(deployment_handler, "ConfigMap", DummyConfigMap)

    worker = _make_worker(2)
    deployment_handler.WorkerHandler.deploy(worker)
    deployment_handler.WorkerHandler.deploy(worker, deployment_handler.WorkerHandler.DeployOptions(update=True))
    deployment_handler.WorkerHandler.update(worker)
    deployment_handler.WorkerHandler.check(worker)

    # Explicit worker overrides must not be overwritten by worker.type defaults
    custom = _make_worker(3, image="custom:1", command="custom-cmd", namespace="custom-ns")
    deployment_handler.WorkerHandler.deploy(custom)
    assert (custom.image, custom.command, custom.namespace) == ("custom:1", "custom-cmd", "custom-ns")

    assert ("env_from", "data-configmap") in events
    assert events.count(("deploy_delete", 1)) == 1
    assert events.count(("deploy_delete", 2)) == 1
    assert events.count(("cm_delete", 1)) == 1
    assert events.count(("cm_delete", 2)) == 1


@pytest.mark.parametrize(
    ("error", "expected_calls", "expected_exc"),
    [
        (None, 1, None),
        (ApiException(status=404), 1, None),
        (ApiException(status=500), deployment_handler.WorkerHandler.DELETE_MAX_ATTEMPTS, ApiException),
        (RuntimeError("boom"), 1, RuntimeError),
    ],
)
def test_worker_handler_delete_config_retry_and_error_handling(
    monkeypatch: pytest.MonkeyPatch,
    error: Exception | None,
    expected_calls: int,
    expected_exc: type[Exception] | None,
) -> None:
    if isinstance(error, ApiException):
        error.body = json.dumps({"code": error.status})
    calls = 0

    class DummyConfigMap:
        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            return None

        def delete(self) -> None:
            nonlocal calls
            calls += 1
            if error is not None:
                raise error

    monkeypatch.setattr(deployment_handler, "ConfigMap", DummyConfigMap)
    worker = _make_worker(5, namespace="ns")

    if expected_exc is None:
        deployment_handler.WorkerHandler.delete_config(worker)
    else:
        with pytest.raises(expected_exc):
            deployment_handler.WorkerHandler.delete_config(worker)

    assert calls == expected_calls


@pytest.mark.parametrize("body", [None, "not-json"])
def test_worker_handler_is_not_found_error_handles_invalid_body(body: str | None) -> None:
    error = ApiException(status=500)
    error.body = body
    is_not_found = deployment_handler.WorkerHandler._is_not_found_error  # pylint: disable=protected-access
    assert is_not_found(error) is False
