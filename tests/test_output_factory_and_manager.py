from __future__ import annotations

# pylint: disable=no-member
from typing import Any, cast

import pytest

from framework.handlers.output import factory as output_factory
from framework.handlers.output.manager import OutputManager
from framework.handlers.output.type import OUTPUT_CONTROLLER_TYPE


class DummyController:
    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config

    def produce(self, msg: Any) -> None:
        _ = msg


class DummyMqttHandler:
    def __init__(self) -> None:
        self.init_args: tuple[str, str, str, str] | None = None

    def init_producer(self, topic: str, host: str, user: str, password: str) -> None:
        self.init_args = (topic, host, user, password)

    def produce(self, msg: Any) -> None:
        _ = msg


@pytest.mark.parametrize(
    ("controller_key", "module_attr", "class_name", "config"),
    [
        ("kafka", "kafka_controller", "KafkaOutputController", {"bootstrap_servers": "b", "topic": "t"}),
        (
            "tsdb",
            "tsdb_controller",
            "TsdbOutputController",
            {
                "user": "u",
                "password": "p",
                "host": "h",
                "port": "5432",
                "db": "d",
                "table_name": "tbl",
                "table_schema": [],
            },
        ),
        ("api", "api_controller", "ApiOutputController", {"url": "u", "url_batch": "ub", "timeout": 1.0}),
    ],
)
def test_output_factory_creates_typed_controllers(
    monkeypatch: pytest.MonkeyPatch,
    controller_key: str,
    module_attr: str,
    class_name: str,
    config: dict[str, Any],
) -> None:
    monkeypatch.setattr(getattr(output_factory, module_attr), class_name, DummyController)

    controller = output_factory.Factory.get_output_controller(OUTPUT_CONTROLLER_TYPE[controller_key], config)

    assert isinstance(controller, DummyController)
    assert controller.config == config


def test_output_factory_creates_mqtt_controller(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(output_factory, "MqttHandler", DummyMqttHandler)

    config: dict[str, Any] = {"topic": "t", "host": "h", "user": "u", "password": "p"}
    controller = cast(
        DummyMqttHandler, output_factory.Factory.get_output_controller(OUTPUT_CONTROLLER_TYPE["mqtt"], config)
    )

    assert controller.init_args == ("t", "h", "u", "p")


def test_output_factory_unknown_returns_none() -> None:
    assert output_factory.Factory.get_output_controller("unknown", {}) is None


@pytest.mark.parametrize("missing_field", ["topic", "host", "user", "password"])
def test_output_factory_mqtt_missing_field_raises(missing_field: str) -> None:
    config = {"topic": "t", "host": "h", "user": "u", "password": "p"}
    del config[missing_field]
    with pytest.raises(ValueError, match=missing_field):
        output_factory.Factory.get_output_controller(OUTPUT_CONTROLLER_TYPE["mqtt"], config)


def test_output_manager_fans_out_produce_and_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    delivered: list[tuple[str, Any]] = []

    class DummyProducer:
        def __init__(self, name: str) -> None:
            self.name = name

        def produce(self, msg: Any) -> None:
            delivered.append((self.name, msg))

    monkeypatch.setattr(
        output_factory.Factory,
        "get_output_controller",
        lambda controller_type, _cfg: DummyProducer(controller_type),
    )

    manager = OutputManager()
    manager.init_manager([{"config": {"type": "a"}}, {"config": {"type": "b"}}])
    manager.produce({"id": 1})
    manager.batch_produce([{"id": 2}, {"id": 3}])

    assert len(manager.output_controller_list) == 2
    assert delivered == [
        ("a", {"id": 1}),
        ("b", {"id": 1}),
        ("a", {"id": 2}),
        ("a", {"id": 3}),
        ("b", {"id": 2}),
        ("b", {"id": 3}),
    ]


def test_output_manager_rejects_unknown_type(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(output_factory.Factory, "get_output_controller", lambda *_args, **_kwargs: None)

    with pytest.raises(ValueError, match="Unknown output controller type"):
        OutputManager().get_controller({"type": "unknown"})
