from __future__ import annotations

# pylint: disable=no-member
from typing import Any, cast

import pytest

from framework.handlers.output import api_controller, kafka_controller, tsdb_controller
from framework.types import TsdbOutputConfig

TSDB_CONFIG: TsdbOutputConfig = {
    "user": "u",
    "password": "p",
    "host": "h",
    "port": "5432",
    "db": "d",
    "table_name": "tbl",
    "table_schema": [],
}


class DummyKafkaHandler:
    def __init__(self, *, fail_produce: bool = False) -> None:
        self.fail_produce = fail_produce
        self.produced: list[Any] = []
        self.flushed = False
        self.topic_name: str | None = None
        self.bootstrap_servers: str | None = None

    def init_producer(self, topic_name: str, bootstrap_servers: str) -> None:
        self.topic_name = topic_name
        self.bootstrap_servers = bootstrap_servers

    def produce(self, key: str, value: Any) -> None:
        if self.fail_produce:
            raise RuntimeError("boom")
        self.produced.append((key, value))

    def flush(self) -> None:
        self.flushed = True


class DummyTableHandler:
    calls: list[tuple[tuple[Any, ...], str, Any]] = []  # noqa: RUF012

    def __init__(self, *args: Any) -> None:
        self.conn_args = args

    def make_table_if_not_exists(self, table_name: str, schema: Any) -> None:
        self.calls.append((self.conn_args, table_name, schema))


class DummyDataHandler:
    created = 0
    fail_insert = False
    fail_set_table = False

    def __init__(self, *_args: Any) -> None:
        DummyDataHandler.created += 1
        self.closed = False
        self.tables_set: list[str] = []
        self.inserted: list[Any] = []

    def set_table(self, table_name: str) -> None:
        if self.fail_set_table:
            raise RuntimeError("cannot connect")
        self.tables_set.append(table_name)

    def insert_tsdb(self, msgs: Any) -> None:
        if self.fail_insert:
            raise RuntimeError("db down")
        self.inserted.append(msgs)

    def close(self) -> None:
        self.closed = True


def _setup_tsdb(monkeypatch: pytest.MonkeyPatch, *, fail_insert: bool = False) -> tsdb_controller.TsdbOutputController:
    DummyTableHandler.calls = []
    DummyDataHandler.created = 0
    DummyDataHandler.fail_insert = fail_insert
    DummyDataHandler.fail_set_table = False
    monkeypatch.setattr(tsdb_controller, "TableHandler", DummyTableHandler)
    monkeypatch.setattr(tsdb_controller, "DataHandler", DummyDataHandler)
    return tsdb_controller.TsdbOutputController(TSDB_CONFIG)


def test_kafka_output_controller_produce_and_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(kafka_controller, "KafkaHandler", DummyKafkaHandler)
    controller = kafka_controller.KafkaOutputController({"bootstrap_servers": "b", "topic": "t"})

    controller.produce({"id": 1, "v": "x"})
    controller.batch_produce([{"id": 2}, {"id": 3}])

    handler = cast(DummyKafkaHandler, controller.kafka_handler)
    assert (handler.topic_name, handler.bootstrap_servers) == ("t", "b")
    assert handler.produced == [("1", {"id": 1, "v": "x"}), ("2", {"id": 2}), ("3", {"id": 3})]
    assert handler.flushed is True


def test_kafka_output_controller_logs_errors_and_skips_flush(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(kafka_controller, "KafkaHandler", lambda: DummyKafkaHandler(fail_produce=True))
    controller = kafka_controller.KafkaOutputController({"bootstrap_servers": "b", "topic": "t"})

    with caplog.at_level("ERROR"):
        controller.produce({"id": 1})
        controller.batch_produce([{"id": 2}])

    handler = cast(DummyKafkaHandler, controller.kafka_handler)
    assert handler.flushed is False
    assert caplog.text.count("boom") == 2


def test_api_output_controller_posts(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict[str, Any]] = []

    def fake_post(url: str, json: Any, timeout: float) -> str:
        calls.append({"url": url, "json": json, "timeout": timeout})
        return "ok"

    monkeypatch.setattr(api_controller.requests, "post", fake_post)
    controller = api_controller.ApiOutputController({"url": "u", "url_batch": "ub", "timeout": 1.5})

    controller.produce({"id": 1})
    controller.batch_produce([{"id": 2}])

    assert calls == [
        {"url": "u", "json": {"id": 1}, "timeout": 1.5},
        {"url": "ub", "json": [{"id": 2}], "timeout": 1.5},
    ]


def test_api_output_controller_logs_errors(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    attempted: list[str] = []

    def fake_post(url: str, json: Any, timeout: float) -> None:
        _ = (json, timeout)
        attempted.append(url)
        raise RuntimeError("network fail")

    monkeypatch.setattr(api_controller.requests, "post", fake_post)
    controller = api_controller.ApiOutputController({"url": "u", "url_batch": "ub", "timeout": 1.5})

    with caplog.at_level("ERROR"):
        controller.produce({"id": 1})
        controller.batch_produce([{"id": 2}])

    assert attempted == ["u", "ub"]
    assert caplog.text.count("network fail") == 2


def test_tsdb_output_controller_initializes_table_and_inserts(monkeypatch: pytest.MonkeyPatch) -> None:
    controller = _setup_tsdb(monkeypatch)

    controller.produce({"id": 1})
    controller.batch_produce([{"id": 2}, {"id": 3}])

    assert DummyTableHandler.calls == [(("u", "p", "h", "5432", "d"), "tbl", [])]
    data_handler = cast(DummyDataHandler, controller.data_handler)
    assert data_handler.tables_set == ["tbl"]
    assert data_handler.inserted == [[{"id": 1}], [{"id": 2}, {"id": 3}]]


def test_tsdb_output_controller_reinitializes_on_produce_error_only(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    controller = _setup_tsdb(monkeypatch, fail_insert=True)

    with caplog.at_level("ERROR"):
        controller.produce({"id": 1})
        assert DummyDataHandler.created == 2
        assert cast(DummyDataHandler, controller.data_handler).tables_set == ["tbl"]

        controller.batch_produce([{"id": 2}])
        assert DummyDataHandler.created == 2

    assert caplog.text.count("db down") == 2


def test_tsdb_output_controller_closes_the_handler_it_replaces(monkeypatch: pytest.MonkeyPatch) -> None:
    controller = _setup_tsdb(monkeypatch, fail_insert=True)
    first: Any = controller.data_handler

    controller.produce({"id": 1})

    assert controller.data_handler is not first
    assert first.closed
    assert not cast(DummyDataHandler, controller.data_handler).closed


def test_tsdb_output_controller_keeps_its_handler_when_the_new_one_cannot_connect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    controller = _setup_tsdb(monkeypatch, fail_insert=True)
    first: Any = controller.data_handler
    monkeypatch.setattr(DummyDataHandler, "fail_set_table", True)

    with pytest.raises(RuntimeError, match="cannot connect"):
        controller.produce({"id": 1})

    assert not first.closed
    assert controller.data_handler is first
