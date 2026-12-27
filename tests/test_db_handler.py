from __future__ import annotations

# pylint: disable=protected-access
from pathlib import Path
from typing import Any, cast

import pytest
import sqlalchemy
from sqlalchemy.exc import (
    DataError,
    IntegrityError,
    InterfaceError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
)
from sqlalchemy.orm import Session

from framework.handlers.utils import db_handler
from framework.handlers.utils.db_handler import MAX_INSERT_ATTEMPTS, DataHandler


class DummyInsertBuilder:
    label = "INSERT"

    def values(self, row: Any) -> tuple[str, Any]:
        return ("INSERT", row)


class DummyTable:
    def insert(self) -> DummyInsertBuilder:
        return DummyInsertBuilder()


class RecordingSession:
    def __init__(self, behaviors: list[Exception | None] | None = None) -> None:
        self.behaviors = list(behaviors or [])
        self.executed: list[tuple[Any, Any]] = []
        self.commit_calls = 0
        self.rollback_calls = 0
        self.closed = False

    def execute(self, statement: Any, params: Any = None) -> None:
        if self.behaviors:
            exc = self.behaviors.pop(0)
            if exc is not None:
                raise exc
        if isinstance(statement, DummyInsertBuilder):
            self.executed.append((statement.label, params))
        elif isinstance(statement, tuple):
            self.executed.append(statement)
        else:
            self.executed.append((statement, params))

    def commit(self) -> None:
        self.commit_calls += 1

    def rollback(self) -> None:
        self.rollback_calls += 1

    def close(self) -> None:
        self.closed = True


def build_handler(session: RecordingSession) -> DataHandler:
    handler = DataHandler("u", "p", "h", "5432", "db")
    handler.table_name = "tbl"
    handler.table = cast(Any, DummyTable())
    handler.session = cast(Any, session)
    handler.column_list = ["a", "b"]
    return handler


def connection_error() -> OperationalError:
    return OperationalError("", {}, Exception("connection lost"))


def test_insert_tsdb_bulk_trims_unknown_columns_and_commits() -> None:
    session = RecordingSession()
    handler = build_handler(session)

    handler.insert_tsdb([{"a": 1, "b": 2, "c": 9}, {"a": 3, "b": 4}])

    assert session.executed == [("INSERT", [{"a": 1, "b": 2}, {"a": 3, "b": 4}])]
    assert session.commit_calls == 1
    assert session.rollback_calls == 0


@pytest.mark.parametrize("error_type", [IntegrityError, DataError, NotSupportedError])
def test_insert_tsdb_bulk_row_error_falls_back_to_linear(error_type: type[Exception]) -> None:
    session = RecordingSession(behaviors=[error_type("", {}, Exception("err"))])
    handler = build_handler(session)

    handler.insert_tsdb([{"a": 1, "b": 2}, {"a": 3, "b": 4}])

    assert session.rollback_calls == 1
    assert session.commit_calls == 2
    assert session.executed == [("INSERT", {"a": 1, "b": 2}), ("INSERT", {"a": 3, "b": 4})]


def test_insert_tsdb_bulk_data_error_skips_only_the_bad_row(caplog: pytest.LogCaptureFixture) -> None:
    bulk_error = DataError("", {}, Exception("out of range"))
    row_error = DataError("", {}, Exception("out of range"))
    session = RecordingSession(behaviors=[bulk_error, None, row_error, None])
    handler = build_handler(session)

    with caplog.at_level("WARNING"):
        handler.insert_tsdb([{"a": 1, "b": 1}, {"a": 2, "b": 2}, {"a": 3, "b": 3}])

    assert session.executed == [("INSERT", {"a": 1, "b": 1}), ("INSERT", {"a": 3, "b": 3})]
    assert session.commit_calls == 2
    assert session.rollback_calls == 2
    assert caplog.text.count("Bad payload") == 1


@pytest.mark.parametrize("error_type", [OperationalError, InterfaceError])
def test_insert_tsdb_retries_after_connection_error(
    monkeypatch: pytest.MonkeyPatch, error_type: type[Exception]
) -> None:
    failing_session = RecordingSession(behaviors=[error_type("", {}, Exception("connection lost"))])
    recovering_session = RecordingSession()
    handler = build_handler(failing_session)

    monkeypatch.setattr(handler, "_reset_session", lambda: setattr(handler, "session", cast(Any, recovering_session)))

    handler.insert_tsdb([{"a": 9, "b": 8}])

    assert failing_session.rollback_calls == 1
    assert recovering_session.executed == [("INSERT", [{"a": 9, "b": 8}])]
    assert recovering_session.commit_calls == 1


def test_insert_tsdb_linear_accepts_single_mapping() -> None:
    session = RecordingSession()
    handler = build_handler(session)

    handler.insert_tsdb_linear({"a": 1, "b": 2, "extra": 3})

    assert session.executed == [("INSERT", {"a": 1, "b": 2})]
    assert session.commit_calls == 1


@pytest.mark.parametrize(
    ("error", "expected_log"),
    [
        (NotSupportedError("stmt", None, Exception("bad")), "Bad payload"),
        (DataError("stmt", None, Exception("bad")), "Bad payload"),
        (IntegrityError("", {}, Exception("dup")), "Duplicate payload"),
    ],
)
def test_insert_tsdb_linear_skips_bad_row_and_inserts_remaining(
    error: Exception,
    expected_log: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    session = RecordingSession(behaviors=[error, None])
    handler = build_handler(session)

    with caplog.at_level("WARNING"):
        handler.insert_tsdb_linear([{"a": 1, "b": 2}, {"a": 3, "b": 4}])

    assert session.rollback_calls == 1
    assert session.commit_calls == 1
    assert session.executed == [("INSERT", {"a": 3, "b": 4})]
    assert expected_log in caplog.text


def test_insert_tsdb_linear_recovers_from_connection_error_with_partial_row(monkeypatch: pytest.MonkeyPatch) -> None:
    session = RecordingSession(behaviors=[connection_error()])
    handler = build_handler(session)
    reset_calls = 0

    def reset_session() -> None:
        nonlocal reset_calls
        reset_calls += 1

    monkeypatch.setattr(handler, "_reset_session", reset_session)

    handler.insert_tsdb_linear([{"a": 1}])  # missing 'b' exercises partial-column serialization

    assert reset_calls == 1
    assert session.rollback_calls == 1
    assert session.commit_calls == 1
    assert session.executed == [("INSERT", {"a": 1})]


def test_insert_tsdb_linear_retries_only_the_current_row_on_the_new_session(monkeypatch: pytest.MonkeyPatch) -> None:
    failing_session = RecordingSession(behaviors=[None, connection_error()])
    recovering_session = RecordingSession()
    handler = build_handler(failing_session)
    monkeypatch.setattr(handler, "_reset_session", lambda: setattr(handler, "session", cast(Any, recovering_session)))

    handler.insert_tsdb_linear([{"a": 1}, {"a": 2}, {"a": 3}])

    assert failing_session.executed == [("INSERT", {"a": 1})]
    assert recovering_session.executed == [("INSERT", {"a": 2}), ("INSERT", {"a": 3})]


@pytest.mark.parametrize("method", ["insert_tsdb", "insert_tsdb_linear"])
def test_insert_methods_raise_the_last_connection_error_when_attempts_run_out(
    monkeypatch: pytest.MonkeyPatch, method: str
) -> None:
    errors = [connection_error() for _ in range(MAX_INSERT_ATTEMPTS)]
    session = RecordingSession(behaviors=list(errors))
    handler = build_handler(session)
    resets: list[None] = []
    monkeypatch.setattr(handler, "_reset_session", lambda: resets.append(None))

    with pytest.raises(OperationalError) as raised:
        getattr(handler, method)([{"a": 1, "b": 2}])

    assert raised.value is errors[-1]
    assert len(resets) == MAX_INSERT_ATTEMPTS - 1
    assert session.rollback_calls == MAX_INSERT_ATTEMPTS
    assert session.commit_calls == 0


@pytest.mark.parametrize("method", ["insert_tsdb", "insert_tsdb_linear"])
@pytest.mark.parametrize("error", [ProgrammingError("", {}, Exception("no such column")), RuntimeError("boom")])
def test_insert_methods_raise_other_errors_without_a_reset(
    monkeypatch: pytest.MonkeyPatch, method: str, error: Exception
) -> None:
    session = RecordingSession(behaviors=[error])
    handler = build_handler(session)
    resets: list[None] = []
    monkeypatch.setattr(handler, "_reset_session", lambda: resets.append(None))

    with pytest.raises(type(error)) as raised:
        getattr(handler, method)([{"a": 1, "b": 2}])

    assert raised.value is error
    assert not resets
    assert session.rollback_calls == 1
    assert session.commit_calls == 0


@pytest.mark.parametrize("method", ["insert_tsdb", "insert_tsdb_linear"])
@pytest.mark.parametrize("error_type", [IntegrityError, DataError, NotSupportedError])
def test_insert_methods_raise_a_failed_reconnect_of_any_error_class(
    monkeypatch: pytest.MonkeyPatch, method: str, error_type: type[Exception]
) -> None:
    session = RecordingSession(behaviors=[connection_error()])
    handler = build_handler(session)
    reconnect_error = error_type("", {}, Exception("reconnect failed"))

    def fail_reset() -> None:
        raise reconnect_error

    monkeypatch.setattr(handler, "_reset_session", fail_reset)

    with pytest.raises(error_type) as raised:
        getattr(handler, method)([{"a": 1, "b": 2}])

    assert raised.value is reconnect_error
    assert not session.executed


def test_set_table_disposes_its_engine_when_the_table_cannot_be_read(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = sqlalchemy.create_engine("sqlite://")
    disposed: list[None] = []
    monkeypatch.setattr(engine, "dispose", lambda: disposed.append(None))
    monkeypatch.setattr(db_handler, "create_engine", lambda _url: engine)
    handler = DataHandler("u", "p", "h", "5432", "db")

    with pytest.raises(KeyError):
        handler.set_table("missing")

    assert len(disposed) == 1
    assert handler.session is None
    monkeypatch.undo()
    engine.dispose()


def test_close_without_a_session_does_nothing() -> None:
    DataHandler("u", "p", "h", "5432", "db").close()


def test_reset_session_disposes_the_engine_set_table_created(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    events: list[str] = []
    monkeypatch.setattr(db_handler, "sleep", lambda _seconds: None)
    handler = DataHandler("u", "p", "h", "5432", "db")
    handler.db_string = f"sqlite:///{tmp_path / 'test.db'}"
    setup_engine = sqlalchemy.create_engine(handler.db_string)
    with setup_engine.begin() as connection:
        connection.execute(sqlalchemy.text("CREATE TABLE tbl (a INTEGER, b INTEGER)"))
    setup_engine.dispose()
    handler.set_table("tbl")
    old_session, old_engine = handler.session, handler._engine
    assert old_session is not None
    assert old_engine is not None
    close_session, dispose_engine = old_session.close, old_engine.dispose

    def record_close() -> None:
        events.append("session closed")
        close_session()

    def record_dispose() -> None:
        events.append("engine disposed")
        dispose_engine()

    monkeypatch.setattr(old_session, "close", record_close)
    monkeypatch.setattr(old_engine, "dispose", record_dispose)

    handler._reset_session()

    assert events == ["session closed", "engine disposed"]
    assert handler.session is not None
    assert handler._engine is not None
    assert handler.session.get_bind() is not old_engine
    handler.insert_tsdb([{"a": 1, "b": 2}])
    assert handler.query_table("SELECT a, b FROM tbl") == [(1, 2)]
    handler.close()


def test_reset_session_leaves_an_engine_it_does_not_own(monkeypatch: pytest.MonkeyPatch) -> None:
    shared_engine = sqlalchemy.create_engine("sqlite://")
    disposed: list[None] = []
    tables_set: list[str] = []
    monkeypatch.setattr(shared_engine, "dispose", lambda: disposed.append(None))
    monkeypatch.setattr(db_handler, "sleep", lambda _seconds: None)
    handler = build_handler(RecordingSession())
    handler.session = Session(bind=shared_engine)
    monkeypatch.setattr(handler, "set_table", tables_set.append)

    handler._reset_session()

    assert not disposed
    assert tables_set == ["tbl"]


def test_reset_session_requires_a_table_name(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(db_handler, "sleep", lambda _seconds: None)

    with pytest.raises(RuntimeError, match="Table name not initialized"):
        DataHandler("u", "p", "h", "5432", "db")._reset_session()


@pytest.mark.parametrize("method", ["insert_tsdb", "insert_tsdb_linear"])
def test_insert_methods_return_early_on_empty_input(method: str) -> None:
    session = RecordingSession()
    handler = build_handler(session)

    getattr(handler, method)([])

    assert not session.executed
    assert session.commit_calls == 0


@pytest.mark.parametrize("method", ["insert_tsdb", "insert_tsdb_linear"])
@pytest.mark.parametrize("missing_attr", ["session", "table"])
def test_insert_methods_require_initialized_session_and_table(method: str, missing_attr: str) -> None:
    handler = build_handler(RecordingSession())
    setattr(handler, missing_attr, None)

    with pytest.raises(RuntimeError, match="not initialized"):
        getattr(handler, method)([{"a": 1}])
