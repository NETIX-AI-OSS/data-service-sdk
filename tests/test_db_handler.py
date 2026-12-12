from __future__ import annotations

from typing import Any, cast

import pytest
from sqlalchemy.exc import IntegrityError, NotSupportedError

from framework.handlers.utils.db_handler import DataHandler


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


def test_insert_tsdb_bulk_trims_unknown_columns_and_commits() -> None:
    session = RecordingSession()
    handler = build_handler(session)

    handler.insert_tsdb([{"a": 1, "b": 2, "c": 9}, {"a": 3, "b": 4}])

    assert session.executed == [("INSERT", [{"a": 1, "b": 2}, {"a": 3, "b": 4}])]
    assert session.commit_calls == 1
    assert session.rollback_calls == 0


def test_insert_tsdb_bulk_integrity_error_falls_back_to_linear() -> None:
    session = RecordingSession(behaviors=[IntegrityError("", {}, Exception("err"))])
    handler = build_handler(session)

    handler.insert_tsdb([{"a": 1, "b": 2}, {"a": 3, "b": 4}])

    assert session.rollback_calls == 1
    assert session.commit_calls == 2
    assert session.executed == [("INSERT", {"a": 1, "b": 2}), ("INSERT", {"a": 3, "b": 4})]


def test_insert_tsdb_retries_after_generic_error(monkeypatch: pytest.MonkeyPatch) -> None:
    failing_session = RecordingSession(behaviors=[RuntimeError("fail")])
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


def test_insert_tsdb_linear_recovers_from_exception_with_partial_row(monkeypatch: pytest.MonkeyPatch) -> None:
    session = RecordingSession(behaviors=[RuntimeError("boom")])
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
