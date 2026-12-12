from __future__ import annotations

# pylint: disable=too-many-arguments,too-many-positional-arguments
from typing import Any

import pytest
from redis import ResponseError

from framework.utils import timeseries
from framework.utils.timeseries import AggregationMethod, Timeseries, TimeseriesQuery
from framework.utils.timeseries_manager import TimeseriesManger


class DummyRedisTS:
    GET_VALUE: Any = (1, 2)
    REVRANGE_VALUES: tuple[Any, ...] = ((1, 10), (2, 20))

    def __init__(self) -> None:
        self.created: list[dict[str, Any]] = []
        self.added: list[dict[str, Any]] = []
        self.revrange_calls: list[dict[str, Any]] = []
        self.get_calls: list[Any] = []
        self.raise_on_create = False
        self.raise_on_add = False

    def create(self, key: str, retention_msecs: int, labels: dict[str, str], duplicate_policy: str) -> None:
        if self.raise_on_create:
            raise ResponseError("exists")
        self.created.append({"key": key, "retention": retention_msecs, "labels": labels, "policy": duplicate_policy})

    def add(self, key: str, timestamp: int, value: Any, retention_msecs: int | None = None) -> None:
        if self.raise_on_add:
            raise ResponseError("bad")
        self.added.append({"key": key, "timestamp": timestamp, "value": value, "retention": retention_msecs})

    def get(self, key: Any) -> Any:
        self.get_calls.append(key)
        return (key, self.GET_VALUE)

    def revrange(
        self,
        key: Any,
        from_time: str,
        to_time: str | int,
        count: int | None = None,
        aggregation_type: str | None = None,
        bucket_size_msec: int | None = None,
    ) -> Any:
        self.revrange_calls.append(
            {
                "key": key,
                "from_time": from_time,
                "to_time": to_time,
                "count": count,
                "aggregation_type": aggregation_type,
                "bucket_size_msec": bucket_size_msec,
            }
        )
        return [(key, v) for v in self.REVRANGE_VALUES]


class DummyRedis:
    def __init__(self) -> None:
        self.ts_client = DummyRedisTS()
        self.unlinked: list[str] = []
        self.unlink_result = 1

    def ts(self) -> DummyRedisTS:
        return self.ts_client

    def unlink(self, *keys: str) -> int:
        self.unlinked.extend(keys)
        return self.unlink_result


@pytest.fixture(name="dummy_redis")
def dummy_redis_fixture(monkeypatch: pytest.MonkeyPatch) -> DummyRedis:
    dummy = DummyRedis()
    monkeypatch.setattr(timeseries.RedisTimeseries, "get_redis_instance", classmethod(lambda cls: dummy))
    monkeypatch.setattr(Timeseries, "redis_timeseries_producer", dummy)
    monkeypatch.setattr(TimeseriesQuery, "redis_timeseries", dummy)
    return dummy


def test_timeseries_create_add_query_and_aggregate(dummy_redis: DummyRedis) -> None:
    series = Timeseries("id-1", {"meta": True}, retention_msecs=100)
    series.add(42, timestamp=123)
    series.add(43)
    series.publish((124, 44))

    assert dummy_redis.ts_client.created == [
        {"key": "id-1", "retention": 100, "labels": {"id": "id-1"}, "policy": "BLOCK"}
    ]
    assert [(e["key"], e["value"], e["retention"]) for e in dummy_redis.ts_client.added] == [
        ("id-1", 42, 100),
        ("id-1", 43, 100),
        ("id-1", 44, 100),
    ]
    assert dummy_redis.ts_client.added[0]["timestamp"] == 123
    assert isinstance(dummy_redis.ts_client.added[1]["timestamp"], int)

    assert series.get() == ("id-1", (1, 2))
    assert series.get_last_n(2) == [("id-1", (1, 10)), ("id-1", (2, 20))]
    assert series.get_n_before_timestamp(1, 500) == [("id-1", (1, 10)), ("id-1", (2, 20))]
    assert series.aggregate_last_n(AggregationMethod.SUM, bucket_size_secs=2) == [
        ("id-1", (1, 10)),
        ("id-1", (2, 20)),
    ]
    assert str(AggregationMethod.SUM) == "sum"
    assert dummy_redis.ts_client.revrange_calls == [
        {
            "key": "id-1",
            "from_time": "-",
            "to_time": "+",
            "count": 2,
            "aggregation_type": None,
            "bucket_size_msec": None,
        },
        {
            "key": "id-1",
            "from_time": "-",
            "to_time": 500,
            "count": 1,
            "aggregation_type": None,
            "bucket_size_msec": None,
        },
        {
            "key": "id-1",
            "from_time": "-",
            "to_time": "+",
            "count": None,
            "aggregation_type": AggregationMethod.SUM,
            "bucket_size_msec": 2000,
        },
    ]


def test_timeseries_logs_response_errors_without_raising(
    dummy_redis: DummyRedis,
    caplog: pytest.LogCaptureFixture,
) -> None:
    dummy_redis.ts_client.raise_on_create = True
    dummy_redis.ts_client.raise_on_add = True

    with caplog.at_level("WARNING"):
        series = Timeseries("id-2")
        series.add(99, timestamp=456)

    assert not dummy_redis.ts_client.created
    assert not dummy_redis.ts_client.added
    assert "exists" in caplog.text
    assert "bad" in caplog.text


def test_timeseries_query_forwards_id_and_count(dummy_redis: DummyRedis) -> None:
    query = TimeseriesQuery()
    assert query.query_last(7, count=3) == [(7, (1, 10)), (7, (2, 20))]
    assert query.query(7) == (7, (1, 2))
    assert dummy_redis.ts_client.revrange_calls == [
        {"key": 7, "from_time": "-", "to_time": "+", "count": 3, "aggregation_type": None, "bucket_size_msec": None}
    ]
    assert dummy_redis.ts_client.get_calls == [7]


@pytest.mark.parametrize(("unlink_result", "expected"), [(1, True), (0, False)])
def test_timeseries_delete_unlinks_key(dummy_redis: DummyRedis, unlink_result: int, expected: bool) -> None:
    dummy_redis.unlink_result = unlink_result
    series = Timeseries("42", retention_msecs=1000)

    assert series.delete() is expected
    assert dummy_redis.unlinked == ["42"]


def test_delete_by_id_skips_create(dummy_redis: DummyRedis) -> None:
    assert Timeseries.delete_by_id(7) is True
    assert dummy_redis.unlinked == ["7"]
    assert dummy_redis.ts_client.created == []


def test_default_retention_used_for_direct_and_manager_creation(dummy_redis: DummyRedis) -> None:
    Timeseries("42")
    TimeseriesManger().get_timeseries_create_if_not_present("43")

    assert dummy_redis.ts_client.created == [
        {"key": "42", "retention": timeseries.DEFAULT_RETENTION_MSECS, "labels": {"id": "42"}, "policy": "BLOCK"},
        {"key": "43", "retention": timeseries.DEFAULT_RETENTION_MSECS, "labels": {"id": "43"}, "policy": "BLOCK"},
    ]
