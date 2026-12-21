from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any, Protocol, cast

from redis import ResponseError

from framework.utils.redis_timeseries import RedisTimeseries

logger = logging.getLogger(__name__)

TS_AGGREGATION_INTERVAL_SECS = int(os.environ.get("TS_AGGREGATION_INTERVAL_SECS", "60"))
# Retention for new series; consumers set via deployment config (single source)
DEFAULT_RETENTION_MSECS = int(os.environ.get("REDIS_TS_RETENTION_MS", str(3 * 60 * 60 * 1000)))


class AggregationMethod(str, Enum):
    AVERAGE = "avg"
    SUM = "sum"
    MIN = "min"
    MAX = "max"
    COUNT = "count"
    FIRST = "first"
    LAST = "last"
    RANGE = "range"
    TIME_WEIGHTED_AVERAGE = "twa"

    def __str__(self) -> str:
        return str(self.value)

    #  Further supported methods: `std.p`, `std.s`, `var.p`, `var.s`, `twa`


class RedisTimeseriesClient(Protocol):
    def create(self, key: str, retention_msecs: int, labels: dict[str, str], duplicate_policy: str) -> Any:
        """Create a series with the requested retention and labels."""

    def add(self, key: str, timestamp: int, value: Any, retention_msecs: int | None = None) -> Any:
        """Append a timestamped value to a series."""

    def get(self, key: str | int) -> Any:
        """Read the latest value from a series."""

    def revrange(  # pylint: disable=too-many-arguments,too-many-positional-arguments
        self,
        key: str | int,
        from_time: str,
        to_time: str | int,
        count: int | None = None,
        aggregation_type: str | None = None,
        bucket_size_msec: int | None = None,
    ) -> Any:
        """Read values in reverse time order with optional aggregation."""


class RedisTimeseriesWrapper(Protocol):
    def ts(self) -> RedisTimeseriesClient:
        """Return the RedisTimeSeries command interface."""

    def unlink(self, *keys: str) -> Any:
        """Remove one or more series keys without blocking Redis."""


class _LazyRedisTimeseries:
    """Resolve the shared RedisTimeSeries client on first access."""

    def __get__(self, obj: object, objtype: type[object] | None = None) -> RedisTimeseriesWrapper:
        if obj is None:
            return cast(RedisTimeseriesWrapper, self)
        return cast(RedisTimeseriesWrapper, RedisTimeseries.get_redis_instance())

    def __getattr__(self, name: str) -> Any:
        return getattr(RedisTimeseries.get_redis_instance(), name)


# redis based timeseries class
@dataclass
class Timeseries:
    # info: TimeseriesInfo
    redis_timeseries_producer = _LazyRedisTimeseries()

    def __init__(self, ts_id: str, meta: dict[str, Any] | None = None, retention_msecs: int | None = None) -> None:
        if retention_msecs is None:
            retention_msecs = DEFAULT_RETENTION_MSECS
        _ = meta
        self.retention_msecs = retention_msecs
        self.id = str(ts_id)  # pylint: disable=invalid-name
        logger.debug("ts init : %s", self.id)
        labels = {"id": self.id}
        try:
            self.redis_timeseries_producer.ts().create(
                self.id, retention_msecs=retention_msecs, labels=labels, duplicate_policy="BLOCK"
            )
        except ResponseError as exc:
            logger.warning(str(exc))

    def add(self, raw_value: Any, timestamp: int | None = None) -> None:
        if timestamp is None:
            timestamp = int(datetime.now().timestamp() * 1000)
        try:
            self.publish((timestamp, raw_value))
        except ResponseError as exc:
            logger.warning(str(exc))

    def publish(self, data_tuple: tuple[int, Any]) -> None:
        # retention_msecs rides along so TS.ADD auto-create doesn't get retention 0
        self.redis_timeseries_producer.ts().add(
            self.id, data_tuple[0], data_tuple[1], retention_msecs=self.retention_msecs
        )

    def get(self) -> Any:
        return self.redis_timeseries_producer.ts().get(self.id)

    def get_last_n(self, count: int) -> list[Any]:
        return_list = cast(
            list[Any], self.redis_timeseries_producer.ts().revrange(self.id, from_time="-", to_time="+", count=count)
        )
        return return_list

    def get_n_before_timestamp(self, count: int, to_timestamp: str | int) -> list[Any]:
        return_list = cast(
            list[Any],
            self.redis_timeseries_producer.ts().revrange(self.id, from_time="-", to_time=to_timestamp, count=count),
        )
        return return_list

    def delete(self) -> bool:
        """Remove this series key via UNLINK; use delete_by_id when only its id is available."""
        return bool(self.redis_timeseries_producer.unlink(self.id))

    @staticmethod
    def delete_by_id(ts_id: str | int) -> bool:
        """Remove the series key for *ts_id* without creating it first."""
        return bool(RedisTimeseries.get_redis_instance().unlink(str(ts_id)))

    def aggregate_last_n(
        self, aggregation_method: AggregationMethod, bucket_size_secs: int = TS_AGGREGATION_INTERVAL_SECS
    ) -> list[Any]:
        return_list = cast(
            list[Any],
            self.redis_timeseries_producer.ts().revrange(
                self.id,
                from_time="-",
                to_time="+",
                aggregation_type=aggregation_method,
                bucket_size_msec=bucket_size_secs * 1000,
            ),
        )
        return return_list


class TimeseriesQuery:
    redis_timeseries = _LazyRedisTimeseries()

    def query_last(self, ts_id: int, count: int = 1) -> list[Any]:
        return cast(list[Any], self.redis_timeseries.ts().revrange(ts_id, from_time="-", to_time="+", count=count))

    def query(self, ts_id: int) -> Any:
        return self.redis_timeseries.ts().get(ts_id)
