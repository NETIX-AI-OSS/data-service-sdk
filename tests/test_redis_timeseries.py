from __future__ import annotations

from typing import Any, cast
from urllib.parse import unquote, urlsplit

import pytest
from redis.exceptions import RedisClusterUnreachableError

from framework.utils import redis_timeseries


@pytest.mark.parametrize(
    ("cluster_env", "target_attr", "expect_dynamic_startup_nodes"),
    [
        ("true", "RedisCluster", False),
        ("false", "Redis", None),
    ],
)
def test_redis_timeseries_client_mode_and_singleton_reuse(
    monkeypatch: pytest.MonkeyPatch,
    cluster_env: str,
    target_attr: str,
    expect_dynamic_startup_nodes: bool | None,
) -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    class DummyClient:
        @classmethod
        def from_url(cls, url: str, **kwargs: Any) -> object:
            calls.append((url, kwargs))
            return cls()

    monkeypatch.setenv("REDIS_CLUSTER", cluster_env)
    monkeypatch.delenv("REDIS_USERNAME", raising=False)
    monkeypatch.setenv("REDIS_PASSWORD", "pwd")
    monkeypatch.setenv("REDIS_HOST", "host")
    monkeypatch.setenv("REDIS_PORT", "6379")
    monkeypatch.setattr(redis_timeseries, target_attr, DummyClient)
    monkeypatch.setattr(redis_timeseries.RedisTimeseries, "cls_instance", None)

    first = redis_timeseries.RedisTimeseries.get_redis_instance()
    second = redis_timeseries.RedisTimeseries.get_redis_instance()

    assert isinstance(cast(Any, first), DummyClient)
    assert first is second
    assert len(calls) == 1
    url, kwargs = calls[0]
    assert url == "redis://:pwd@host:6379"
    assert kwargs["socket_connect_timeout"] > 0
    assert kwargs["socket_timeout"] > 0
    if expect_dynamic_startup_nodes is None:
        assert "dynamic_startup_nodes" not in kwargs
    else:
        # Regression: dynamic startup nodes off, else it locks to stale pod IPs
        assert kwargs["dynamic_startup_nodes"] is expect_dynamic_startup_nodes


@pytest.mark.parametrize("cluster", ["true", "false"])
def test_a_username_signs_in_and_special_characters_survive(monkeypatch: pytest.MonkeyPatch, cluster: str) -> None:
    calls: list[str] = []
    for name in ("Redis", "RedisCluster"):
        monkeypatch.setattr(
            redis_timeseries, name, type(name, (), {"from_url": staticmethod(lambda url, **kwargs: calls.append(url))})
        )
    monkeypatch.setenv("REDIS_CLUSTER", cluster)
    monkeypatch.setenv("REDIS_USERNAME", "svc_app")
    monkeypatch.setenv("REDIS_PASSWORD", "p@ss/word")
    monkeypatch.setenv("REDIS_HOST", "host")
    monkeypatch.setenv("REDIS_PORT", "6379")
    redis_timeseries.RedisTimeseries()
    parsed = urlsplit(calls[0])
    assert (parsed.username, unquote(parsed.password or ""), parsed.hostname) == ("svc_app", "p@ss/word", "host")


def test_redis_timeseries_raises_when_instance_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    class DummyInstance:
        redis_instance = None

    monkeypatch.setattr(redis_timeseries.RedisTimeseries, "cls_instance", DummyInstance())

    with pytest.raises(RuntimeError, match="not initialized"):
        redis_timeseries.RedisTimeseries.get_redis_instance()


def test_redis_timeseries_retries_after_init_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    attempts = 0
    expected_client = object()

    class FlakyClusterClient:
        @classmethod
        def from_url(cls, _url: str, **_kwargs: Any) -> object:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise RedisClusterUnreachableError("cluster unavailable")
            return expected_client

    monkeypatch.setenv("REDIS_CLUSTER", "true")
    monkeypatch.setattr(redis_timeseries, "RedisCluster", FlakyClusterClient)
    monkeypatch.setattr(redis_timeseries.RedisTimeseries, "cls_instance", None)

    with pytest.raises(RedisClusterUnreachableError, match="cluster unavailable"):
        redis_timeseries.RedisTimeseries.get_redis_instance()
    assert redis_timeseries.RedisTimeseries.cls_instance is None

    first = redis_timeseries.RedisTimeseries.get_redis_instance()
    second = redis_timeseries.RedisTimeseries.get_redis_instance()

    assert attempts == 2
    assert first is expected_client
    assert second is expected_client
