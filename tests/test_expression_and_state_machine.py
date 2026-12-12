from __future__ import annotations

import pytest

from framework.handlers.input.state_machine import StateMachineInputController
from framework.types import StateMachineConfig
from framework.utils.expression import Expression


@pytest.mark.parametrize(
    ("equation", "mapping", "expected"),
    [
        (["a", "b", "+"], {"a": 5, "b": 2}, 7),
        (["a", "b", "-"], {"a": 5, "b": 2}, 3),
        (["a", "b", "*"], {"a": 5, "b": 2}, 10),
        (["a", "b", "/"], {"a": 10, "b": 2}, 5.0),
        (["a", "b", ">"], {"a": 5, "b": 2}, True),
        (["a", "b", "<"], {"a": 2, "b": 8}, True),
        (["a", "b", "<="], {"a": 3, "b": 3}, True),
        (["a", "b", ">="], {"a": 2, "b": 3}, False),
        (["a", "b", "+", "c", "*"], {"a": 2, "b": 3, "c": 4}, 20),
    ],
)
def test_expression_evaluate_operators_and_compound_rpn(
    equation: list[str],
    mapping: dict[str, int | float | bool],
    expected: float | bool,
) -> None:
    assert Expression.evaluate(equation, mapping) == expected


def test_expression_evaluate_error_paths() -> None:
    with pytest.raises(KeyError):
        Expression.evaluate(["a", "missing", "+"], {"a": 1})
    with pytest.raises(ZeroDivisionError):
        Expression.evaluate(["a", "b", "/"], {"a": 1, "b": 0})


def _make_config(transitions: dict[str, dict[str, object]], states: list[str] | None = None) -> StateMachineConfig:
    return {
        "states": states or ["s1", "s2"],
        "transitions": transitions,  # type: ignore[typeddict-item]
    }


@pytest.mark.parametrize(
    ("inputs", "expected_result", "expected_state"),
    [
        ({"x": 1, "y": 2}, True, "s2"),
        ({"x": 3, "y": 1}, False, "s1"),
    ],
)
def test_state_machine_process_transitions_on_condition(
    inputs: dict[str, int],
    expected_result: bool,
    expected_state: str,
) -> None:
    config = _make_config(
        {
            "ts1_ts2": {
                "trigger": "ts1_ts2",
                "source": "s1",
                "dest": "s2",
                "conditions_config": [{"equation": ["x", "y", "<"]}],
            }
        }
    )
    controller = StateMachineInputController(config, initial_state="s1")

    assert controller.process(inputs) is expected_result
    assert controller.state == expected_state


def test_state_machine_evaluates_multiple_destinations_in_order() -> None:
    config = _make_config(
        {
            "ts1_ts2": {
                "trigger": "ts1_ts2",
                "source": "s1",
                "dest": "s2",
                "conditions_config": [{"equation": ["x", "y", "<"]}],
            },
            "ts1_ts3": {
                "trigger": "ts1_ts3",
                "source": "s1",
                "dest": "s3",
                "conditions_config": [{"equation": ["x", "y", ">"]}],
            },
        },
        states=["s1", "s2", "s3"],
    )
    controller = StateMachineInputController(config, initial_state="s1")

    assert controller.process({"x": 5, "y": 2}) is True
    assert controller.state == "s3"


def test_state_machine_logs_and_returns_false_on_missing_trigger(caplog: pytest.LogCaptureFixture) -> None:
    config = _make_config(
        {
            "foo": {
                "trigger": "foo",
                "source": "s1",
                "dest": "s2",
                "conditions_config": [{"equation": ["x", "y", "<"]}],
            }
        }
    )
    controller = StateMachineInputController(config, initial_state="s1")

    with caplog.at_level("ERROR"):
        result = controller.process({})

    assert result is False
    assert controller.state == "s1"
    assert any(record.levelname == "ERROR" and "ts1_ts2" in record.message for record in caplog.records)
