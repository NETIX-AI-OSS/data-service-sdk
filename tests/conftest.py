from __future__ import annotations

import sys
import types
from typing import Any


def _ensure_app_settings() -> None:
    settings_module: Any = types.ModuleType("app.settings")
    settings_module.TS_AGGREGATION_INTERVAL_SECS = 60
    settings_module.KUBERNETES_SA_ENABLED = False
    settings_module.KUBERNETES_CONFIG = "dummy"

    app_module = types.ModuleType("app")
    sys.modules.setdefault("app", app_module)
    sys.modules["app.settings"] = settings_module


def pytest_configure() -> None:
    _ensure_app_settings()
