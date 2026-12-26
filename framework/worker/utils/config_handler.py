from __future__ import annotations

import json
from typing import Any, cast


class ConfigHandler:
    @staticmethod
    def get_config(config: str) -> dict[str, Any]:
        with open(f"/etc/config/{config}", encoding="utf-8") as config_file:
            loaded_config = cast(dict[str, Any], json.load(config_file))
        return loaded_config

    @staticmethod
    def get_example_config(config: str) -> dict[str, Any]:
        with open(f"/home/appuser/code/worker/utils/configs/examples/{config}", encoding="utf-8") as config_file:
            loaded_config = cast(dict[str, Any], json.load(config_file))
        return loaded_config
