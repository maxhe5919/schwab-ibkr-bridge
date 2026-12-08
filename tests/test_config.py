from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from trade_engine.config import EngineConfig, L2MetricsConfig, _overlay


class TestOverlay(unittest.TestCase):
    def test_known_keys_override_defaults(self):
        cfg = _overlay(L2MetricsConfig, {"levels": 10})
        self.assertEqual(cfg.levels, 10)
        self.assertIsNone(cfg.tick_size)  # untouched default

    def test_overlay_logs_warning_for_unknown_keys_and_ignores_comments(self):
        with self.assertLogs("trade_engine.config", level="WARNING") as cm:
            cfg = _overlay(L2MetricsConfig, {"levels": 3, "typo_setting": 123, "_comment": "ok"})
        self.assertEqual(cfg.levels, 3)
        joined = "\n".join(cm.output)
        self.assertIn("typo_setting", joined)
        self.assertNotIn("_comment", joined)

        # Underscore-only comments produce no warning.
        with self.assertNoLogs("trade_engine.config", level="WARNING"):
            _overlay(L2MetricsConfig, {"_note": "documentation only"})


class TestEngineConfigFromEnv(unittest.TestCase):
    def _load(self, payload: dict, env: dict[str, str] | None = None) -> EngineConfig:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "global_config.json"
            path.write_text(json.dumps(payload), encoding="utf-8")
            with mock.patch.dict(os.environ, {"GLOBAL_CONFIG_PATH": str(path), **(env or {})}):
                return EngineConfig.from_env()

    def test_json_knobs_and_env_secrets(self):
        cfg = self._load(
            {"broker": "ibkr", "symbols": "aapl, msft, aapl", "ibkr": {"port": 7497}},
            env={"SCHWAB_APP_KEY": "test-key"},
        )
        self.assertEqual(cfg.broker, "IBKR")
        self.assertEqual(cfg.market_data_symbols, ["AAPL", "MSFT"])
        self.assertEqual(cfg.ibkr.port, 7497)
        self.assertEqual(cfg.schwab.app_key, "test-key")

    def test_rejects_unknown_broker(self):
        with self.assertRaises(ValueError):
            self._load({"broker": "OTHER"})


if __name__ == "__main__":
    unittest.main()
