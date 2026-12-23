"""The tests need no database, no Binance account and no network: those modules are replaced here."""
import os
import sys
import types
from unittest.mock import MagicMock

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
for name in ("src.database.db_handler", "src.monitoring.alerting", "src.monitoring.metrics"):
    module = types.ModuleType(name)
    module.__getattr__ = lambda attr: MagicMock(name=attr)
    sys.modules[name] = module
