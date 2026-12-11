"""Заглушки для импортов, которые не нужны функциям разбора: тесты гоняются и без google-api-python-client."""
import sys
import types
from pathlib import Path

try:
    import googleapiclient.discovery  # noqa: F401
except ModuleNotFoundError:
    stubs = {name: types.ModuleType(name) for name in ("googleapiclient", "googleapiclient.discovery", "googleapiclient.errors", "googleapiclient.http")}
    stubs["googleapiclient.discovery"].build = lambda *args, **kwargs: None
    stubs["googleapiclient.errors"].HttpError = type("HttpError", (Exception,), {})
    sys.modules.update(stubs)

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
