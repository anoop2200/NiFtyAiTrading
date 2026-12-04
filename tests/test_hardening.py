"""Hardening after 2026-11-30: out-of-session index bars never count as session candles; keep-awake is safe."""
import pandas as pd

from app.book.engine import BookEngine
from app.clock import IST
from app.engine import keepawake


def _bar(ts):
    return {"ts": ts, "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5}


def test_out_of_session_index_bars_are_ignored():
    e = BookEngine("2026-12-01", 65, ["Q1"], {})
    o = int(pd.Timestamp("2026-12-01 09:15", tz=IST).timestamp())
    for ts in (o - 900, o - 60, o + 375 * 60, o + 376 * 60):           # pre-open and after-close ticks
        e.on_index_bar(_bar(ts), ts * 10**9)
    assert e.index_bars_today == 0
    for ts in (o, o + 60, o + 374 * 60):
        e.on_index_bar(_bar(ts), ts * 10**9)
    assert e.index_bars_today == 3
    e.on_index_bar(_bar(o + 60), 0)                                      # duplicate still dropped
    assert e.index_bars_today == 3


def test_keep_awake_sets_and_releases(monkeypatch):
    calls = []
    monkeypatch.setattr(keepawake, "_set", lambda f: calls.append(f) or 1)
    monkeypatch.setattr(keepawake.sys, "platform", "win32")
    with keepawake.keep_awake() as ok:
        assert ok
    assert calls == [keepawake.ES_CONTINUOUS | keepawake.ES_SYSTEM_REQUIRED, keepawake.ES_CONTINUOUS]


def test_keep_awake_failure_never_stops_the_engine(monkeypatch):
    def boom(_):
        raise OSError("no")
    monkeypatch.setattr(keepawake, "_set", boom)
    monkeypatch.setattr(keepawake.sys, "platform", "win32")
    with keepawake.keep_awake() as ok:
        assert ok is False
