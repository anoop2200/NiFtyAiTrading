"""A silent (half-open) feed socket must be replaced well before the paper engine's outage kill trips."""
from datetime import datetime

from app.clock import IST
from app.data.recorder import SILENT_FEED_RECONNECT_S, silent_reconnect_after
from app.engine.session import SessionSpec


def _at(hh, mm):
    return datetime(2026, 12, 1, hh, mm, tzinfo=IST)


def test_market_hours_reconnect_beats_the_outage_kill():
    outage = SessionSpec.__dataclass_fields__["feed_outage_s"].default
    health_loop_s, ntp_timeout_s = 2.0, 2.0                     # worst-case delay of the check itself
    for t in (_at(9, 15), _at(11, 17), _at(15, 29)):
        assert silent_reconnect_after(t) + health_loop_s + ntp_timeout_s < outage


def test_quiet_periods_keep_the_long_limit():
    for t in (_at(9, 0), _at(9, 14), _at(15, 30), _at(15, 34)):
        assert silent_reconnect_after(t) == SILENT_FEED_RECONNECT_S
