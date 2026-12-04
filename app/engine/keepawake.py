"""Keep Windows awake while the trading engine runs.

On 2026-11-30 the PC went to sleep at 15:32, three minutes before the engine's 15:35 end: the process froze, the
closeout never ran and nothing ran again until the PC was woken four days later. `SetThreadExecutionState` with
ES_SYSTEM_REQUIRED tells Windows the system is in use, so the idle timer cannot put it to sleep. It only holds while the
calling thread lives (the engine's main thread, for the whole run) and is released on exit or if the process dies.
It does not change any Windows setting, and it cannot stop a manual sleep, a closed laptop lid or a shutdown.
"""
from __future__ import annotations

import sys
from contextlib import contextmanager

ES_CONTINUOUS = 0x80000000
ES_SYSTEM_REQUIRED = 0x00000001


def _set(flags: int) -> int:
    import ctypes
    return int(ctypes.windll.kernel32.SetThreadExecutionState(flags))


@contextmanager
def keep_awake(logger=None):
    """Prevent idle sleep for the duration of the block (no-op off Windows or if the call fails)."""
    ok = False
    if sys.platform == "win32":
        try:
            ok = _set(ES_CONTINUOUS | ES_SYSTEM_REQUIRED) != 0
        except Exception as e:  # noqa: BLE001 - never stop the engine for this
            if logger:
                logger.warning(f"keep-awake unavailable: {e!r}")
    if logger:
        logger.info("keep-awake: idle sleep blocked while the engine runs" if ok
                    else "keep-awake: NOT active - the PC may sleep during the session")
    try:
        yield ok
    finally:
        if ok:
            try:
                _set(ES_CONTINUOUS)
            except Exception:  # noqa: BLE001
                pass
