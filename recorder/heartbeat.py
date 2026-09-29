"""Heartbeat files read by scripts/healthcheck.py: data/state/<proc>.heartbeat.json."""
import os
import time
from pathlib import Path

from recorder.state import write_json_atomic


def write_heartbeat(path: Path, **fields) -> None:
    write_json_atomic(path, {"ts_ns": time.time_ns(), "pid": os.getpid(), **fields})
