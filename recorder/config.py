"""Load config.toml, fill defaults, and resolve environment-specific endpoints and paths."""
import copy
import os
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Confirmed against docs.kalshi.com, 2026-09-29 (see recon.md). The older shared WS host
# wss://api.elections.kalshi.com/trade-api/ws/v2 is documented as still supported.
ENDPOINTS = {
    "prod": {
        "rest": "https://api.elections.kalshi.com/trade-api/v2",
        "ws": "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
    },
    "demo": {
        "rest": "https://demo-api.kalshi.co/trade-api/v2",
        "ws": "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2",
    },
}

DEFAULTS = {
    "env": "prod",
    "mode": "ws",
    "paths": {"data_dir": "data", "envs_dir": ".envs"},
    "endpoints": {},  # optional {"rest": ..., "ws": ...} overrides, used by tests
    "recording": {
        "orderbook_series": [],
        "orderbook_chunk_size": 50,
        "all_market_channels": ["trade", "ticker", "market_lifecycle_v2"],
        "include_mve": False,
    },
    "ws": {
        "silence_timeout_s": 120,
        "backoff_start_s": 5,
        "backoff_max_s": 60,
        "maintenance_interval_s": 30,
        "heartbeat_interval_s": 30,
    },
    "poller": {
        "rate_limit_rps": 20,
        "rate_limit_fraction": 0.5,
        "discovery_interval_s": 300,
        "incremental_interval_s": 300,
        "full_scan_interval_s": 86400,
        "settlements_interval_s": 900,
        "backfill_interval_s": 60,
        "book_sample_interval_s": 600,
        "book_sample_size": 20,
        "rest_only_book_interval_s": 10,
        "rest_only_trades_interval_s": 30,
        "heartbeat_interval_s": 30,
    },
    "health": {
        "heartbeat_stale_s": 90,
        "max_reconnects_10min": 5,
        "disk_alert_pct": 80,
        "clock_offset_alert_ms": 50,
        "alert_dedupe_s": 3600,
    },
    "alerts": {"method": "log", "ntfy_url": "", "command": ""},
}


def _merge(base: dict, over: dict) -> dict:
    out = copy.deepcopy(base)
    for k, v in over.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _merge(out[k], v)
        else:
            out[k] = v
    return out


def _resolve(p: str) -> Path:
    path = Path(p)
    return path if path.is_absolute() else ROOT / path


def load(path: Path | None = None, overrides: dict | None = None) -> dict:
    cfg = copy.deepcopy(DEFAULTS)
    path = path or Path(os.environ.get("KALSHI_CONFIG") or ROOT / "config.toml")
    if path.exists():
        with open(path, "rb") as f:
            cfg = _merge(cfg, tomllib.load(f))
    if overrides:
        cfg = _merge(cfg, overrides)

    if cfg["env"] not in ENDPOINTS:
        raise ValueError(f"env must be one of {sorted(ENDPOINTS)}, got {cfg['env']!r}")
    if cfg["mode"] not in ("ws", "rest_only"):
        raise ValueError(f"mode must be 'ws' or 'rest_only', got {cfg['mode']!r}")

    cfg["rest_url"] = cfg["endpoints"].get("rest") or ENDPOINTS[cfg["env"]]["rest"]
    cfg["ws_url"] = cfg["endpoints"].get("ws") or ENDPOINTS[cfg["env"]]["ws"]
    cfg["data_dir"] = _resolve(cfg["paths"]["data_dir"])
    cfg["envs_dir"] = _resolve(cfg["paths"]["envs_dir"])
    return cfg
