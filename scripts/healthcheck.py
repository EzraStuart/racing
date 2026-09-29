"""
Recorder health check, run every 2 minutes by systemd/kalshi-health.timer.

Alerts when: a heartbeat is stale; the WS recorder is disconnected or receiving nothing;
reconnects in the last 10 minutes exceed the limit (the Betfair recorder's silent 5s
reconnect loop on 2026-09-27 is why); a poller task keeps failing; the data disk is
nearly full; the clock is out of sync. Each check result also goes to the journal, and
the clock offset is appended to data/clock.ndjson so later analysis knows how far to
trust recv_ns.

Alerts are de-duplicated per check (config health.alert_dedupe_s), so a persistent fault
alerts about once an hour, not every run.

Usage:  python -m scripts.healthcheck     (from kalshi/)
"""
import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from recorder import config as config_mod  # noqa: E402
from recorder.state import read_json, write_json_atomic  # noqa: E402

POLLER_FAILURES_ALERT = 3


def clock_offset_ms() -> float | None:
    """|system clock - NTP| in ms from chrony, or None if chrony isn't available."""
    try:
        out = subprocess.run(["chronyc", "tracking"], capture_output=True, text=True, timeout=10).stdout
    except (OSError, subprocess.TimeoutExpired):
        return None
    m = re.search(r"System time\s*:\s*([0-9.]+) seconds", out)
    return float(m.group(1)) * 1000 if m else None


def ntp_synchronized() -> bool | None:
    try:
        out = subprocess.run(["timedatectl", "show", "-p", "NTPSynchronized", "--value"],
                             capture_output=True, text=True, timeout=10).stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        return None
    return {"yes": True, "no": False}.get(out)


def check(cfg: dict, now_ns: int | None = None) -> tuple[list[tuple[str, str]], dict]:
    """Returns ([(check_key, message)] for failing checks, clock info)."""
    now_ns = now_ns or time.time_ns()
    h = cfg["health"]
    state = cfg["data_dir"] / "state"
    problems: list[tuple[str, str]] = []

    procs = ["rest_poller"] + (["ws_recorder"] if cfg["mode"] == "ws" else [])
    for proc in procs:
        hb = read_json(state / f"{proc}.heartbeat.json")
        if hb is None:
            problems.append((f"{proc}.missing", f"{proc}: no heartbeat file - never started?"))
            continue
        age = (now_ns - hb["ts_ns"]) / 1e9
        if age > h["heartbeat_stale_s"]:
            problems.append((f"{proc}.stale", f"{proc}: heartbeat {age:.0f}s old - process dead or hung"))
            continue
        if proc == "ws_recorder":
            if not hb.get("connected"):
                problems.append(("ws.disconnected", "ws_recorder: not connected"))
            elif hb.get("msgs_per_min") == 0:
                problems.append(("ws.silent", "ws_recorder: connected but 0 messages in the last minute"))
            if hb.get("reconnects_last_10min", 0) > h["max_reconnects_10min"]:
                problems.append(("ws.storm", f"ws_recorder: {hb['reconnects_last_10min']} reconnects in 10 min"))
        else:
            for name, st in (hb.get("tasks") or {}).items():
                if st.get("failures", 0) >= POLLER_FAILURES_ALERT:
                    problems.append((f"rest.{name}", f"rest_poller: task {name} failed "
                                     f"{st['failures']}x in a row: {st.get('last_error')}"))

    usage = shutil.disk_usage(cfg["data_dir"] if cfg["data_dir"].exists() else cfg["data_dir"].parent)
    pct = 100 * usage.used / usage.total
    if pct > h["disk_alert_pct"]:
        problems.append(("disk", f"data disk {pct:.0f}% full ({usage.free / 1e9:.1f} GB free)"))

    offset = clock_offset_ms()
    synced = ntp_synchronized() if offset is None else None
    if offset is not None and offset > h["clock_offset_alert_ms"]:
        problems.append(("clock", f"clock offset {offset:.1f} ms (limit {h['clock_offset_alert_ms']})"))
    elif offset is None and synced is not True:
        problems.append(("clock", "clock sync unknown/unsynchronised (no chronyc; timedatectl says "
                         f"NTPSynchronized={synced})"))
    return problems, {"ts_ns": now_ns, "offset_ms": offset, "ntp_synchronized": synced}


def notify(cfg: dict, message: str) -> None:
    a = cfg["alerts"]
    print(f"[ALERT] {message}", file=sys.stderr, flush=True)
    if a["method"] == "ntfy" and a["ntfy_url"]:
        import requests
        requests.post(a["ntfy_url"], data=message.encode("utf-8"), timeout=15)
    elif a["method"] == "command" and a["command"]:
        subprocess.run(a["command"], shell=True, input=message, text=True, timeout=30)


def main() -> int:
    cfg = config_mod.load()
    problems, clock = check(cfg)
    clock_log = cfg["data_dir"] / "clock.ndjson"
    clock_log.parent.mkdir(parents=True, exist_ok=True)
    with open(clock_log, "a") as f:
        f.write(json.dumps(clock) + "\n")

    sent_path = cfg["data_dir"] / "state" / "alerts_sent.json"
    sent = read_json(sent_path, {})
    now = time.time()
    fresh = [(k, m) for k, m in problems if now - sent.get(k, 0) >= cfg["health"]["alert_dedupe_s"]]
    if fresh:
        host = subprocess.run(["hostname"], capture_output=True, text=True).stdout.strip()
        try:
            notify(cfg, f"kalshi recorder on {host}:\n" + "\n".join(m for _, m in fresh))
            for k, _ in fresh:
                sent[k] = now
        except Exception as e:
            print(f"[healthcheck] notify failed: {e}", file=sys.stderr)
    # Forget cleared problems so a recurrence alerts straight away.
    active = {k for k, _ in problems}
    write_json_atomic(sent_path, {k: v for k, v in sent.items() if k in active})
    print(f"[healthcheck] {len(problems)} problem(s); clock {clock}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
