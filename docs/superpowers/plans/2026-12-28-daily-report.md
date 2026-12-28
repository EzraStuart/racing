# Daily Soak Report and Order-Book Freshness Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:**
- One command fills in a day's row of the Milestone 6 soak table.
- The healthcheck notices an order-book feed that has gone quiet while trades still flow.

**Architecture:**
- **Freshness:** `ws_recorder` keeps the latest `recv_ns` per message type, updated in `handle()`, and publishes it in its heartbeat. The healthcheck alerts when there are order-book subscriptions but no `orderbook_snapshot`/`orderbook_delta` frame for `health.orderbook_silent_s`.
- **Report:** `scripts/daily_report.py` computes the table from a day's raw segments and `gaps.ndjson`.

**Tech Stack:** Python ≥ 3.11 standard library, pytest.

**Spec:** Easy win 6 of the 2026-12-28 recorder review (trading-bot `progress.md`, Log, 2026-12-28).

## Context
- **What the report fills:** `plan.md`'s Milestone 6 metrics are WS messages/s (mean and peak), raw MB/day (ws and rest), projected disk-full date, reconnects/day, seconds of gap/day, `ws_recorder` CPU % and RSS MB, and the `replay_check` match rate.
  - This report computes the first five.
  - CPU and RSS come from `ps`/`systemctl status` on the server, and the match rate from `replay_check`.
- **Why a type-level check:** today the heartbeat has only an all-types `msgs_per_min`. A dead `orderbook_delta` subscription is invisible while `trade` and `ticker` keep flowing.
- **Why 1800 s:** thin weather markets can go minutes without a delta at night, so the default `orderbook_silent_s = 1800` avoids false alarms. Tune it from soak data.

## Global Constraints
- Standard library only. The report prints markdown to stdout.
- Files are read with `recorder.storage.read_lines`. A day is the sorted `<day>.*.ndjson.gz` segments in each raw directory.
- Test command: `.venv/bin/pytest`.

## Review Focus
1. A gap spanning midnight counts only its seconds inside the day. Test in Task 2.
2. A day with no WS files (`rest_only` mode) shows the WS rows as `n/a`, with no `ZeroDivisionError`. Test in Task 2.
3. A heartbeat from an older recorder, without `last_recv_ns_by_type`, raises no order-book alert. Test in Task 1.
4. No order-book subscriptions (`orderbook_markets == 0`) means no alert, even with no order-book frames. Test in Task 1.
5. Unparseable WS frames are counted under type `"?"`, not dropped. Test in Task 2.

---

### Task 1: Latest frame per type, and the quiet-order-book alert

**Files:**
- Modify:
  - `recorder/ws_recorder.py`: `__init__`, `handle()` and `write_heartbeat()`.
  - `recorder/config.py`: add `health.orderbook_silent_s = 1800`.
  - `config.toml`
  - `scripts/healthcheck.py`: `check()`.
- Test: `tests/test_ws_subscriptions.py` and `tests/test_healthcheck.py` (create it if the `nws-observations` plan hasn't).

**Interfaces:**
- Produces `Recorder.last_recv_ns_by_type: dict[str, int]`.
  - It is set in `handle()` for every dict message with a string `type`.
  - It is not reset per session.
  - The heartbeat publishes it under the key `last_recv_ns_by_type`.
- Produces the healthcheck problem key `"ws.orderbook_silent"`. It fires when all of these hold:
  - `orderbook_markets > 0`;
  - the field is present;
  - now − max(that map's `orderbook_snapshot` and `orderbook_delta`, defaulting to 0) > `orderbook_silent_s`.

- [ ] **Step 1: Write the failing tests.**

```python
def test_handle_tracks_the_latest_frame_of_each_type(make_cfg):
    rec = Recorder(make_cfg(), signer=None)
    rec.handle('{"type":"trade","sid":1,"seq":1,"msg":{}}', 100)
    rec.handle('{"type":"orderbook_delta","sid":2,"seq":1,"msg":{}}', 150)
    rec.handle('{"type":"trade","sid":1,"seq":2,"msg":{}}', 200)
    assert rec.last_recv_ns_by_type == {"trade": 200, "orderbook_delta": 150}
```

```python
S = 10**9
NOW = 1798419060 * S

def ws_heartbeat(cfg, **fields):
    hb = {"ts_ns": NOW, "connected": True, "msgs_per_min": 10, "reconnects_last_10min": 0, "orderbook_markets": 5}
    write_json_atomic(cfg["data_dir"] / "state" / "ws_recorder.heartbeat.json", {**hb, **fields})

@pytest.mark.parametrize("fields, alert", [
    ({"last_recv_ns_by_type": {"trade": NOW, "orderbook_delta": NOW - 1801 * S}}, True),
    ({"last_recv_ns_by_type": {"orderbook_snapshot": NOW - 60 * S, "orderbook_delta": NOW - 3600 * S}}, False),
    ({"last_recv_ns_by_type": {"trade": NOW}, "orderbook_markets": 0}, False),
    ({}, False),                                                     # an older recorder's heartbeat
])
def test_quiet_order_book_alert(make_cfg, fields, alert):
    cfg = make_cfg()
    ws_heartbeat(cfg, **fields)
    assert ("ws.orderbook_silent" in {k for k, _ in check(cfg, now_ns=NOW)[0]}) is alert
```

- [ ] **Step 2: Run them and confirm they fail.** Run `.venv/bin/pytest tests/test_ws_subscriptions.py tests/test_healthcheck.py -v`. Expected: FAIL (`last_recv_ns_by_type` missing; no alert key).
- [ ] **Step 3: Implement** the recorder field, the heartbeat key, the config default and the check.
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass.
- [ ] **Step 5: Commit:** `git commit -am "Alert when order-book frames stop while subscribed"` (add new test files first).

### Task 2: `scripts/daily_report.py`

**Files:**
- Create: `scripts/daily_report.py`
- Test: `tests/test_daily_report.py`

**Interfaces:**
- Produces `@dataclass class DayStats`, with fields:
  - `ws_msgs: int`
  - `ws_by_type: dict[str, int]`
  - `ws_per_s_mean: float | None`
  - `ws_per_s_peak: int | None`
  - `raw_mb: dict[str, float]`
  - `gap_s: dict[str, float]`
  - `reconnects: int`
- Produces `day_stats(data_dir: Path, date: str) -> DayStats`:
  - `ws_by_type`: counts by the JSON `type`; `"?"` when the frame doesn't parse.
  - `ws_per_s_mean`: `ws_msgs` / the span in seconds between the first and last frame; `None` below 2 frames.
  - `ws_per_s_peak`: the most frames in one whole second (`recv_ns // 10**9`).
  - `raw_mb`: keyed by the top-level raw directory (`ws`, `ws_sent`, `rest`, `nws`, …), summing that date's segment sizes / 1e6.
  - `gap_s`: keyed `"source/kind"`, the seconds of `[start_ns, end_ns]` inside the UTC day.
  - `reconnects`: the number of `ws`/`disconnect` records whose `end_ns` (the reconnect) falls in the day.
- Produces `render(stats: DayStats, date: str, free_bytes: int) -> str`: a markdown table with the rows "WS messages/s — mean / peak", "Raw MB/day — ws / rest", "Projected disk full date" (today + `free_bytes` / that day's total raw bytes, as `YYYY-MM-DD`), "Reconnects/day" and "Seconds of gap/day". WS rows show `n/a` when there are no WS frames.
- Produces `main() -> int`, with `--date` defaulting to yesterday (UTC). `free_bytes` comes from `shutil.disk_usage(data_dir).free`.

- [ ] **Step 1: Write the failing tests.** The day is 2026-12-28, which starts at `1798416000`.

```python
S = 10**9
DAY0 = 1798416000 * S

def test_day_stats_counts_rates_gaps_and_reconnects(tmp_path):
    data = tmp_path / "data"
    f = DayFile(data / "raw" / "ws")
    for i, t in enumerate(["trade", "trade", "ticker"]):
        f.write(DAY0 + 100 * S + i, json.dumps({"type": t}))
    f.write(DAY0 + 105 * S, "not json")
    f.close()
    gaps = data / "gaps.ndjson"
    log_gap(gaps, "ws", "disconnect", DAY0 - 10 * S, DAY0 + 10 * S)                 # 10 s inside the day
    log_gap(gaps, "rest", "http_error", DAY0 + 3060 * S, DAY0 + 3090 * S)           # 30 s
    st = day_stats(data, "2026-12-28")
    assert (st.ws_msgs, st.ws_by_type) == (4, {"trade": 2, "ticker": 1, "?": 1})
    assert st.ws_per_s_mean == pytest.approx(0.8) and st.ws_per_s_peak == 3
    assert st.gap_s == {"ws/disconnect": 10.0, "rest/http_error": 30.0}
    assert st.reconnects == 1
    [seg] = (data / "raw" / "ws").iterdir()
    assert st.raw_mb == {"ws": seg.stat().st_size / 1e6}

def test_render_without_ws_says_na(tmp_path):
    out = render(day_stats(tmp_path / "data", "2026-12-28"), "2026-12-28", free_bytes=10**9)
    assert "| WS messages/s — mean / peak | n/a |" in out
    assert "| Seconds of gap/day | 0 |" in out
```

- [ ] **Step 2: Run them and confirm they fail.** Run `.venv/bin/pytest tests/test_daily_report.py -v`. Expected: FAIL with `ModuleNotFoundError: scripts.daily_report`.
- [ ] **Step 3: Implement** `DayStats`, `day_stats`, `render` and `main`.
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass.
- [ ] **Step 5: Commit:** `git add scripts/daily_report.py tests/test_daily_report.py && git commit -m "daily_report: Milestone 6 soak metrics for one day"`

### Task 3 (Ezra, by hand): use it in the soak

- [ ] **Step 1: Run it daily.** During the soak, run `.venv/bin/python -m scripts.daily_report` each morning, and paste the rows into `plan.md` → Milestone 6 with the date.
- [ ] **Step 2: Tune the threshold.** After a week, set `health.orderbook_silent_s` from the longest quiet spell the report and the heartbeats show, plus a margin.
