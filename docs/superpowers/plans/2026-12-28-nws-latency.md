# NWS Latency Report Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Measure, per station, how late NWS observations reach us. That settles Open decision 3: the free NWS API, or Synoptic's paid 1-minute feed at ~2–5 min.

**Architecture:** `scripts/nws_latency.py` reads the `data/raw/nws/nws_obs/` segments written by the `nws-observations` plan. It finds the first `recv_ns` at which each (station, observation timestamp) appeared, and reports latency = first sighting − observation time, per station. Pure functions with a thin CLI, like `scripts/replay_check.py`.

**Tech Stack:** Python ≥ 3.11 standard library (`json`, `statistics`, `datetime`), pytest.

**Spec:** Easy win 2 of the 2026-12-28 recorder review (trading-bot `progress.md`, Log, 2026-12-28). **Prerequisite:** the `nws-observations` plan is merged and has recorded at least 7 days.

## Context
- **A raw line's text** is `<meta json>\t<body>`. `meta.status` is the HTTP status. The body is a `FeatureCollection`, and each feature has `properties.station` (`https://api.weather.gov/stations/KNYC`) and `properties.timestamp` (`2026-12-28T00:51:00+00:00`).
- **One manual sample, 2026-12-28 01:33Z:** the newest KNYC, KMDW and KMIA observations were 40–43 min old. KNYC's `/latest` was a further hour behind. That's one sample, not a measurement; this plan makes the measurement.
- **Resolution:** polling every `obs_interval_s` (60 s) means the first sighting overstates the true delay by 0 to 60 s. Report the raw numbers and state the poll interval next to them; don't "correct" them.

## Global Constraints
- Standard library only. Read files with `recorder.storage.read_lines`, and pick files as `replay_check.pick` does (`--date`, repeatable, default all).
- Never crash on one bad record: skip it.
- Test command: `.venv/bin/pytest`.

## Review Focus
1. Error responses (`status` ≠ 200) and unparseable bodies are skipped, not fatal. Test in Task 1.
2. The same observation seen in many polls counts once, at its first sighting. Test in Task 1.
3. A station with a single observation has p90 = median = max = that value, with no `statistics` error. Test in Task 2.
4. Timestamps with a `+00:00` offset convert to exact UTC nanoseconds. Test in Task 1, using literal epoch values.
5. No data for the chosen dates prints `no observations` and exits 0. Test in Task 2.

---

### Task 1: Parse observations and find first sightings

**Files:**
- Create: `scripts/nws_latency.py`
- Test: `tests/test_nws_latency.py`

**Interfaces:**
- Produces `obs_keys(text: str) -> list[tuple[str, int]]`. For one raw line's text it returns `(station_id, obs_ns)` per feature when `meta.status == 200`, else `[]`.
  - `station_id` is the last path segment of `properties.station`.
  - `obs_ns` is `properties.timestamp` as int UTC nanoseconds.
  - It returns `[]` on any parse error.
- Produces `first_seen(lines: Iterable[tuple[int, str]]) -> dict[tuple[str, int], int]`: the minimum `recv_ns` per key.

- [ ] **Step 1: Write the failing test.** The epoch values are hand-computed.

```python
S = 10**9
OBS_KNYC = 1798419060 * S   # 2026-12-28T00:51:00Z
OBS_KMDW = 1798419180 * S   # 2026-12-28T00:53:00Z

def feat(station, ts):
    return {"properties": {"station": f"https://api.weather.gov/stations/{station}", "timestamp": ts}}

def line(recv_s, status, features):
    return recv_s * S, json.dumps({"status": status}) + "\t" + json.dumps({"type": "FeatureCollection", "features": features})

def test_first_sighting_wins_and_bad_records_are_skipped():
    nyc = feat("KNYC", "2026-12-28T00:51:00+00:00")
    lines = [line(1798419930, 200, [nyc]),                                            # 01:05:30
             line(1798419960, 200, [nyc, feat("KMDW", "2026-12-28T00:53:00+00:00")]),  # 01:06:00
             line(1798420020, 503, [feat("KMIA", "2026-12-28T00:53:00+00:00")]),
             (1798420080 * S, '{"status":200}\tnot json')]
    assert first_seen(lines) == {("KNYC", OBS_KNYC): 1798419930 * S, ("KMDW", OBS_KMDW): 1798419960 * S}
```

- [ ] **Step 2: Run it and confirm it fails.** Run `.venv/bin/pytest tests/test_nws_latency.py -v`. Expected: FAIL with `ModuleNotFoundError: scripts.nws_latency`.
- [ ] **Step 3: Implement** `obs_keys` and `first_seen`, using `datetime.fromisoformat(ts)` and integer arithmetic for the nanoseconds (not `timestamp() * 1e9`).
- [ ] **Step 4: Run it and confirm it passes.** Run `.venv/bin/pytest tests/test_nws_latency.py -v`. Expected: PASS.
- [ ] **Step 5: Commit:** `git add scripts/nws_latency.py tests/test_nws_latency.py && git commit -m "nws_latency: first sighting of each observation"`

### Task 2: Summary table and CLI

**Files:**
- Modify: `scripts/nws_latency.py`
- Test: `tests/test_nws_latency.py`

**Interfaces:**
- Produces `summarise(seen: dict[tuple[str, int], int]) -> dict[str, dict]`.
  - It returns `{station: {"n", "median_min", "p90_min", "max_min"}}`, with latency in minutes = `(recv_ns − obs_ns) / 60e9`.
  - p90 = `statistics.quantiles(xs, n=10, method="inclusive")[8]` when n ≥ 2, else the single value.
- Produces `main() -> int`, with `--date` repeatable, reading `cfg["data_dir"] / "raw" / "nws" / "nws_obs"`. It prints a markdown table sorted by station (`| station | n | median min | p90 min | max min |`), then a line `poll interval: <obs_interval_s> s`. It prints `no observations` when the table is empty, and returns 0.

- [ ] **Step 1: Write the failing tests.**

```python
def test_summary_per_station():
    seen = {("KNYC", i * 60 * S): 2 * i * 60 * S for i in range(1, 11)}  # latencies 1..10 min
    seen[("KMDW", OBS_KMDW)] = OBS_KMDW + 870 * S                          # one observation, 14.5 min
    assert summarise(seen) == {
        "KNYC": {"n": 10, "median_min": 5.5, "p90_min": 9.1, "max_min": 10.0},
        "KMDW": {"n": 1, "median_min": 14.5, "p90_min": 14.5, "max_min": 14.5},
    }

def test_main_with_no_data_says_so(make_cfg, monkeypatch, capsys):
    cfg = make_cfg()
    monkeypatch.setattr(nws_latency.config_mod, "load", lambda: cfg)
    monkeypatch.setattr(sys, "argv", ["nws_latency"])
    assert nws_latency.main() == 0
    assert "no observations" in capsys.readouterr().out
```

  `p90_min` must be compared with `pytest.approx(9.1)`, because the quantile is a float.
- [ ] **Step 2: Run them and confirm they fail.** Run `.venv/bin/pytest tests/test_nws_latency.py -v`. Expected: FAIL (`summarise` and `main` not defined).
- [ ] **Step 3: Implement** `summarise` and `main`.
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass.
- [ ] **Step 5: Commit:** `git commit -am "nws_latency: per-station summary and CLI"`

### Task 3 (Ezra, by hand): run it and record the answer

- [ ] **Step 1: Run the report.** After ≥ 7 days of recording, run `.venv/bin/python -m scripts.nws_latency`.
- [ ] **Step 2: Record the results.** Paste the table, the date range and the poll interval into trading-bot `knowledge/weather-markets.md` (Data feeds), dated and sourced to this script.
- [ ] **Step 3: Decide.** Compare each settlement station's median and p90 with Synoptic's 2–5 min. Log the decision on Open decision 3 in trading-bot `progress.md` and `CLAUDE.md`.
