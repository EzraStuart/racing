# NWS Station-Observation Recorder Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Record every NWS observation for each Kalshi settlement station, raw and stamped with our receive time, next to the Kalshi data.

**Architecture:** A third process, `recorder/weather_poller.py`, polls `GET https://api.weather.gov/stations/{id}/observations?limit=3` for each station every 60 s. It reuses `RestClient`, generalised to take a gap `source`, a raw sub-directory and static headers, and a `Scheduler` extracted from `rest_poller.Poller`. The raw line format and segment files stay exactly as they are.

**Tech Stack:** Python ≥ 3.11, requests, pytest. No new dependencies.

**Spec:** Easy win 1 of the 2026-12-28 recorder review (summary: trading-bot `progress.md`, Log, 2026-12-28). The facts it relies on are in Context below.

## Context (checked by live calls, 2026-12-28 ~01:30Z)
- **Poll the list endpoint, not `/latest`.** At 01:33Z `/stations/KNYC/observations/latest` returned 23:51Z, but `/stations/KNYC/observations?limit=3` already listed 00:51Z. For KMDW and KMIA the two agreed.
- **Shape:** a GeoJSON `FeatureCollection`, newest first. Each feature's `properties` has `station` (a URL ending in the ID), `timestamp` (ISO 8601 with `+00:00`), `temperature` `{unitCode: "wmoUnit:degC", value}`, and `rawMessage` (the METAR).
- **Size:** a `limit=3` response is ~13–15 KB. 18 stations every 60 s ≈ 360 MB/day raw before gzip.
- **User-Agent:** NWS asks clients to send a User-Agent that identifies the app and gives a contact. Ezra chooses the value; the code ships no default.
- **Settlement:** 59 of the 63 `KXHIGH*` series settle on The Weather Company. `rules_primary` still names the station, e.g. "New York City (CLINYC)". This feed is the live information, not the settlement value (that is plan `settlement-sources`).

## Global Constraints
- Python ≥ 3.11 (`tomllib`). No new dependencies.
- Raw first: every response is written before it is parsed, as `<recv_ns>\t<meta json>\t<body>`, via `DayFile` segments.
- State advances only after the data it covers is written.
- No personal details in code or committed config: `weather.user_agent` defaults to `""`, and the process refuses to start without it.
- Config errors exit 78; systemd's `RestartPreventExitStatus=78` stops a restart loop (as for `ws_recorder`).
- Test command: `.venv/bin/pytest`.

## Review Focus
1. One station failing (404/500) must not stop the other stations' polls in that pass. Test in Task 3.
2. A station ID in config with lower case or spaces (`"knyc "`) must be polled as `KNYC`. Test in Task 3.
3. Weather disabled, or `user_agent` empty, must exit 78, not restart-loop. Test in Task 4.
4. With weather disabled, the healthcheck must not alert on a missing `weather_poller` heartbeat. Test in Task 4.
5. SIGTERM during a pass must stop within one request, without marking the task failed. Test in Task 2.

---

### Task 1: Generalise `RestClient`

**Files:**
- Modify: `recorder/rest_client.py` (`RestClient.__init__`, `get`)
- Test: `tests/test_rest.py`

**Interfaces:**
- Produces: `RestClient(base_url, data_dir, signer=None, rate_rps=10.0, session=None, max_attempts=5, sleep=time.sleep, source="rest", raw_subdir="rest", headers=None)`.
  - Records go to `data_dir/raw/<raw_subdir>/<stream>/`.
  - Gap records carry `source`.
  - `headers` is sent on every request; signer headers win on a clash.
  - The defaults keep today's behaviour.

- [ ] **Step 1: Write the failing test.** `FakeSession` gains `prefix="https://x/trade-api/v2"` (path = `url[len(prefix):]`) and records each call's headers in `self.headers`.

```python
def test_client_for_another_source_records_and_logs_under_it(make_cfg):
    cfg = make_cfg()
    s = FakeSession(lambda path, p: (503, {}), prefix="https://api.weather.gov")
    c = RestClient("https://api.weather.gov", cfg["data_dir"], session=s, rate_rps=1e6,
                   sleep=lambda _: None, max_attempts=1, source="nws", raw_subdir="nws",
                   headers={"User-Agent": "ua-test"})
    assert c.get("/stations/KNYC/observations", {"limit": 3}, stream="nws_obs") is None
    c.close()
    assert s.headers == [{"User-Agent": "ua-test"}]
    assert len(list((cfg["data_dir"] / "raw" / "nws" / "nws_obs").glob("*.ndjson.gz"))) == 1
    [g] = [json.loads(l) for l in (cfg["data_dir"] / "gaps.ndjson").read_text().splitlines()]
    assert (g["source"], g["path"]) == ("nws", "/stations/KNYC/observations")
```

- [ ] **Step 2: Run it and confirm it fails.** Run `.venv/bin/pytest tests/test_rest.py -k another_source -v`. Expected: FAIL with `TypeError: ... unexpected keyword argument 'source'`.
- [ ] **Step 3: Add the three parameters** to `RestClient`, and use them in `__init__` (`raw_dir`) and `get` (headers, `log_gap(source=...)`).
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass, including the existing REST tests.
- [ ] **Step 5: Commit:** `git commit -am "RestClient: configurable gap source, raw sub-directory and headers"`

### Task 2: Extract `Scheduler` from `Poller`

**Files:**
- Create: `recorder/scheduler.py`
- Modify: `recorder/rest_poller.py`. `Poller` delegates to a `Scheduler`; `StopRequested` moves to `scheduler.py` and is re-imported here.
- Test: `tests/test_scheduler.py`; the existing `tests/test_rest.py` is the safety net.

**Interfaces:**
- Produces `class StopRequested(Exception)`.
- Produces `Scheduler(tasks: list[tuple[str, float, Callable[[], None]]], heartbeat_path: Path, proc: str, heartbeat_interval_s: float, heartbeat_fields: Callable[[], dict] = dict, sleep=time.sleep, monotonic=time.monotonic)`, with:
  - `.status: dict[str, dict]`: `{name: {"last_ok_ns", "last_error", "failures"}}`.
  - `.delay(name: str, seconds: float) -> None`: makes the task due `seconds` from now.
  - `.run_due() -> None`: today's `Poller.run_due` logic.
  - `.run(should_stop: Callable[[], bool], on_tick: Callable[[], None] = lambda: None) -> None`. Each loop: `run_due()`, `on_tick()`, a heartbeat if one is due, then `sleep(1)`. One last heartbeat on exit. A heartbeat is `write_heartbeat(heartbeat_path, proc=proc, tasks=status, **heartbeat_fields())`.
- `Poller` keeps its public API: `Poller(cfg, client, clock, sleep)`, the task methods, `.status`, `.run(should_stop)`. It passes `on_tick=client.roll` and `heartbeat_fields=lambda: {"mode": cfg["mode"]}`, and replaces the full-scan restart skip with `scheduler.delay("full_scan", remaining)`.

- [ ] **Step 1: Write the failing tests.**

```python
def test_failures_count_up_and_reset_on_success(tmp_path):
    calls, now = [], [0.0]
    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError("boom")
    s = Scheduler([("t", 10, flaky)], tmp_path / "hb.json", "p", 30, monotonic=lambda: now[0])
    s.run_due()
    assert (s.status["t"]["failures"], s.status["t"]["last_error"]) == (1, "RuntimeError: boom")
    s.run_due()
    assert len(calls) == 1                      # not due again until 10 s later
    now[0] = 10; s.run_due(); assert s.status["t"]["failures"] == 2
    now[0] = 20; s.run_due(); assert (s.status["t"]["failures"], s.status["t"]["last_error"]) == (0, None)

def test_stop_requested_ends_the_pass_and_leaves_the_task_due(tmp_path):
    ran, stopping = [], [True]
    def a():
        if stopping[0]:
            raise StopRequested()
        ran.append("a")
    s = Scheduler([("a", 10, a), ("b", 10, lambda: ran.append("b"))], tmp_path / "hb.json", "p", 30,
                  monotonic=lambda: 0.0)
    s.run_due()
    assert ran == [] and s.status["a"]["failures"] == 0
    stopping[0] = False
    s.run_due()
    assert ran == ["a", "b"]

def test_run_ticks_and_writes_the_heartbeat(tmp_path):
    ticks, stop = [], []
    s = Scheduler([], tmp_path / "hb.json", "p", 30, heartbeat_fields=lambda: {"mode": "ws"}, sleep=stop.append)
    s.run(lambda: bool(stop), on_tick=lambda: ticks.append(1))
    hb = read_json(tmp_path / "hb.json")
    assert (hb["proc"], hb["mode"], hb["tasks"], ticks) == ("p", "ws", {}, [1])
```

  Also add, to `tests/test_rest.py`, a test for the full-scan restart skip (untested today):

```python
def test_restart_does_not_redo_a_recent_full_scan(make_cfg):
    cfg = make_cfg()
    write_json_atomic(cfg["data_dir"] / "state" / "poller_cursors.json", {"full_scan_s": 1_000_000 - 3600})
    c = client(cfg, lambda path, p: (200, {"cursor": ""}))
    Poller(cfg, c, clock=lambda: 1_000_000).run_due()
    assert "/series" not in [path for path, _ in c.session.calls]
```

- [ ] **Step 2: Run them and confirm they fail.** Run `.venv/bin/pytest tests/test_scheduler.py tests/test_rest.py -v`. Expected: `test_scheduler.py` fails to import `recorder.scheduler`. `test_restart_does_not_redo_a_recent_full_scan` passes on the old code, which is fine: it guards the refactor.
- [ ] **Step 3: Create `recorder/scheduler.py`** and rewire `Poller` to use it, as in Interfaces.
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass.
- [ ] **Step 5: Commit:** `git commit -am "Extract Scheduler from Poller"` (add the new files first).

### Task 3: `WeatherPoller` observations task

**Files:**
- Create: `recorder/weather_poller.py`
- Modify:
  - `recorder/config.py`: a new `DEFAULTS["weather"]`, plus `NWS_URL = "https://api.weather.gov"` and `cfg["nws_url"] = cfg["endpoints"].get("nws") or NWS_URL`.
  - `config.toml`: add a `[weather]` block with comments.
- Test: `tests/test_weather.py`

**Interfaces:**
- Consumes `RestClient(source=, raw_subdir=, headers=)` (Task 1) and `Scheduler` (Task 2).
- Config: `weather = {"enabled": False, "user_agent": "", "stations": [], "obs_interval_s": 60, "obs_limit": 3, "rate_limit_rps": 2, "heartbeat_interval_s": 30}`.
- Produces `WeatherPoller(cfg: dict, client: RestClient, sleep=time.sleep)`, with:
  - `.stations: list[str]`: the config IDs, `.strip().upper()`.
  - `.observations() -> None`: one `GET /stations/{id}/observations` with `{"limit": obs_limit}` to stream `"nws_obs"` per station. A failure (`get` returns `None`) doesn't stop the others. After the pass, if any failed, it raises `RuntimeError("observations failed for KMDW, ...")`.
  - `.run(should_stop) -> None`: a `Scheduler` with the task `("observations", obs_interval_s, self.observations)`, proc `"weather_poller"`, heartbeat `data/state/weather_poller.heartbeat.json`, and `on_tick=client.roll`.
- Produces `make_client(cfg: dict) -> RestClient`: `RestClient(cfg["nws_url"], cfg["data_dir"], rate_rps=weather.rate_limit_rps, source="nws", raw_subdir="nws", headers={"User-Agent": user_agent, "Accept": "application/geo+json"})`.

- [ ] **Step 1: Write the failing test.**

```python
def test_polls_every_station_and_continues_past_a_failure(make_cfg):
    cfg = make_cfg(weather={"enabled": True, "user_agent": "t", "stations": ["knyc ", "KMDW", "KMIA"]})
    def handler(path, p):
        return (500, {}) if path.startswith("/stations/KMDW") else (200, {"type": "FeatureCollection", "features": []})
    c = nws_client(cfg, handler)   # test helper: RestClient(source="nws", ...) over FakeSession, max_attempts=1
    with pytest.raises(RuntimeError, match="KMDW"):
        WeatherPoller(cfg, c).observations()
    assert c.session.calls == [("/stations/KNYC/observations", {"limit": 3}),
                               ("/stations/KMDW/observations", {"limit": 3}),
                               ("/stations/KMIA/observations", {"limit": 3})]
```

- [ ] **Step 2: Run it and confirm it fails.** Run `.venv/bin/pytest tests/test_weather.py -v`. Expected: FAIL with `ModuleNotFoundError: recorder.weather_poller`.
- [ ] **Step 3: Implement** `WeatherPoller`, `make_client` and the config defaults.
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass.
- [ ] **Step 5: Commit:** `git commit -am "Add NWS observation poller"` (add the new files first).

### Task 4: Entry point, systemd unit, healthcheck, docs

**Files:**
- Modify:
  - `recorder/weather_poller.py`: `main()`.
  - `scripts/healthcheck.py:57`: the `procs` list.
  - `plan.md`: Layout, Modes, Deploying.
- Create: `systemd/kalshi-weather.service`, a copy of `kalshi-rest.service` with `ExecStart=... -m recorder.weather_poller` and `RestartPreventExitStatus=78`.
- Test: `tests/test_weather.py`, plus a new `tests/test_healthcheck.py`.

**Interfaces:**
- `main() -> None`. It exits 78 when `weather.enabled` is false or `weather.user_agent.strip()` is empty; otherwise it runs like `rest_poller.main`, with SIGINT/SIGTERM setting a stop flag.
- Healthcheck: `procs` gets `"weather_poller"` when `cfg["weather"]["enabled"]`. Its task failures use the existing non-WS branch.

- [ ] **Step 1: Write the failing tests.**

```python
@pytest.mark.parametrize("weather", ['enabled = false\nuser_agent = "x"', 'enabled = true\nuser_agent = "  "'])
def test_main_exits_78_when_disabled_or_without_a_user_agent(tmp_path, monkeypatch, weather):
    toml = tmp_path / "c.toml"
    toml.write_text(f'[paths]\ndata_dir = "{tmp_path / "d"}"\n[weather]\n{weather}\n')
    monkeypatch.setenv("KALSHI_CONFIG", str(toml))
    with pytest.raises(SystemExit) as e:
        weather_poller.main()
    assert e.value.code == 78

def test_weather_heartbeat_is_checked_only_when_enabled(make_cfg):
    keys = lambda cfg: {k for k, _ in check(cfg)[0]}
    assert "weather_poller.missing" in keys(make_cfg(weather={"enabled": True}))
    assert "weather_poller.missing" not in keys(make_cfg())
```

- [ ] **Step 2: Run them and confirm they fail.** Run `.venv/bin/pytest tests/test_weather.py tests/test_healthcheck.py -v`. Expected: FAIL (`main` missing; no `weather_poller.missing` key).
- [ ] **Step 3: Implement** `main()` and the healthcheck change; add the systemd unit; update `plan.md`:
  - Layout: add `weather_poller.py`, `raw/nws/nws_obs/` and `kalshi-weather`.
  - Deploying: set `[weather]`, then `systemctl enable --now kalshi-weather`.
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass.
- [ ] **Step 5: Commit:** `git commit -am "weather_poller entry point, systemd unit and healthcheck"` (add the new files first).

### Task 5 (Ezra, by hand): stations and User-Agent

- [ ] **Step 1: Map each series to its station.** For each US daily-high series you record, read one market's `rules_primary` ("…recorded at New York City (CLINYC)…"). Map the CLI code to its ICAO station: usually `K` + code (CLINYC → KNYC, CLIMDW → KMDW), but check each one against the station named in that CLI product.
- [ ] **Step 2: Configure.** Set `[weather] enabled = true`, `stations = [...]` and `user_agent` in the server's `config.toml`. Don't commit a personal contact.
- [ ] **Step 3: Smoke-test.** Run `.venv/bin/python -m recorder.weather_poller` for 5 minutes. Then `zcat data/raw/nws/nws_obs/*.ndjson.gz | head -c 600`. Expected: lines starting `<recv_ns>\t{"method":"GET",...,"status":200}\t{"type":"FeatureCollection"`.
