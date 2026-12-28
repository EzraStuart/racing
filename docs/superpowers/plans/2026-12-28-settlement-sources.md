# Settlement-Source Recorder Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Record what each daily-high market actually settles on, so later analysis can find where the two sources disagree. There are two sources:
- **The Weather Company's published values.** The settlement source for 59 of 63 `KXHIGH*` series as of 2026-12-28.
- **The NWS Daily Climate Report (CLI)** for the same station, preliminary and final. This is the official station report.

**Architecture:** Two more tasks in the `weather_poller` from the `nws-observations` plan:
- **`cli`** reads the NWS products API. A seen-set state file means each product is fetched once.
- **`twc`** reads the JSON endpoint behind `weather.com/kalshi`, once Ezra has identified it (Task 2).

Every response is recorded raw. Parsing and comparison come later, once data exists.

**Tech Stack:** Python ≥ 3.11, requests, pytest. No new dependencies.

**Spec:** Easy win 3 of the 2026-12-28 recorder review, reframed by the settlement finding below. **Prerequisite:** the `nws-observations` plan is merged (it provides `WeatherPoller`, `Scheduler`, and `RestClient(source=, raw_subdir=, headers=)`).

## Context (checked by live calls, 2026-12-28)
- **NYC settles on The Weather Company.** `GET /series/KXHIGHNY` gives `settlement_sources: [{"name": "The Weather Company", "url": "https://weather.com/kalshi"}]`.
  - `rules_primary`: "If the maximum temperature recorded at New York City (CLINYC) for Dec 28, 2026, is greater than 55° fahrenheit according to The Weather Company, then the market resolves to Yes."
  - `rules_secondary`: "Preliminary Weather Company data may be subject to rounding and conversion differences from the final reported value."
- **Still on NWS:**
  - `KXHIGHTEMPDEN`: CLI, issued by DEN.
  - `KXHIGHHOU` and `KXHIGHOU`: CLI, issued by HOU.
  - `KXHIGHUS`: WPC national high.
- **`weather.com/kalshi`** is a Next.js app titled "The Weather Company | Kalshi Weather Data" ("Climate Data Portal · Official Climate Reports · Domestic / International · Daily Climate"). Its data comes from an API the page calls; that API is not identified yet.
- **NWS endpoints:**
  - `GET https://api.weather.gov/products/types/CLI/locations/NYC` returns `{"@graph": [{"id", "issuanceTime", "issuingOffice", "productCode", "productName", ...}]}`, with 14 items on 2026-12-28, newest first.
  - `GET /products/{id}` returns `{"id", "issuanceTime", "productText", ...}`. `productText` contains the block "TEMPERATURE (F) / TODAY / MAXIMUM 47 242 PM …".

## Global Constraints
- The same constraints as `nws-observations`: raw first, state after data, no personal details, exit 78 on config errors.
- **Gate on Task 2:** if the TWC endpoint needs a login or an API key, don't build Task 3. Record only the CLI, and note why in `recon.md`.
- Test command: `.venv/bin/pytest`.

## Review Focus
1. A CLI product that is listed but fails to fetch must be retried on the next pass, not marked seen. Test in Task 1.
2. The seen-set must not grow for ever: keep only IDs still in the latest listing. Test in Task 1.
3. A restart must not refetch products already fetched (state on disk). Test in Task 1.
4. Location codes in config are normalised (`"nyc"` → `NYC`). Test in Task 1.
5. A TWC response that is a 200 HTML page instead of JSON is still recorded raw, but the pass counts as failed. Test in Task 3.

---

### Task 1: CLI product task

**Files:**
- Modify:
  - `recorder/weather_poller.py`: `WeatherPoller.cli`, registered as a scheduler task.
  - `recorder/config.py`: add `weather.cli_locations = []` and `weather.cli_interval_s = 900`.
  - `config.toml`
- Test: `tests/test_weather.py`

**Interfaces:**
- Consumes `WeatherPoller` and its NWS client from `nws-observations`.
- Produces `WeatherPoller.cli() -> None`. For each location (`.strip().upper()`):
  - It calls `GET /products/types/CLI/locations/{LOC}` to stream `"nws_cli_list"`.
  - For each listed `id` not already seen, it calls `GET /products/{id}` to stream `"nws_cli"`.
- The seen-set lives in `data/state/cli_seen.json`, as `{LOC: [ids]}`.
  - It is written after each successful product fetch.
  - It is rewritten to hold only IDs still in the current listing.
- When any fetch failed, the pass ends by raising `RuntimeError` naming the locations.

- [ ] **Step 1: Write the failing tests.**

```python
def cli_handler(listing_ids, fail=()):
    def handler(path, p):
        if path.startswith("/products/types/CLI/locations/"):
            return 200, {"@graph": [{"id": i} for i in listing_ids()]}
        pid = path.rsplit("/", 1)[1]
        return (500, {}) if pid in fail else (200, {"id": pid, "productText": "..."})
    return handler

def fetched(c):
    return [path for path, _ in c.session.calls if path.startswith("/products/p")]

def test_each_new_cli_product_is_fetched_once_even_across_restarts(make_cfg):
    cfg = make_cfg(weather={"enabled": True, "user_agent": "t", "cli_locations": ["nyc"]})
    c = nws_client(cfg, cli_handler(lambda: ["p2", "p1"]))
    WeatherPoller(cfg, c).cli()
    WeatherPoller(cfg, c).cli()                     # a restart: the state is on disk
    assert c.session.calls[0][0] == "/products/types/CLI/locations/NYC"
    assert fetched(c) == ["/products/p2", "/products/p1"]

def test_failed_product_is_retried_and_unlisted_ids_are_forgotten(make_cfg):
    cfg = make_cfg(weather={"enabled": True, "user_agent": "t", "cli_locations": ["NYC"]})
    listing = [["p2", "p1"]]
    c = nws_client(cfg, cli_handler(lambda: listing[0], fail={"p2"}))
    with pytest.raises(RuntimeError, match="NYC"):
        WeatherPoller(cfg, c).cli()
    assert read_json(cfg["data_dir"] / "state" / "cli_seen.json") == {"NYC": ["p1"]}
    listing[0] = ["p3", "p2"]                       # p1 drops off the listing
    c.session.handler = cli_handler(lambda: listing[0])
    WeatherPoller(cfg, c).cli()
    assert fetched(c)[-2:] == ["/products/p3", "/products/p2"]
    assert sorted(read_json(cfg["data_dir"] / "state" / "cli_seen.json")["NYC"]) == ["p2", "p3"]
```

- [ ] **Step 2: Run them and confirm they fail.** Run `.venv/bin/pytest tests/test_weather.py -k cli -v`. Expected: FAIL with `AttributeError: 'WeatherPoller' object has no attribute 'cli'`.
- [ ] **Step 3: Implement** `cli()` and its config, and register `("cli", cli_interval_s, self.cli)` when `cli_locations` is non-empty.
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass.
- [ ] **Step 5: Commit:** `git commit -am "weather_poller: record NWS CLI products"`

### Task 2 (Ezra, by hand): find the Weather Company endpoint

- [ ] **Step 1: Find the request.** Open `https://weather.com/kalshi` with the browser's developer tools on the Network tab (filter: Fetch/XHR). Choose Domestic → Daily Climate, a station (e.g. New York City) and a date. Find the request whose response contains that day's maximum temperature.
- [ ] **Step 2: Record it in `recon.md`.** Add a section "The Weather Company (settlement source)" with:
  - the URL pattern and query parameters, including how the station and date are encoded;
  - any required headers;
  - a trimmed example response, and which field is the daily maximum;
  - whether preliminary and final values are distinguishable.
- [ ] **Step 3: Apply the gate** (Global Constraints). If it fails, mark Task 3 "not built" with the reason, and stop here.

### Task 3: Weather Company task (only if Task 2 passed its gate)

**Files:**
- Modify: `recorder/weather_poller.py`, `recorder/config.py`, `config.toml`
- Test: `tests/test_weather.py`

**Interfaces:**
- `WeatherPoller` gains a `clock=time.time` constructor keyword (after `client`), used to choose the dates.
- Config: `weather.twc_url` (base URL, from `recon.md`), `weather.twc_stations = []` (station keys in the endpoint's own encoding, from `recon.md`), `weather.twc_interval_s = 900`.
- Produces `WeatherPoller.twc() -> None`. Each pass makes one GET per station, for today's and yesterday's local date (preliminary and final), to stream `"twc_climate"`. It uses a second client, `RestClient(twc_url, data_dir, source="twc", raw_subdir="twc", headers=<from recon.md>)`. After the pass, any failure raises `RuntimeError` naming the stations.
- The path and parameter shape come from `recon.md`. They are the one thing this task fixes when it starts.

- [ ] **Step 1: Write the failing tests.**
  - `test_twc_requests_each_station_for_today_and_yesterday`: with an injected clock at 2026-12-28T15:00Z and `twc_stations = [A, B]`, the session sees exactly 4 calls (A today, A yesterday, B today, B yesterday). The parameters are the literal values `recon.md` documents for those dates.
  - `test_twc_html_body_is_recorded_and_fails_the_pass`: the handler returns 200 with an HTML body. `twc()` raises `RuntimeError`, and the raw file under `raw/twc/twc_climate/` contains the HTML.
- [ ] **Step 2: Run them and confirm they fail.** Run `.venv/bin/pytest tests/test_weather.py -k twc -v`. Expected: FAIL (`twc` not defined).
- [ ] **Step 3: Implement** `twc()`, the second client and the config; register the task when `twc_stations` is non-empty.
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass.
- [ ] **Step 5: Commit:** `git commit -am "weather_poller: record The Weather Company climate values"`

## Not in this plan
Parsing the CLI text and the TWC values, and the disagreement report (TWC vs CLI, preliminary vs final, per station-day). Plan those once two weeks of data exist, so the parser is written against real text.
