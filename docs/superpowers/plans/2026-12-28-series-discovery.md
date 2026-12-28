# Series Discovery by Rule Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Choose which series get order books by rules over Kalshi's series metadata (ticker prefix, tags, frequency, category), instead of a hand-kept list. New weather series are then picked up automatically.

**Architecture:**
- **Index:** `full_scan` already fetches `GET /series` daily. Once that succeeds, it also writes a trimmed index to `data/state/series_index.json`.
- **Discovery:** `discovery` resolves the explicit `orderbook_series`, plus every indexed series matching `orderbook_series_rules`, then fetches open markets per series as it does now.
- **Matching:** a pure, separately tested module, `recorder/series_rules.py`.

**Tech Stack:** Python ≥ 3.11, pytest.

**Spec:** Easy win 4 of the 2026-12-28 recorder review (trading-bot `progress.md`, Log, 2026-12-28).

## Context (live `GET /series?category=Climate and Weather`, 2026-12-28)
- **The category has 710 series.**
  - 63 tickers start `KXHIGH`. Only 39 of those carry the tag `"Daily temperature"`; the 24 without it include `KXHIGHUS` and international ones like `KXHIGHTEGLL` and `KXHIGHTLFPG`.
  - The tag also covers 49 other series (`KXLOW*` and others). Some `KXLOWT*` series (e.g. `KXLOWTZSPD`) have `tags: null`.
- **So no single field is a clean filter.** Rules combine fields and are ORed together.
- **Series object keys:** `additional_prohibitions, categories, category, contract_terms_url, contract_url, exchange_index, fee_multiplier, fee_type, frequency, last_updated_ts, settlement_sources, tags, ticker, title`.
- **Cost:** discovery makes one `/markets` request per series. ~90 series every 5 min is ~9 s at 10 req/s, which is fine.

## Global Constraints
- Config typos fail loudly. A rule key outside `{"ticker_prefix", "tags_any", "frequency", "category"}`, or an empty rule, is a `ValueError` at config load.
- `subscriptions.json` keeps its format (`{"generated_ns", "series", "orderbook_tickers"}`). `series` becomes the resolved list.
- Test command: `.venv/bin/pytest`.

## Review Focus
1. If `series_index.json` is missing (first start: discovery runs before the first full scan), discovery uses the explicit list only and doesn't crash. Test in Task 2.
2. An empty rule `{}` would match every series (~14.5k), so it is rejected at load. Test in Task 1.
3. A series with `tags: null` is treated as having no tags. Test in Task 1.
4. A series both matched and listed explicitly is fetched once. Test in Task 2.
5. A failed `GET /series` leaves the previous index in place. Test in Task 2.

---

### Task 1: Rule matching and config validation

**Files:**
- Create: `recorder/series_rules.py`
- Modify: `recorder/config.py`. Add `DEFAULTS["recording"]["orderbook_series_rules"] = []`, and call `validate_rules` in `load()`.
- Test: `tests/test_series_rules.py`

**Interfaces:**
- Produces `RULE_KEYS = frozenset({"ticker_prefix", "tags_any", "frequency", "category"})`.
- Produces `validate_rules(rules: list[dict]) -> None`, raising `ValueError` on an empty rule or an unknown key.
- Produces `match_series(series: list[dict], rules: list[dict]) -> list[str]`: sorted tickers. A rule matches a series when every key it has matches:
  - `ticker_prefix`: `ticker.startswith`;
  - `tags_any`: any of its tags is in `series["tags"] or []`;
  - `frequency` and `category`: equality.

- [ ] **Step 1: Write the failing tests.** The fixtures are from the 2026-12-28 data.

```python
NY  = {"ticker": "KXHIGHNY", "tags": ["Daily temperature"], "frequency": "daily", "category": "Climate and Weather"}
LHR = {"ticker": "KXHIGHTEGLL", "tags": None, "frequency": "daily", "category": "Climate and Weather"}
US  = {"ticker": "KXHIGHUS", "tags": [], "frequency": "daily", "category": "Climate and Weather"}
LOW = {"ticker": "KXLOWTZSPD", "tags": None, "frequency": "daily", "category": "Climate and Weather"}
ALL = [NY, LHR, US, LOW]

def test_rules_and_within_a_rule_or_across_rules():
    assert match_series(ALL, [{"ticker_prefix": "KXHIGH"}]) == ["KXHIGHNY", "KXHIGHTEGLL", "KXHIGHUS"]
    assert match_series(ALL, [{"ticker_prefix": "KXHIGH", "tags_any": ["Daily temperature"]}]) == ["KXHIGHNY"]
    assert match_series(ALL, [{"tags_any": ["Daily temperature"]}, {"ticker_prefix": "KXLOW"}]) == ["KXHIGHNY", "KXLOWTZSPD"]
    assert match_series(ALL, []) == []

@pytest.mark.parametrize("rules", [[{}], [{"ticker_prefx": "KX"}]])
def test_bad_rules_are_rejected(rules, make_cfg):
    with pytest.raises(ValueError):
        validate_rules(rules)
    with pytest.raises(ValueError):
        make_cfg(recording={"orderbook_series_rules": rules})
```

- [ ] **Step 2: Run them and confirm they fail.** Run `.venv/bin/pytest tests/test_series_rules.py -v`. Expected: FAIL with `ModuleNotFoundError: recorder.series_rules`.
- [ ] **Step 3: Implement** `series_rules.py` and the config default and validation.
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass.
- [ ] **Step 5: Commit:** `git add recorder/series_rules.py tests/test_series_rules.py && git commit -am "Series rules: match series by prefix, tags, frequency, category"`

### Task 2: Series index and rule-driven discovery

**Files:**
- Modify:
  - `recorder/rest_poller.py`: `full_scan`, `discovery`, plus a new `_orderbook_series`.
  - `config.toml`: a commented example rule.
  - `plan.md`: the `subscriptions.json` and state file notes.
- Test: `tests/test_rest.py`

**Interfaces:**
- Consumes `match_series` (Task 1).
- Produces `data/state/series_index.json`: `{"generated_ns": int, "series": [{"ticker", "title", "category", "tags", "frequency", "settlement_sources"}]}`.
  - `full_scan` writes it right after `GET /series` succeeds, before the `full_scan_s` cursor.
  - A failed fetch leaves the old file untouched.
- Produces `Poller._orderbook_series() -> list[str]`: `sorted(set(orderbook_series) | set(match_series(index, rules)))`, using `[]` for a missing index. `discovery` uses it, and writes it as `subscriptions.json["series"]`.

- [ ] **Step 1: Write the failing tests.**

```python
SERIES = {"series": [dict(NY, title="Highest temperature in NYC", settlement_sources=[], contract_url="x"),
                     dict(US, title="High temp in United States", settlement_sources=[], contract_url="y")]}

def test_full_scan_writes_a_trimmed_series_index(make_cfg):
    cfg = make_cfg()
    c = client(cfg, lambda path, p: (200, SERIES) if path == "/series" else (200, {"cursor": ""}))
    Poller(cfg, c).full_scan()
    idx = read_json(cfg["data_dir"] / "state" / "series_index.json")
    assert [s["ticker"] for s in idx["series"]] == ["KXHIGHNY", "KXHIGHUS"]
    assert set(idx["series"][0]) == {"ticker", "title", "category", "tags", "frequency", "settlement_sources"}

def test_failed_series_fetch_keeps_the_previous_index(make_cfg):
    cfg = make_cfg()
    path = cfg["data_dir"] / "state" / "series_index.json"
    write_json_atomic(path, {"generated_ns": 1, "series": [NY]})
    c = client(cfg, lambda p_, p: (500, {}) if p_ == "/series" else (200, {"cursor": ""}), max_attempts=1)
    with pytest.raises(RuntimeError):
        Poller(cfg, c).full_scan()
    assert read_json(path) == {"generated_ns": 1, "series": [NY]}

def test_discovery_unions_rules_and_explicit_series_once_each(make_cfg):
    cfg = make_cfg(recording={"orderbook_series": ["KXHIGHNY"],
                              "orderbook_series_rules": [{"tags_any": ["Daily temperature"]}]})
    write_json_atomic(cfg["data_dir"] / "state" / "series_index.json", {"generated_ns": 1, "series": [NY, US]})
    c = client(cfg, lambda path, p: (200, {"markets": [{"ticker": p["series_ticker"] + "-A"}], "cursor": ""}))
    Poller(cfg, c).discovery()
    assert [p["series_ticker"] for _, p in c.session.calls] == ["KXHIGHNY"]
    assert read_json(cfg["data_dir"] / "state" / "subscriptions.json")["series"] == ["KXHIGHNY"]

def test_discovery_without_an_index_uses_the_explicit_list(make_cfg):
    cfg = make_cfg(recording={"orderbook_series": ["S1"], "orderbook_series_rules": [{"ticker_prefix": "KXHIGH"}]})
    c = client(cfg, lambda path, p: (200, {"markets": [], "cursor": ""}))
    Poller(cfg, c).discovery()
    assert [p["series_ticker"] for _, p in c.session.calls] == ["S1"]
```

  (`NY` and `US` are the Task 1 fixtures. Import them, or repeat them in `test_rest.py`.)
- [ ] **Step 2: Run them and confirm they fail.** Run `.venv/bin/pytest tests/test_rest.py -k "series or discovery" -v`. Expected: the new tests FAIL (no index written; rules ignored).
- [ ] **Step 3: Implement** the index write in `full_scan` and `_orderbook_series` in `discovery`, then update `config.toml` and `plan.md`.
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass, including `test_discovery_keeps_previous_subscriptions_on_failure`.
- [ ] **Step 5: Commit:** `git commit -am "Discovery: resolve order-book series from rules over a daily series index"`

### Task 3 (Ezra, by hand): choose the rules

- [ ] **Step 1: Write the rules.** For example, all daily highs including international ones:

```toml
[[recording.orderbook_series_rules]]
ticker_prefix = "KXHIGH"
frequency = "daily"
```

- [ ] **Step 2: Check the result.** After one full scan and one discovery, check `jq '.series | length, (.orderbook_tickers | length)' data/state/subscriptions.json`. Expect several hundred tickers, which is `ceil(n / 50)` order-book subscriptions. Record the counts in `plan.md`, Milestone 6.
