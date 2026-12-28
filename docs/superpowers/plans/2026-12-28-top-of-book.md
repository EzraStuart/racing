# Top-of-Book Series and Market Index Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Turn the recorded WebSocket frames into the inputs for the price-reaction study:
- a per-market top-of-book time series;
- for each market ticker, the temperature range its YES side pays on.

**Architecture:**
- **Book builder:** move `Books` and `levels` from `scripts/replay_check.py` into `recorder/book.py`, shared by `replay_check` and the new scripts, and add a `TopOfBook` view.
- **`scripts/bbo.py`:** streams WS segments through `Books` and writes a CSV row whenever a market's top of book changes.
- **`scripts/market_index.py`:** builds a CSV of market metadata, with the YES temperature range, from recorded REST market responses.

**Tech Stack:** Python ≥ 3.11 standard library (`decimal`, `csv`, `dataclasses`), pytest.

**Spec:** Easy win 5 of the 2026-12-28 recorder review (trading-bot `progress.md`, Log, 2026-12-28).

## Context
- **Book structure** (`recon.md`): the book holds YES bids and NO bids only, so best YES ask = 1 − best NO bid, with that NO bid's size. Prices are dollar strings, sub-penny levels exist, and sizes can be fractional, so use `Decimal` throughout.
- **Market fields** (live `GET /markets?series_ticker=KXHIGHNY`, 2026-12-28): `strike_type` with `floor_strike`/`cap_strike`, plus `yes_sub_title`. For event `KXHIGHNY-26DEC28`:
  - `greater`, floor 55 → "56° or above"
  - `less`, cap 48 → "47° or below"
  - `between`, floor 54, cap 55 → "54° to 55°"
- **There is no series field.** Series = `event_ticker` up to the first `-` (`KXHIGHNY-26DEC28` → `KXHIGHNY`). This holds for every weather ticker seen; it is an assumption elsewhere.
- **Raw locations:** REST market responses are in `data/raw/rest/{markets_open,markets_updated,markets_discovery}/`, as `<recv_ns>\t<meta>\t{"markets": [...], "cursor": ...}`. Disconnects are in `gaps.ndjson` (`source: "ws"`, kind `disconnect` or `shutdown_while_disconnected`).

## Global Constraints
- `Decimal` for prices and sizes. CSV via the `csv` module, with `None` written as an empty field. No pandas.
- `bbo.py` uses WS frames only at their own `recv_ns`. Disconnects come from `gaps.ndjson`, which is written after the fact, so they are applied at their `start_ns`. That's right for analysis, but not a pattern for live code: say so in `bbo.py`'s docstring.
- Test command: `.venv/bin/pytest`.

## Review Focus
1. An empty side (no NO bids) gives `yes_ask` = `None`, an empty CSV field, not a crash. Test in Task 2.
2. A book invalidated by a seq gap or a disconnect emits one all-empty row per affected ticker, so the series shows the outage. Test in Task 3.
3. A delta that leaves the top unchanged emits no row. Test in Task 3.
4. The same market seen in several streams resolves to the object with the latest `updated_time`. Test in Task 4.
5. An unknown `strike_type` gives a range of `(None, None)`, and the row is still written. Test in Task 4.

---

### Task 1: Move the book builder to `recorder/book.py`

**Files:**
- Create: `recorder/book.py`, holding `SIDES`, `levels` and `Books`, moved verbatim.
- Modify: `scripts/replay_check.py`, which now imports them.
- Test: the existing `tests/test_replay_check.py`, unchanged.

**Interfaces:**
- Produces `recorder.book.levels(pairs) -> dict[Decimal, Decimal]`.
- Produces `recorder.book.Books`, with `.books`, `.apply(recv_ns, text) -> str | None`, `.invalidate(tickers)`, `.seq_gaps` and `.last_delta_ns`.

- [ ] **Step 1: Move the code.** It is a pure move; `replay_check` imports `Books, SIDES, levels` from `recorder.book`.
- [ ] **Step 2: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass with no test edited. The existing replay tests are the safety net.
- [ ] **Step 3: Commit:** `git add recorder/book.py && git commit -am "Move the order-book builder to recorder/book.py"`

### Task 2: `TopOfBook`

**Files:**
- Modify: `recorder/book.py`
- Test: `tests/test_book.py`

**Interfaces:**
- Produces `@dataclass(frozen=True) class TopOfBook`, with `yes_bid`, `yes_bid_size`, `yes_ask` and `yes_ask_size`, each `Decimal | None`.
- Produces `top_of_book(book: dict[str, dict[Decimal, Decimal]] | None) -> TopOfBook`. `None` gives all `None`. Otherwise, best YES bid = the highest YES price; YES ask = 1 − the highest NO price, with that level's size.

- [ ] **Step 1: Write the failing test.**

```python
D = Decimal

def test_top_of_book_from_yes_and_no_bids():
    book = {"yes": levels([["0.40", "10"], ["0.42", "3.5"]]), "no": levels([["0.55", "7"], ["0.50", "2"]])}
    assert top_of_book(book) == TopOfBook(D("0.42"), D("3.5"), D("0.45"), D("7"))
    assert top_of_book({"yes": {}, "no": levels([["0.55", "7"]])}) == TopOfBook(None, None, D("0.45"), D("7"))
    assert top_of_book(None) == TopOfBook(None, None, None, None)
```

- [ ] **Step 2: Run it and confirm it fails.** Run `.venv/bin/pytest tests/test_book.py -v`. Expected: FAIL with `ImportError: cannot import name 'TopOfBook'`.
- [ ] **Step 3: Implement** `TopOfBook` and `top_of_book`.
- [ ] **Step 4: Run it and confirm it passes.** Run `.venv/bin/pytest tests/test_book.py -v`. Expected: PASS.
- [ ] **Step 5: Commit:** `git add tests/test_book.py && git commit -am "TopOfBook view of a rebuilt book"`

### Task 3: `scripts/bbo.py`, a top-of-book change series

**Files:**
- Modify: `recorder/book.py`. `Books.apply` also fills `self.touched: set[str]`, cleared at the start of each call, with the snapshot's or delta's ticker plus every ticker removed by `invalidate`.
- Create: `scripts/bbo.py`
- Test: `tests/test_bbo.py`

**Interfaces:**
- Produces `bbo_changes(lines: Iterable[tuple[int, str]], disconnect_starts: Sequence[int] = ()) -> Iterator[tuple[int, str, TopOfBook]]`.
  - Before applying each frame, it handles every disconnect start ≤ that frame's `recv_ns` (as `replay_check` does): it invalidates every book, and yields `(start_ns, ticker, TopOfBook(None, None, None, None))` for each ticker that had a book.
  - After each frame, it yields `(recv_ns, ticker, top_of_book(...))` for each touched ticker whose `TopOfBook` differs from the last one yielded for it.
- Produces `main() -> int`, with `--date` repeatable and `--out PATH` (default stdout). It reads WS segments and `gaps.ndjson` disconnects. It writes the CSV header `recv_ns,ticker,yes_bid,yes_bid_size,yes_ask,yes_ask_size`.

- [ ] **Step 1: Write the failing tests.** Use `ws_msg` from `tests/test_replay_check.py` (move it to a shared helper in `conftest.py`).

```python
D = Decimal

def frames():
    snap = ws_msg("orderbook_snapshot", 1, 1, {"market_ticker": "A", "yes_dollars_fp": [["0.40", "10"]], "no_dollars_fp": [["0.55", "7"]]})
    deep = ws_msg("orderbook_delta", 1, 2, {"market_ticker": "A", "price_dollars": "0.30", "delta_fp": "5", "side": "yes"})   # below the top
    top  = ws_msg("orderbook_delta", 1, 3, {"market_ticker": "A", "price_dollars": "0.40", "delta_fp": "-4", "side": "yes"})
    gap  = ws_msg("orderbook_delta", 1, 5, {"market_ticker": "A", "price_dollars": "0.40", "delta_fp": "1", "side": "yes"})   # seq 4 lost
    return [(10, json.dumps(snap)), (20, json.dumps(deep)), (30, json.dumps(top)), (40, json.dumps(gap))]

def test_rows_only_when_the_top_changes_and_empty_after_a_gap():
    assert list(bbo_changes(frames())) == [
        (10, "A", TopOfBook(D("0.40"), D("10"), D("0.45"), D("7"))),
        (30, "A", TopOfBook(D("0.40"), D("6"), D("0.45"), D("7"))),
        (40, "A", TopOfBook(None, None, None, None)),
    ]

def test_disconnect_empties_every_book():
    rows = list(bbo_changes(frames()[:1] + [(50, json.dumps({"type": "trade", "sid": 2, "seq": 1, "msg": {}}))],
                            disconnect_starts=[45]))
    assert rows[-1] == (45, "A", TopOfBook(None, None, None, None))   # the outage starts at the disconnect
```

- [ ] **Step 2: Run them and confirm they fail.** Run `.venv/bin/pytest tests/test_bbo.py -v`. Expected: FAIL with `ModuleNotFoundError: scripts.bbo`.
- [ ] **Step 3: Implement** `Books.touched`, `bbo_changes` and `main`.
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass, including the replay tests.
- [ ] **Step 5: Commit:** `git add scripts/bbo.py tests/test_bbo.py && git commit -am "bbo: top-of-book change series from WS segments"`

### Task 4: `scripts/market_index.py`, ticker to temperature range

**Files:**
- Create: `scripts/market_index.py`
- Test: `tests/test_market_index.py`

**Interfaces:**
- Produces `yes_range(strike_type: str, floor: float | None, cap: float | None) -> tuple[int | None, int | None]`: the inclusive whole-°F bounds on which YES pays.
  - `greater` → `(floor(f) + 1, None)`
  - `less` → `(None, ceil(c) - 1)`
  - `between` → `(ceil(f), floor(c))`
  - anything else → `(None, None)`
- Produces `market_rows(lines: Iterable[tuple[int, str]]) -> dict[str, dict]`. It keeps one row per ticker: the object with the greatest `updated_time` (ISO string comparison is safe for one format). The fields are `ticker, series, event_ticker, strike_type, floor_strike, cap_strike, yes_low, yes_high, close_time, yes_sub_title`. Lines whose meta status ≠ 200 are skipped.
- Produces `main() -> int`, with `--date` repeatable and `--out PATH`. It reads the three market streams and writes CSV sorted by ticker.

- [ ] **Step 1: Write the failing tests.** The expected values come from the live `yes_sub_title`s.

```python
def test_yes_range_matches_kalshi_subtitles():
    assert yes_range("greater", 55, None) == (56, None)    # "56° or above"
    assert yes_range("less", None, 48) == (None, 47)       # "47° or below"
    assert yes_range("between", 54, 55) == (54, 55)        # "54° to 55°"
    assert yes_range("custom", None, None) == (None, None)

def test_latest_updated_time_wins_across_streams():
    def resp(recv, updated, title):
        m = {"ticker": "KXHIGHNY-26DEC28-T55", "event_ticker": "KXHIGHNY-26DEC28", "strike_type": "greater",
             "floor_strike": 55, "cap_strike": None, "close_time": "2026-12-29T04:59:00Z",
             "yes_sub_title": title, "updated_time": updated}
        return recv, json.dumps({"status": 200}) + "\t" + json.dumps({"markets": [m], "cursor": ""})
    rows = market_rows([resp(1, "2026-12-28T01:00:00Z", "new"), resp(2, "2026-12-28T00:00:00Z", "old")])
    r = rows["KXHIGHNY-26DEC28-T55"]
    assert (r["yes_sub_title"], r["series"], r["yes_low"], r["yes_high"]) == ("new", "KXHIGHNY", 56, None)
```

- [ ] **Step 2: Run them and confirm they fail.** Run `.venv/bin/pytest tests/test_market_index.py -v`. Expected: FAIL with `ModuleNotFoundError: scripts.market_index`.
- [ ] **Step 3: Implement** `yes_range`, `market_rows` and `main`.
- [ ] **Step 4: Run the whole suite.** Run `.venv/bin/pytest`. Expected: all pass.
- [ ] **Step 5: Commit:** `git add scripts/market_index.py tests/test_market_index.py && git commit -m "market_index: ticker to series and YES temperature range"`

## Not in this plan
- Sharing one sequence-number rule between `ws_recorder` and `Books`; that's the modularity item in the review.
- The join with NWS observations, and the reaction-latency analysis itself. Plan the analysis once both feeds have a week of data.
