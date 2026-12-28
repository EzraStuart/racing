import json

import pytest

from recorder.gaps import log_gap
from recorder.rest_client import RestClient, RestError
from recorder.rest_poller import Poller
from recorder.state import read_json, write_json_atomic
from recorder.storage import read_lines


class FakeResponse:
    def __init__(self, status, body):
        self.status_code = status
        self.text = json.dumps(body)

    def json(self):
        return json.loads(self.text)


class FakeSession:
    """Routes GETs to handler(path, params) -> (status, body)."""

    def __init__(self, handler):
        self.handler = handler
        self.calls = []

    def get(self, url, params=None, headers=None, timeout=None):
        path = url.split("/trade-api/v2", 1)[1]
        self.calls.append((path, dict(params or {})))
        return FakeResponse(*self.handler(path, dict(params or {})))


def client(cfg, handler, **kw):
    return RestClient("https://x/trade-api/v2", cfg["data_dir"], session=FakeSession(handler),
                      rate_rps=1e6, sleep=lambda s: None, **kw)


def test_pagination_follows_cursor_and_records_raw(make_cfg):
    cfg = make_cfg()
    pages = {None: {"markets": [{"ticker": "A"}], "cursor": "c1"}, "c1": {"markets": [{"ticker": "B"}], "cursor": ""}}
    c = client(cfg, lambda path, p: (200, pages[p.get("cursor")]))
    got = [m["ticker"] for page in c.paginate("/markets", {"limit": 1}, stream="m") for m in page["markets"]]
    c.close()
    assert got == ["A", "B"]
    [f] = list((cfg["data_dir"] / "raw" / "rest" / "m").glob("*.gz"))
    lines = list(read_lines(f))
    meta, _, body = lines[1][1].partition("\t")
    assert json.loads(meta)["params"] == {"limit": 1, "cursor": "c1"} and json.loads(body)["markets"][0]["ticker"] == "B"


def test_retries_then_logs_gap(make_cfg):
    cfg = make_cfg()
    c = client(cfg, lambda path, p: (503, {"error": "busy"}), max_attempts=3)
    assert c.get("/markets", {}) is None
    assert len(c.session.calls) == 3
    [g] = [json.loads(line) for line in (cfg["data_dir"] / "gaps.ndjson").read_text().splitlines()]
    assert (g["source"], g["kind"], g["path"]) == ("rest", "http_error", "/markets")


def test_4xx_is_not_retried(make_cfg):
    c = client(make_cfg(), lambda path, p: (400, {"error": "bad"}), max_attempts=5)
    assert c.get("/markets", {}) is None
    assert len(c.session.calls) == 1


def test_partial_listing_raises(make_cfg):
    def handler(path, p):
        return (200, {"markets": [], "cursor": "c1"}) if "cursor" not in p else (400, {})
    c = client(make_cfg(), handler, max_attempts=1)
    with pytest.raises(RestError):
        list(c.paginate("/markets", {}))


def test_discovery_keeps_previous_subscriptions_on_failure(make_cfg):
    cfg = make_cfg(recording={"orderbook_series": ["S1", "S2"]})
    subs = cfg["data_dir"] / "state" / "subscriptions.json"
    write_json_atomic(subs, {"orderbook_tickers": ["OLD"]})
    ok = {"S1": (200, {"markets": [{"ticker": "S1-A"}], "cursor": ""})}
    poller = Poller(cfg, client(cfg, lambda path, p: ok.get(p["series_ticker"], (400, {})), max_attempts=1))
    with pytest.raises(RestError):
        poller.discovery()
    assert read_json(subs)["orderbook_tickers"] == ["OLD"]

    ok["S2"] = (200, {"markets": [{"ticker": "S2-A"}], "cursor": ""})
    poller.discovery()
    assert read_json(subs)["orderbook_tickers"] == ["S1-A", "S2-A"]


def test_backfill_fetches_trades_for_ws_gaps_once(make_cfg):
    cfg = make_cfg()
    gaps_path = cfg["data_dir"] / "gaps.ndjson"
    log_gap(gaps_path, "ws", "disconnect", 100 * 10**9, 200 * 10**9)
    log_gap(gaps_path, "ws", "seq_gap", 300 * 10**9, 301 * 10**9, channel="orderbook_delta")  # books: no backfill
    log_gap(gaps_path, "rest", "http_error", 1, 2)
    c = client(cfg, lambda path, p: (200, {"trades": [], "cursor": ""}))
    poller = Poller(cfg, c)
    poller.backfill()
    assert c.session.calls == [("/markets/trades", {"min_ts": 95, "max_ts": 206, "limit": 1000})]

    poller.backfill()  # offset persisted: nothing re-fetched
    assert len(c.session.calls) == 1
    log_gap(gaps_path, "ws", "seq_gap", 400 * 10**9, 410 * 10**9, channel="trade")
    Poller(cfg, c).backfill()  # a restarted poller resumes from the stored offset
    assert c.session.calls[1] == ("/markets/trades", {"min_ts": 395, "max_ts": 416, "limit": 1000})


def test_orderbooks_use_repeated_tickers_param(make_cfg):
    cfg = make_cfg(mode="rest_only")
    write_json_atomic(cfg["data_dir"] / "state" / "subscriptions.json",
                      {"orderbook_tickers": [f"T{i}" for i in range(150)]})
    c = client(cfg, lambda path, p: (200, {"orderbooks": []}))
    Poller(cfg, c).book_poll()
    assert [len(p["tickers"]) for _, p in c.session.calls] == [100, 50]
    assert isinstance(c.session.calls[0][1]["tickers"], list)


def test_poller_loop_closes_rest_files_from_a_past_day(make_cfg, is_complete_gzip):
    cfg = make_cfg()
    c = client(cfg, lambda path, p: (200, {"cursor": ""}))
    # A stream no task writes in this run (backfill only writes after a WS gap).
    c._record("trades_backfill", 1790812799 * 10**9, {"status": 200}, "{}")  # 2026-09-30
    stop = []
    Poller(cfg, c, sleep=stop.append).run(lambda: bool(stop))  # one pass of the loop
    [path] = (cfg["data_dir"] / "raw" / "rest" / "trades_backfill").iterdir()
    assert is_complete_gzip(path)
