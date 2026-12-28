"""
Kalshi REST poller (process 2 of 2). A single-threaded scheduler running these tasks:

  discovery     open markets in config orderbook_series -> data/state/subscriptions.json
  incremental   markets updated since the last poll (min_updated_ts)
  full_scan     all open markets + events + series, daily (~250 MB raw per scan)
  settlements   markets settled since the last poll - the labels for any later model.
                Poll well inside the historical cutoff (~2 months as of 2026-09-29), after
                which settled markets leave the live endpoints.
  ws mode only:
    backfill      REST trades covering each WS gap in data/gaps.ndjson
    book_sample   REST order books for a sample of orderbook markets (replay_check ground truth)
  rest_only mode (Plan B, no API key):
    book_poll     every orderbook market's book, in batches of 100
    trades_poll   all trades since the last poll

Cursors and offsets live in data/state/poller_cursors.json and advance only after the
data they cover has been written, so a restart resumes instead of skipping.

Usage:  python -m recorder.rest_poller     (from kalshi/; see systemd/kalshi-rest.service)
"""
import json
import random
import signal
import sys
import time
import traceback

from recorder import config as config_mod
from recorder.auth import Signer, load_credentials
from recorder.heartbeat import write_heartbeat
from recorder.rest_client import RestClient
from recorder.state import read_json, write_json_atomic

BOOKS_PER_REQUEST = 100  # GET /markets/orderbooks max
OVERLAP_S = 60           # re-read this much before each cursor; duplicates are removed at parse time


def log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


class StopRequested(Exception):
    """Raised between pages so a long scan doesn't hold up SIGTERM. Cursors aren't advanced."""


class Poller:
    def __init__(self, cfg: dict, client: RestClient, clock=time.time, sleep=time.sleep):
        self.cfg = cfg
        self.client = client
        self.clock = clock
        self.sleep = sleep
        self.should_stop = lambda: False
        state = cfg["data_dir"] / "state"
        self.cursors_path = state / "poller_cursors.json"
        self.subs_path = state / "subscriptions.json"
        self.heartbeat_path = state / "rest_poller.heartbeat.json"
        self.gaps_path = cfg["data_dir"] / "gaps.ndjson"
        self.cursors = read_json(self.cursors_path, {})
        self.mve_params = {} if cfg["recording"]["include_mve"] else {"mve_filter": "exclude"}

        p = cfg["poller"]
        tasks = [
            ("discovery", p["discovery_interval_s"], self.discovery),
            ("incremental", p["incremental_interval_s"], self.incremental_markets),
            ("full_scan", p["full_scan_interval_s"], self.full_scan),
            ("settlements", p["settlements_interval_s"], self.settlements),
        ]
        if cfg["mode"] == "ws":
            tasks += [("backfill", p["backfill_interval_s"], self.backfill),
                      ("book_sample", p["book_sample_interval_s"], self.book_sample)]
        else:
            tasks += [("book_poll", p["rest_only_book_interval_s"], self.book_poll),
                      ("trades_poll", p["rest_only_trades_interval_s"], self.trades_poll)]
        self.tasks = [{"name": n, "interval": i, "fn": f, "next_due": 0.0} for n, i, f in tasks]
        self.status = {t["name"]: {"last_ok_ns": None, "last_error": None, "failures": 0} for t in self.tasks}
        self.heartbeat_interval_s = p["heartbeat_interval_s"]

        # Don't redo a daily full scan just because the process restarted.
        last = self.cursors.get("full_scan_s")
        if last:
            remaining = last + p["full_scan_interval_s"] - self.clock()
            for t in self.tasks:
                if t["name"] == "full_scan" and remaining > 0:
                    t["next_due"] = time.monotonic() + remaining

    def _set_cursor(self, key: str, value) -> None:
        self.cursors[key] = value
        write_json_atomic(self.cursors_path, self.cursors)

    def _drain(self, path: str, params: dict, stream: str) -> int:
        n = 0
        for page in self.client.paginate(path, params, stream):
            if self.should_stop():
                raise StopRequested()
            n += sum(len(v) for v in page.values() if isinstance(v, list))
        return n

    # ---- tasks ------------------------------------------------------------------------

    def discovery(self) -> None:
        series = list(self.cfg["recording"]["orderbook_series"])
        tickers: set[str] = set()
        for s in series:
            for page in self.client.paginate("/markets", {"series_ticker": s, "status": "open", "limit": 1000},
                                             stream="markets_discovery"):
                tickers.update(m["ticker"] for m in page.get("markets") or [])
        # Only reached if every series fetched cleanly; otherwise the previous file stands.
        write_json_atomic(self.subs_path, {"generated_ns": time.time_ns(), "series": series,
                                           "orderbook_tickers": sorted(tickers)})

    def incremental_markets(self) -> None:
        start = int(self.clock())
        since = self.cursors.get("markets_updated_s") or start - self.cfg["poller"]["incremental_interval_s"]
        self._drain("/markets", {"min_updated_ts": since - OVERLAP_S, "limit": 1000, **self.mve_params},
                    stream="markets_updated")
        self._set_cursor("markets_updated_s", start)

    def full_scan(self) -> None:
        start = int(self.clock())
        n = self._drain("/markets", {"status": "open", "limit": 1000, **self.mve_params}, stream="markets_open")
        n += self._drain("/events", {"status": "open", "limit": 200}, stream="events_open")
        if self.client.get("/series", {}, stream="series") is None:
            raise RuntimeError("GET /series failed")
        self._set_cursor("full_scan_s", start)
        log(f"[rest] full scan: {n} markets+events")

    def settlements(self) -> None:
        start = int(self.clock())
        since = self.cursors.get("settled_s") or start - 86400  # first run: last day
        self._drain("/markets", {"min_settled_ts": since - OVERLAP_S, "limit": 1000, **self.mve_params},
                    stream="markets_settled")
        self._set_cursor("settled_s", start)

    def backfill(self) -> None:
        if not self.gaps_path.exists():
            return
        offset = self.cursors.get("gaps_offset", 0)
        if self.gaps_path.stat().st_size < offset:
            log("[rest] gaps.ndjson shrank; re-reading from the start")
            offset = 0
        with open(self.gaps_path, "rb") as f:
            f.seek(offset)
            while True:
                line = f.readline()
                if not line.endswith(b"\n"):
                    break  # EOF, or a record still being written
                rec = json.loads(line)
                if needs_trade_backfill(rec):
                    lo = rec["start_ns"] // 10**9 - 5
                    hi = rec["end_ns"] // 10**9 + 6
                    n = self._drain("/markets/trades", {"min_ts": lo, "max_ts": hi, "limit": 1000},
                                    stream="trades_backfill")
                    log(f"[rest] backfilled {n} trades for {rec['kind']} {lo}..{hi}")
                self._set_cursor("gaps_offset", f.tell())

    def _books(self, tickers: list[str], stream: str) -> None:
        for i in range(0, len(tickers), BOOKS_PER_REQUEST):
            batch = tickers[i:i + BOOKS_PER_REQUEST]
            # Repeated ?tickers=a&tickers=b - a comma-joined value is read as ONE ticker.
            if self.client.get("/markets/orderbooks", {"tickers": batch}, stream=stream) is None:
                raise RuntimeError(f"orderbooks batch {i // BOOKS_PER_REQUEST} failed")

    def _orderbook_tickers(self) -> list[str]:
        return (read_json(self.subs_path) or {}).get("orderbook_tickers") or []

    def book_sample(self) -> None:
        tickers = self._orderbook_tickers()
        n = min(self.cfg["poller"]["book_sample_size"], len(tickers))
        if n:
            self._books(random.sample(tickers, n), stream="orderbooks_sample")

    def book_poll(self) -> None:
        self._books(self._orderbook_tickers(), stream="orderbooks_poll")

    def trades_poll(self) -> None:
        start = int(self.clock())
        since = self.cursors.get("trades_poll_s") or start - self.cfg["poller"]["rest_only_trades_interval_s"]
        self._drain("/markets/trades", {"min_ts": since - 5, "limit": 1000}, stream="trades_poll")
        self._set_cursor("trades_poll_s", start)

    # ---- scheduler --------------------------------------------------------------------

    def run_due(self) -> None:
        for t in self.tasks:
            if time.monotonic() < t["next_due"]:
                continue
            st = self.status[t["name"]]
            try:
                t["fn"]()
                st.update(last_ok_ns=time.time_ns(), last_error=None, failures=0)
            except StopRequested:
                return
            except Exception as e:
                st.update(last_error=f"{type(e).__name__}: {e}", failures=st["failures"] + 1)
                log(f"[rest] task {t['name']} failed: {st['last_error']}")
                traceback.print_exc()
            t["next_due"] = time.monotonic() + t["interval"]

    def write_heartbeat(self) -> None:
        write_heartbeat(self.heartbeat_path, proc="rest_poller", mode=self.cfg["mode"], tasks=self.status)

    def run(self, should_stop) -> None:
        self.should_stop = should_stop
        last_hb = 0.0
        while not should_stop():
            self.run_due()
            self.client.roll()  # finish yesterday's files before the 01:30 backup
            if time.monotonic() - last_hb >= self.heartbeat_interval_s:
                self.write_heartbeat()
                last_hb = time.monotonic()
            self.sleep(1)
        self.write_heartbeat()


def needs_trade_backfill(rec: dict) -> bool:
    if rec.get("source") != "ws":
        return False
    if rec.get("kind") in ("disconnect", "shutdown_while_disconnected"):
        return True
    return rec.get("kind") in ("seq_gap", "buffer_overflow") and rec.get("channel") == "trade"


def main() -> None:
    cfg = config_mod.load()
    signer = None
    if cfg["mode"] == "ws":
        try:
            signer = Signer(*load_credentials(cfg["envs_dir"]))
        except FileNotFoundError:
            log("[rest] no credentials; using public endpoints unauthenticated")
    p = cfg["poller"]
    client = RestClient(cfg["rest_url"], cfg["data_dir"], signer=signer,
                        rate_rps=p["rate_limit_rps"] * p["rate_limit_fraction"])
    stop = {"flag": False}

    def _handle(signum, _frame):
        log(f"[rest] signal {signum}, stopping")
        stop["flag"] = True

    signal.signal(signal.SIGINT, _handle)
    signal.signal(signal.SIGTERM, _handle)
    log(f"[rest] starting in {cfg['mode']} mode against {cfg['rest_url']}")
    try:
        Poller(cfg, client).run(lambda: stop["flag"])
    finally:
        client.close()
    log("[rest] stopped")


if __name__ == "__main__":
    main()
