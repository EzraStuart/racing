"""
End-to-end recorder check: rebuild order books from the raw WS files and compare them
with the REST order-book samples rest_poller took (data/raw/rest/orderbooks_sample/).

For each REST sample of market M received at time T, the book rebuilt from WS messages
received up to T is compared with the REST book. Outcomes:
  match      identical price levels and sizes
  mismatch   they differ - the recorder (or this rebuild) is missing something
  ambiguous  M had a WS delta within +/-2s of T; the two views can't be aligned that finely
  no_book    no valid WS book for M at T (not subscribed yet, or invalidated by a seq gap
             or disconnect and not yet re-snapshotted)

This is a checker, so it looks up to 2s past each sample to classify it. Nothing here is
a pattern for strategy code: a replayer must never read ahead of the time it's simulating.

Usage:  python -m scripts.replay_check [--date YYYY-MM-DD ...]     (from kalshi/)
"""
import argparse
import json
import sys
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from recorder import config as config_mod  # noqa: E402
from recorder.storage import read_lines  # noqa: E402

AMBIGUITY_NS = 2 * 10**9
SIDES = ("yes", "no")


def levels(pairs) -> dict[Decimal, Decimal]:
    out = {}
    for price, qty in pairs or []:
        q = Decimal(qty)
        if q:
            out[Decimal(price)] = q
    return out


class Books:
    """Order books keyed by market ticker, rebuilt from WS snapshot + delta messages."""

    def __init__(self):
        self.books: dict[str, dict[str, dict[Decimal, Decimal]]] = {}
        self.sid_tickers: dict[int, set[str]] = defaultdict(set)
        self.last_seq: dict[int, int] = {}
        self.last_delta_ns: dict[str, int] = {}
        self.seq_gaps = 0

    def invalidate(self, tickers) -> None:
        for t in list(tickers):
            self.books.pop(t, None)

    def apply(self, recv_ns: int, text: str) -> str | None:
        """Apply one WS frame. Returns the ticker of a delta (for ambiguity tracking)."""
        try:
            msg = json.loads(text)
        except ValueError:
            return None
        mtype = msg.get("type")
        sid, seq = msg.get("sid"), msg.get("seq")
        if sid is not None and seq is not None:
            # Every message carrying seq advances it, ok replies included (as in ws_recorder).
            # Only a delta can reveal a gap: a snapshot or ok may restart the sequence.
            last = self.last_seq.get(sid)
            if last is not None and seq != last + 1 and mtype == "orderbook_delta":
                self.seq_gaps += 1
                self.invalidate(self.sid_tickers[sid])  # can't know which market lost data
            self.last_seq[sid] = seq
        if mtype not in ("orderbook_snapshot", "orderbook_delta"):
            return None
        body = msg.get("msg") or {}
        ticker = body.get("market_ticker")
        if sid is not None and ticker:
            self.sid_tickers[sid].add(ticker)

        if mtype == "orderbook_snapshot":
            self.books[ticker] = {"yes": levels(body.get("yes_dollars_fp")),
                                  "no": levels(body.get("no_dollars_fp"))}
            return None
        self.last_delta_ns[ticker] = recv_ns
        book = self.books.get(ticker)
        if book is None or body.get("side") not in SIDES:
            return ticker
        side = book[body["side"]]
        price = Decimal(body["price_dollars"])
        qty = side.get(price, Decimal(0)) + Decimal(body["delta_fp"])
        if qty:
            side[price] = qty
        else:
            side.pop(price, None)
        return ticker


def load_samples(files: list[Path]) -> list[tuple[int, str, dict]]:
    out = []
    for path in files:
        for recv_ns, text in read_lines(path):
            meta, _, body = text.partition("\t")
            if json.loads(meta).get("status") != 200:
                continue
            for ob in json.loads(body).get("orderbooks") or []:
                fp = ob.get("orderbook_fp") or {}
                out.append((recv_ns, ob["ticker"], {"yes": levels(fp.get("yes_dollars")),
                                                    "no": levels(fp.get("no_dollars"))}))
    return sorted(out, key=lambda s: s[0])


def load_disconnects(gaps_path: Path) -> list[int]:
    if not gaps_path.exists():
        return []
    starts = []
    for line in gaps_path.read_text().splitlines():
        rec = json.loads(line)
        if rec.get("source") == "ws" and rec.get("kind") in ("disconnect", "shutdown_while_disconnected"):
            starts.append(rec["start_ns"])
    return sorted(starts)


def diff_size(a: dict, b: dict) -> Decimal:
    total = Decimal(0)
    for s in SIDES:
        for p in set(a[s]) | set(b[s]):
            total += abs(a[s].get(p, Decimal(0)) - b[s].get(p, Decimal(0)))
    return total


def run(ws_files: list[Path], sample_files: list[Path], gaps_path: Path) -> dict:
    books = Books()
    samples = load_samples(sample_files)
    disconnects = load_disconnects(gaps_path)
    si = di = 0
    pending: dict[str, list[dict]] = defaultdict(list)  # ticker -> unresolved comparisons
    results: Counter = Counter()
    worst: list[tuple[Decimal, str, int]] = []

    def finalize(entry: dict) -> None:
        if entry["ws"] is None:
            results["no_book"] += 1
        elif entry["ambiguous"]:
            results["ambiguous"] += 1
        else:
            d = diff_size(entry["ws"], entry["rest"])
            if d == 0:
                results["match"] += 1
            else:
                results["mismatch"] += 1
                worst.append((d, entry["ticker"], entry["t"]))

    def advance_to(t_ns: int) -> None:
        nonlocal si, di
        while True:
            next_d = disconnects[di] if di < len(disconnects) else None
            next_s = samples[si][0] if si < len(samples) else None
            if next_d is not None and next_d <= t_ns and (next_s is None or next_d <= next_s):
                books.invalidate(list(books.books))  # everything is stale until re-snapshotted
                di += 1
            elif next_s is not None and next_s <= t_ns:
                t, ticker, rest_book = samples[si]
                ws_book = books.books.get(ticker)
                last = books.last_delta_ns.get(ticker)
                pending[ticker].append({
                    "t": t, "ticker": ticker, "rest": rest_book,
                    "ws": {s: dict(ws_book[s]) for s in SIDES} if ws_book else None,
                    "ambiguous": last is not None and t - last <= AMBIGUITY_NS,
                })
                si += 1
            else:
                return

    def settle(now_ns: int, ticker: str | None) -> None:
        if ticker and ticker in pending:
            for entry in pending[ticker]:
                if now_ns - entry["t"] <= AMBIGUITY_NS:
                    entry["ambiguous"] = True
        for t in list(pending):
            keep = []
            for entry in pending[t]:
                (keep.append(entry) if now_ns - entry["t"] <= AMBIGUITY_NS else finalize(entry))
            if keep:
                pending[t] = keep
            else:
                del pending[t]

    for path in ws_files:
        for recv_ns, text in read_lines(path):
            advance_to(recv_ns - 1)  # samples received before this frame see the book without it
            ticker = books.apply(recv_ns, text)
            settle(recv_ns, ticker)
    advance_to(2**63)
    for entries in pending.values():
        for entry in entries:
            finalize(entry)

    worst.sort(reverse=True)
    return {"results": dict(results), "seq_gaps_seen": books.seq_gaps, "worst": worst[:10]}


def main() -> int:
    cfg = config_mod.load()
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--date", action="append", help="UTC day(s) to check; default: all")
    args = ap.parse_args()
    raw = cfg["data_dir"] / "raw"

    def pick(d: Path) -> list[Path]:
        files = sorted(d.glob("*.ndjson.gz"))
        return [f for f in files if not args.date or f.name.split(".")[0] in args.date]

    out = run(pick(raw / "ws"), pick(raw / "rest" / "orderbooks_sample"), cfg["data_dir"] / "gaps.ndjson")
    r = out["results"]
    decided = r.get("match", 0) + r.get("mismatch", 0)
    print(f"results: {r}")
    print(f"match rate (match / (match+mismatch)): "
          f"{r.get('match', 0) / decided:.1%}" if decided else "match rate: n/a (nothing comparable)")
    print(f"seq gaps seen while rebuilding: {out['seq_gaps_seen']}")
    for d, ticker, t in out["worst"]:
        print(f"  mismatch {ticker} at {t}: total size difference {d}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
