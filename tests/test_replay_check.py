import json

from recorder.gaps import log_gap
from recorder.storage import DayFile
from scripts.replay_check import run

S = 10**9
T0 = 1790812800 * S  # 2026-10-01


def ws_msg(t, sid, seq, body):
    return {"type": t, "sid": sid, "seq": seq, "msg": body}


def write(dir_, rows):
    f = DayFile(dir_)
    for recv_ns, text in rows:
        f.write(recv_ns, text)
    f.close()
    return sorted(dir_.glob("*.gz"))


def rest_sample(recv_ns, ticker, yes, no):
    meta = json.dumps({"status": 200})
    body = json.dumps({"orderbooks": [{"ticker": ticker, "orderbook_fp": {"yes_dollars": yes, "no_dollars": no}}]})
    return recv_ns, meta + "\t" + body


def test_match_mismatch_ambiguous_and_gap(tmp_path):
    ws = [
        (T0, json.dumps(ws_msg("orderbook_snapshot", 1, 1, {
            "market_ticker": "A", "yes_dollars_fp": [["0.40", "10.00"]], "no_dollars_fp": [["0.50", "5.00"]]}))),
        (T0 + 1 * S, json.dumps(ws_msg("orderbook_delta", 1, 2, {
            "market_ticker": "A", "price_dollars": "0.4000", "delta_fp": "-4.00", "side": "yes"}))),
        # B: a delta 1s after its sample makes that sample ambiguous
        (T0 + 2 * S, json.dumps(ws_msg("orderbook_snapshot", 1, 3, {
            "market_ticker": "B", "yes_dollars_fp": [["0.10", "1.00"]]}))),
        (T0 + 21 * S, json.dumps(ws_msg("orderbook_delta", 1, 4, {
            "market_ticker": "B", "price_dollars": "0.10", "delta_fp": "1.00", "side": "yes"}))),
        # seq 5 lost -> every book on sid 1 is invalid until re-snapshotted
        (T0 + 40 * S, json.dumps(ws_msg("orderbook_delta", 1, 6, {
            "market_ticker": "B", "price_dollars": "0.10", "delta_fp": "1.00", "side": "yes"}))),
        (T0 + 60 * S, json.dumps({"type": "trade", "sid": 2, "seq": 1, "msg": {}})),
    ]
    samples = [
        rest_sample(T0 + 10 * S, "A", [["0.4000", "6.00"]], [["0.5000", "5.00"]]),  # match
        rest_sample(T0 + 11 * S, "A", [["0.4000", "7.00"]], [["0.5000", "5.00"]]),  # mismatch by 1
        rest_sample(T0 + 20 * S, "B", [["0.10", "1.00"]], []),                        # ambiguous
        rest_sample(T0 + 50 * S, "A", [["0.4000", "6.00"]], [["0.5000", "5.00"]]),  # no_book (after gap)
        rest_sample(T0 + 55 * S, "Z", [], []),                                        # never subscribed
    ]
    out = run(write(tmp_path / "ws", ws), write(tmp_path / "rest", samples), tmp_path / "gaps.ndjson")
    assert out["results"] == {"match": 1, "mismatch": 1, "ambiguous": 1, "no_book": 2}
    assert out["seq_gaps_seen"] == 1
    assert [(str(d), t) for d, t, _ in out["worst"]] == [("1.00", "A")]


def test_disconnect_invalidates_books(tmp_path):
    ws = [(T0, json.dumps(ws_msg("orderbook_snapshot", 1, 1, {"market_ticker": "A", "yes_dollars_fp": [["0.4", "1"]]}))),
          (T0 + 30 * S, json.dumps({"type": "trade", "sid": 2, "seq": 1, "msg": {}}))]
    log_gap(tmp_path / "gaps.ndjson", "ws", "disconnect", T0 + 5 * S, T0 + 25 * S)
    samples = [rest_sample(T0 + 3 * S, "A", [["0.4", "1"]], []),
               rest_sample(T0 + 10 * S, "A", [["0.4", "1"]], [])]
    out = run(write(tmp_path / "ws", ws), write(tmp_path / "rest", samples), tmp_path / "gaps.ndjson")
    assert out["results"] == {"match": 1, "no_book": 1}


def test_ok_replies_advance_the_sequence(tmp_path):
    # recon.md: seq is also carried by ok messages, e.g. the reply to delete_markets when a
    # market closes. The recorder counts it, so the rebuild must too, or it sees a false gap.
    def delta(seq, t):
        return (t, json.dumps(ws_msg("orderbook_delta", 1, seq, {
            "market_ticker": "A", "price_dollars": "0.40", "delta_fp": "-1", "side": "yes"})))
    ws = [
        (T0, json.dumps(ws_msg("orderbook_snapshot", 1, 1, {"market_ticker": "A", "yes_dollars_fp": [["0.40", "10"]]}))),
        delta(2, T0 + 1 * S),
        (T0 + 2 * S, json.dumps({"id": 9, "type": "ok", "sid": 1, "seq": 3})),
        delta(4, T0 + 3 * S),
    ]
    samples = [rest_sample(T0 + 30 * S, "A", [["0.40", "8"]], [])]  # 10 - 1 - 1
    out = run(write(tmp_path / "ws", ws), write(tmp_path / "rest", samples), tmp_path / "gaps.ndjson")
    assert out["seq_gaps_seen"] == 0
    assert out["results"] == {"match": 1}
