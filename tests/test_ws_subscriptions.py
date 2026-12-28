"""Subscription planning in the WS recorder, driven message by message (no socket)."""
import json

from recorder.state import write_json_atomic
from recorder.ws_recorder import Recorder

ERR_MARKET_LIMIT = 26


def tickers(lo, hi):
    return [f"T{i:03d}" for i in range(lo, hi)]


def test_market_limit_on_add_halves_the_subscription_not_the_add(make_cfg):
    cfg = make_cfg(recording={"all_market_channels": []})
    subs = cfg["data_dir"] / "state" / "subscriptions.json"
    write_json_atomic(subs, {"orderbook_tickers": tickers(0, 49)})
    rec = Recorder(cfg, signer=None)
    [sub] = rec.initial_commands()
    rec.handle(json.dumps({"id": sub["id"], "type": "subscribed",
                           "msg": {"channel": "orderbook_delta", "sid": 7}}), 0)

    write_json_atomic(subs, {"orderbook_tickers": tickers(0, 50)})
    [add] = rec.maintenance_commands()  # tops sid 7 up from 49 to 50 markets
    assert add["params"] == {"sids": [7], "market_tickers": ["T049"], "action": "add_markets"}
    rec.handle(json.dumps({"id": add["id"], "type": "error",
                           "msg": {"code": ERR_MARKET_LIMIT, "msg": "too many markets"}}), 0)

    # 50 markets on one subscription was refused, so new subscriptions get 50 // 2 = 25.
    write_json_atomic(subs, {"orderbook_tickers": tickers(0, 79)})
    new = [c["params"]["market_tickers"] for c in rec.maintenance_commands() if c["cmd"] == "subscribe"]
    assert [len(chunk) for chunk in new] == [25, 5]  # T049..T078
