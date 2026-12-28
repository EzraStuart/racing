"""WS recorder against a fake local Kalshi server: disconnects, seq gaps, subscription
changes and clean shutdown."""
import asyncio
import gzip
import json

from websockets.asyncio.server import serve

from recorder.state import write_json_atomic
from recorder.ws_recorder import Recorder


class StubSigner:
    def headers(self, method, path):
        return {}


class FakeKalshi:
    def __init__(self, script):
        self.script = script
        self.received: list[dict] = []
        self.connections = 0

    async def recv_cmd(self, ws) -> dict:
        cmd = json.loads(await ws.recv())
        self.received.append(cmd)
        return cmd

    async def _handler(self, ws):
        idx = self.connections
        self.connections += 1
        await self.script(self, ws, idx)

    async def __aenter__(self):
        self.server = await serve(self._handler, "127.0.0.1", 0)
        self.url = f"ws://127.0.0.1:{self.server.sockets[0].getsockname()[1]}"
        return self

    async def __aexit__(self, *exc):
        self.server.close()
        await self.server.wait_closed()


async def send(ws, obj):
    await ws.send(json.dumps(obj))


async def wait_until(cond, timeout=5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not cond():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.02)


def fast_cfg(make_cfg, url, **recording):
    return make_cfg(
        endpoints={"ws": url},
        ws={"backoff_start_s": 0.05, "backoff_max_s": 0.1, "heartbeat_interval_s": 0.1,
            "maintenance_interval_s": 0.1, "silence_timeout_s": 5},
        recording={"all_market_channels": ["trade"], **recording},
    )


def gaps(cfg) -> list[dict]:
    p = cfg["data_dir"] / "gaps.ndjson"
    return [json.loads(line) for line in p.read_text().splitlines()] if p.exists() else []


async def test_disconnect_reconnects_and_logs_gap(make_cfg):
    async def script(srv, ws, idx):
        cmd = await srv.recv_cmd(ws)
        await send(ws, {"id": cmd["id"], "type": "subscribed", "msg": {"channel": "trade", "sid": 1}})
        await send(ws, {"type": "trade", "sid": 1, "seq": 1, "msg": {"market_ticker": "M"}})
        if idx == 0:
            await ws.close()
        else:
            await ws.wait_closed()

    async with FakeKalshi(script) as srv:
        cfg = fast_cfg(make_cfg, srv.url)
        rec = Recorder(cfg, StubSigner())
        task = asyncio.create_task(rec.run())
        await wait_until(lambda: any(g["kind"] == "disconnect" for g in gaps(cfg)))
        rec.stop.set()
        await asyncio.wait_for(task, 5)

    [g] = [g for g in gaps(cfg) if g["kind"] == "disconnect"]
    assert g["source"] == "ws" and g["end_ns"] >= g["start_ns"]
    assert srv.connections == 2


async def test_seq_gap_requests_snapshot_and_subscription_changes_apply(make_cfg):
    snapshot_requested = asyncio.Event()

    async def script(srv, ws, idx):
        sub = await srv.recv_cmd(ws)
        assert sub["params"] == {"channels": ["orderbook_delta"], "market_tickers": ["M1", "M2"]}
        await send(ws, {"id": sub["id"], "type": "subscribed", "msg": {"channel": "orderbook_delta", "sid": 7}})
        for seq, t in ((1, "orderbook_snapshot"), (2, "orderbook_snapshot"), (3, "orderbook_delta"),
                       (5, "orderbook_delta")):  # seq 4 is lost
            await send(ws, {"type": t, "sid": 7, "seq": seq, "msg": {"market_ticker": "M1"}})
        cmd = await srv.recv_cmd(ws)
        assert cmd["params"] == {"sid": 7, "action": "get_snapshot"}
        snapshot_requested.set()
        # Fresh snapshots restart the sequence; this must not count as another gap.
        await send(ws, {"id": cmd["id"], "type": "ok", "sid": 7, "seq": 1})
        await send(ws, {"type": "orderbook_snapshot", "sid": 7, "seq": 2, "msg": {"market_ticker": "M1"}})
        await send(ws, {"type": "orderbook_delta", "sid": 7, "seq": 3, "msg": {"market_ticker": "M1"}})
        await send(ws, {"type": "orderbook_delta", "sid": 7, "seq": 4, "msg": {"market_ticker": "M1"}})
        while True:
            await srv.recv_cmd(ws)

    async with FakeKalshi(script) as srv:
        cfg = fast_cfg(make_cfg, srv.url, all_market_channels=[])
        subs = cfg["data_dir"] / "state" / "subscriptions.json"
        write_json_atomic(subs, {"orderbook_tickers": ["M1", "M2"]})
        rec = Recorder(cfg, StubSigner())
        task = asyncio.create_task(rec.run())
        await asyncio.wait_for(snapshot_requested.wait(), 5)

        write_json_atomic(subs, {"orderbook_tickers": ["M2", "M3"]})  # M1 closes, M3 opens
        def changed(action):
            return any(c["cmd"] == "update_subscription" and c["params"].get("action") == action
                       for c in srv.received)
        await wait_until(lambda: changed("add_markets") and changed("delete_markets"))
        rec.stop.set()
        await asyncio.wait_for(task, 5)

    [g] = gaps(cfg)
    assert (g["kind"], g["sid"], g["channel"], g["expected"], g["got"]) == ("seq_gap", 7, "orderbook_delta", 4, 5)
    assert g["tickers"] == ["M1", "M2"]
    updates = {c["params"]["action"]: c["params"] for c in srv.received if c["cmd"] == "update_subscription"}
    assert updates["add_markets"] == {"sids": [7], "market_tickers": ["M3"], "action": "add_markets"}
    assert updates["delete_markets"] == {"sids": [7], "market_tickers": ["M1"], "action": "delete_markets"}


async def test_stop_closes_files_cleanly(make_cfg):
    async def script(srv, ws, idx):
        cmd = await srv.recv_cmd(ws)
        await send(ws, {"id": cmd["id"], "type": "subscribed", "msg": {"channel": "trade", "sid": 1}})
        for seq in range(1, 51):
            await send(ws, {"type": "trade", "sid": 1, "seq": seq, "msg": {"market_ticker": "M"}})
        await ws.wait_closed()

    async with FakeKalshi(script) as srv:
        cfg = fast_cfg(make_cfg, srv.url)
        rec = Recorder(cfg, StubSigner())
        task = asyncio.create_task(rec.run())
        await wait_until(lambda: rec.msg_count >= 51)
        rec.stop.set()
        await asyncio.wait_for(task, 5)

    raw = cfg["data_dir"] / "raw"
    [ws_file] = list((raw / "ws").glob("*.ndjson.gz"))
    with gzip.open(ws_file, "rt") as f:  # strict read: raises if the file wasn't closed properly
        lines = f.read().splitlines()
    assert len(lines) == 51
    recv_ns, _, text = lines[1].partition("\t")
    assert int(recv_ns) > 0 and json.loads(text)["seq"] == 1
    [sent_file] = list((raw / "ws_sent").glob("*.ndjson.gz"))
    with gzip.open(sent_file, "rt") as f:
        assert json.loads(f.read().splitlines()[0].partition("\t")[2])["cmd"] == "subscribe"
    assert gaps(cfg) == []


async def test_files_from_a_past_day_are_closed_while_the_recorder_runs(make_cfg, is_complete_gzip):
    # Low-traffic streams (ws_sent) may see no write after midnight for hours; yesterday's
    # file must still be finished before the 01:30 backup copies it.
    cfg = fast_cfg(make_cfg, "ws://127.0.0.1:9")  # nothing listening: the recorder keeps retrying
    rec = Recorder(cfg, StubSigner())
    past = 1790812799 * 10**9  # 2026-09-30
    rec.day.write(past, "{}")
    rec.sent_day.write(past, "{}")
    files = sorted((cfg["data_dir"] / "raw").glob("*/*.ndjson.gz"))
    task = asyncio.create_task(rec.run())
    try:
        await wait_until(lambda: all(is_complete_gzip(p) for p in files), timeout=2)
    finally:
        rec.stop.set()
        await asyncio.wait_for(task, 5)
