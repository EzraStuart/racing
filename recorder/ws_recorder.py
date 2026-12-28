"""
Kalshi WebSocket recorder (process 1 of 2).

Every frame the server sends is written verbatim to data/raw/ws/<day>.<ns>.ndjson.gz, prefixed
with our own receive timestamp, BEFORE anything parses it. Commands we send go to
data/raw/ws_sent/ so a replayer can see what we asked for.

Subscriptions:
  - trade, ticker, market_lifecycle_v2 for ALL markets (market list omitted)
  - orderbook_delta for data/state/subscriptions.json["orderbook_tickers"], in chunks of
    `orderbook_chunk_size`; the file is written by rest_poller and re-read every 30s.

Sequence numbers are per subscription (sid). On a gap: write a gap record; for an
orderbook sid also request a fresh snapshot for the whole sid (get_snapshot), falling back
to unsubscribe + resubscribe if that errors. Trade gaps are backfilled over REST by
rest_poller from the gap record.

Usage:  python -m recorder.ws_recorder     (from kalshi/; see systemd/kalshi-ws.service)
"""
import asyncio
import json
import signal
import sys
import time
from collections import deque
from urllib.parse import urlsplit

from websockets.asyncio.client import connect

from recorder import config as config_mod
from recorder.auth import Signer, load_credentials
from recorder.gaps import log_gap
from recorder.heartbeat import write_heartbeat
from recorder.seq import SeqTracker
from recorder.state import read_json
from recorder.storage import DayFile

EX_CONFIG = 78  # systemd unit sets RestartPreventExitStatus=78 so a config error doesn't restart-loop
ORDERBOOK = "orderbook_delta"
ERR_MARKET_LIMIT = 26
ERR_BUFFER_OVERFLOW = 25


def log(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


class Recorder:
    def __init__(self, cfg: dict, signer):
        self.cfg = cfg
        self.signer = signer
        self.ws_url = cfg["ws_url"]
        data = cfg["data_dir"]
        self.day = DayFile(data / "raw" / "ws")
        self.sent_day = DayFile(data / "raw" / "ws_sent")
        self.gaps_path = data / "gaps.ndjson"
        self.subs_path = data / "state" / "subscriptions.json"
        self.heartbeat_path = data / "state" / "ws_recorder.heartbeat.json"

        rec, ws = cfg["recording"], cfg["ws"]
        self.all_market_channels = list(rec["all_market_channels"])
        self.chunk_size = int(rec["orderbook_chunk_size"])
        self.silence_timeout_s = ws["silence_timeout_s"]
        self.backoff_start_s = ws["backoff_start_s"]
        self.backoff_max_s = ws["backoff_max_s"]
        self.maintenance_interval_s = ws["maintenance_interval_s"]
        self.heartbeat_interval_s = ws["heartbeat_interval_s"]

        self.stop = asyncio.Event()
        self.msg_count = 0
        self.last_recv_ns: int | None = None
        self.reconnects: deque[float] = deque()  # monotonic times of failed sessions
        self._rate_samples: deque[tuple[float, int]] = deque()
        self._reset_session_state()

    # ---- per-connection state -------------------------------------------------------

    def _reset_session_state(self) -> None:
        self.connected = False
        self.seq = SeqTracker()
        self.next_id = 1
        self.pending: dict[int, dict] = {}       # command id -> what it was for
        self.sids: dict[int, dict] = {}          # sid -> {"channel", "tickers": set | None}
        self.sid_last_recv: dict[int, int] = {}  # sid -> recv_ns of its last message
        self.ob_pending: set[str] = set()        # tickers in unconfirmed orderbook subscribes
        self.resyncing: set[int] = set()         # orderbook sids awaiting fresh snapshots
        self.failed_channels: set[str] = set()   # all-market channels to retry

    def _cmd(self, cmd: str, params: dict, **meta) -> dict:
        cid = self.next_id
        self.next_id += 1
        self.pending[cid] = {"cmd": cmd, **meta}
        return {"id": cid, "cmd": cmd, "params": params}

    # ---- subscription planning ------------------------------------------------------

    def _desired_orderbook(self) -> set[str] | None:
        """None means 'no subscriptions file yet' - leave order books as they are."""
        data = read_json(self.subs_path)
        if data is None:
            return None
        return set(data.get("orderbook_tickers") or [])

    def _current_orderbook(self) -> set[str]:
        current = set(self.ob_pending)
        for info in self.sids.values():
            if info["channel"] == ORDERBOOK:
                current |= info["tickers"]
        return current

    def initial_commands(self) -> list[dict]:
        cmds = [self._cmd("subscribe", {"channels": [ch]}, channel=ch) for ch in self.all_market_channels]
        return cmds + self.orderbook_changes(self._desired_orderbook())

    def orderbook_changes(self, desired: set[str] | None) -> list[dict]:
        if desired is None:
            return []
        current = self._current_orderbook()
        cmds = []

        removed = current - desired
        for sid, info in self.sids.items():
            if info["channel"] != ORDERBOOK:
                continue
            gone = info["tickers"] & removed
            if gone:
                cmds.append(self._cmd(
                    "update_subscription",
                    {"sids": [sid], "market_tickers": sorted(gone), "action": "delete_markets"},
                    sid=sid, action="delete_markets", tickers=sorted(gone),
                ))
                info["tickers"] -= gone

        added = sorted(desired - current)
        for sid, info in self.sids.items():  # top up existing subscriptions first
            if not added:
                break
            if info["channel"] != ORDERBOOK:
                continue
            room = self.chunk_size - len(info["tickers"])
            if room <= 0:
                continue
            take, added = added[:room], added[room:]
            cmds.append(self._cmd(
                "update_subscription",
                {"sids": [sid], "market_tickers": take, "action": "add_markets"},
                sid=sid, action="add_markets", tickers=take,
            ))
            info["tickers"] |= set(take)

        for i in range(0, len(added), self.chunk_size):
            chunk = added[i:i + self.chunk_size]
            cmds.append(self._cmd(
                "subscribe", {"channels": [ORDERBOOK], "market_tickers": chunk},
                channel=ORDERBOOK, tickers=chunk,
            ))
            self.ob_pending |= set(chunk)
        return cmds

    def maintenance_commands(self) -> list[dict]:
        cmds = []
        for ch in sorted(self.failed_channels):
            cmds.append(self._cmd("subscribe", {"channels": [ch]}, channel=ch))
        self.failed_channels.clear()
        return cmds + self.orderbook_changes(self._desired_orderbook())

    def _resync(self, sid: int) -> dict:
        self.resyncing.add(sid)
        return self._cmd("update_subscription", {"sid": sid, "action": "get_snapshot"},
                         sid=sid, action="get_snapshot")

    def _resubscribe(self, sid: int) -> list[dict]:
        info = self.sids.pop(sid, None)
        self.seq.forget(sid)
        self.resyncing.discard(sid)
        cmds = [self._cmd("unsubscribe", {"sids": [sid]}, sid=sid)]
        if info and info["tickers"]:
            chunk = sorted(info["tickers"])
            cmds.append(self._cmd("subscribe", {"channels": [ORDERBOOK], "market_tickers": chunk},
                                  channel=ORDERBOOK, tickers=chunk))
            self.ob_pending |= set(chunk)
        return cmds

    # ---- message handling -----------------------------------------------------------

    def handle(self, text: str, recv_ns: int) -> list[dict]:
        """Update state from one server message; return commands to send in response."""
        try:
            msg = json.loads(text)
        except ValueError:
            log(f"[ws] unparseable frame: {text[:200]}")
            return []
        if not isinstance(msg, dict):
            return []

        mtype = msg.get("type")
        body = msg.get("msg") if isinstance(msg.get("msg"), dict) else {}
        sid = msg.get("sid", body.get("sid") if mtype == "error" else None)
        seq = msg.get("seq")
        out: list[dict] = []

        if mtype == "subscribed":
            info = self.pending.pop(msg.get("id"), None) or {}
            new_sid, channel = body.get("sid"), body.get("channel")
            tickers = set(info.get("tickers") or []) if channel == ORDERBOOK else None
            self.sids[new_sid] = {"channel": channel, "tickers": tickers}
            if tickers:
                self.ob_pending -= tickers
            return out

        if mtype == "error":
            info = self.pending.pop(msg.get("id"), None)
            code = body.get("code")
            log(f"[ws] error code={code} msg={body.get('msg')!r} for {info}")
            if info:
                out += self._on_command_error(info, code)
            if code == ERR_BUFFER_OVERFLOW and sid in self.sids:
                out += self._on_gap(sid, recv_ns, kind="buffer_overflow")
            return out

        if mtype in ("ok", "unsubscribed"):
            self.pending.pop(msg.get("id"), None)

        if sid is not None and seq is not None:
            if sid in self.resyncing:
                # Seq may restart with a requested snapshot; accept it until deltas resume.
                self.seq.reset(sid, seq)
                if mtype == "orderbook_delta":
                    self.resyncing.discard(sid)
            else:
                gap = self.seq.observe(sid, seq)
                if gap:
                    out += self._on_gap(sid, recv_ns, kind="seq_gap", expected=gap[0], got=gap[1])
        if sid is not None:
            self.sid_last_recv[sid] = recv_ns
        return out

    def _on_gap(self, sid: int, recv_ns: int, kind: str, **extra) -> list[dict]:
        info = self.sids.get(sid) or {}
        channel = info.get("channel")
        tickers = sorted(info.get("tickers") or []) or None
        log_gap(self.gaps_path, source="ws", kind=kind,
                start_ns=self.sid_last_recv.get(sid, recv_ns), end_ns=recv_ns,
                sid=sid, channel=channel, tickers=tickers, **extra)
        if channel == ORDERBOOK and sid not in self.resyncing:
            return [self._resync(sid)]
        return []

    def _on_command_error(self, info: dict, code) -> list[dict]:
        cmd, action = info.get("cmd"), info.get("action")
        tickers = set(info.get("tickers") or [])
        if code == ERR_MARKET_LIMIT and tickers:
            attempted = len(tickers)
            if cmd == "update_subscription" and action == "add_markets":
                sub = self.sids.get(info["sid"])
                if sub:  # the limit is on the whole subscription, not on the add
                    attempted = len(sub["tickers"] | tickers)
            self.chunk_size = max(1, attempted // 2)
            log(f"[ws] per-subscription market limit hit; chunk size now {self.chunk_size}")

        if cmd == "update_subscription" and action == "get_snapshot":
            return self._resubscribe(info["sid"])
        if cmd == "update_subscription" and action == "add_markets":
            sub = self.sids.get(info["sid"])
            if sub:
                sub["tickers"] -= tickers  # retried at next maintenance
        elif cmd == "update_subscription" and action == "delete_markets":
            sub = self.sids.get(info["sid"])
            if sub:
                sub["tickers"] |= tickers  # still subscribed; retried at next maintenance
        elif cmd == "subscribe" and info.get("channel") == ORDERBOOK:
            self.ob_pending -= tickers  # retried at next maintenance
        elif cmd == "subscribe":
            self.failed_channels.add(info["channel"])
        return []

    # ---- connection loop ------------------------------------------------------------

    async def _send(self, ws, cmd: dict) -> None:
        text = json.dumps(cmd, separators=(",", ":"))
        self.sent_day.write(time.time_ns(), text)
        await ws.send(text)

    async def _reader(self, ws, on_first) -> None:
        first = True
        while True:
            try:
                frame = await asyncio.wait_for(ws.recv(), timeout=self.silence_timeout_s)
            except TimeoutError:
                raise TimeoutError(f"no frames for {self.silence_timeout_s}s") from None
            recv_ns = time.time_ns()
            if isinstance(frame, bytes):
                frame = frame.decode("utf-8", errors="replace")
            self.day.write(recv_ns, frame)
            self.msg_count += 1
            self.last_recv_ns = recv_ns
            if first:
                on_first(recv_ns)
                first = False
            for cmd in self.handle(frame, recv_ns):
                await self._send(ws, cmd)

    async def _maintainer(self, ws) -> None:
        while True:
            await asyncio.sleep(self.maintenance_interval_s)
            for cmd in self.maintenance_commands():
                await self._send(ws, cmd)

    async def _session(self, on_first) -> None:
        headers = self.signer.headers("GET", urlsplit(self.ws_url).path)
        async with connect(self.ws_url, additional_headers=headers, open_timeout=15,
                           ping_interval=20, ping_timeout=20, max_size=16 * 2**20) as ws:
            self._reset_session_state()
            self.connected = True
            log(f"[ws] connected to {self.ws_url}")
            for cmd in self.initial_commands():
                await self._send(ws, cmd)
            tasks = [asyncio.create_task(self._reader(ws, on_first)),
                     asyncio.create_task(self._maintainer(ws)),
                     asyncio.create_task(self.stop.wait())]
            try:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for t in tasks:
                    t.cancel()
                self.connected = False
            for t in done:
                if t.exception():
                    raise t.exception()

    async def _heartbeat_loop(self) -> None:
        while True:
            self.day.roll()
            self.sent_day.roll()
            self.write_heartbeat()
            await asyncio.sleep(self.heartbeat_interval_s)

    def write_heartbeat(self) -> None:
        now = time.monotonic()
        self._rate_samples.append((now, self.msg_count))
        while len(self._rate_samples) > 1 and now - self._rate_samples[0][0] > 60:
            self._rate_samples.popleft()
        t0, n0 = self._rate_samples[0]
        msgs_per_min = (self.msg_count - n0) * 60 / (now - t0) if now > t0 else None
        while self.reconnects and now - self.reconnects[0] > 600:
            self.reconnects.popleft()
        channels: dict[str, int] = {}
        for info in self.sids.values():
            channels[info["channel"]] = channels.get(info["channel"], 0) + 1
        write_heartbeat(
            self.heartbeat_path, proc="ws_recorder", connected=self.connected,
            msgs_total=self.msg_count, msgs_per_min=msgs_per_min,
            last_recv_ns=self.last_recv_ns, reconnects_last_10min=len(self.reconnects),
            subscriptions=channels, orderbook_markets=len(self._current_orderbook()),
        )

    async def run(self) -> None:
        heartbeat = asyncio.create_task(self._heartbeat_loop())
        backoff = self.backoff_start_s
        gap = {"start_ns": None, "reason": None}

        def on_first(recv_ns: int) -> None:
            nonlocal backoff
            backoff = self.backoff_start_s
            if gap["start_ns"] is not None:
                log_gap(self.gaps_path, source="ws", kind="disconnect",
                        start_ns=gap["start_ns"], end_ns=recv_ns, reason=gap["reason"])
                gap["start_ns"] = None

        try:
            while not self.stop.is_set():
                try:
                    await self._session(on_first)
                except Exception as e:
                    reason = f"{type(e).__name__}: {e}"
                    log(f"[ws] session ended: {reason}")
                    if gap["start_ns"] is None:
                        # Data loss starts at the last frame we got, not when we noticed.
                        gap["start_ns"] = self.last_recv_ns or time.time_ns()
                    gap["reason"] = reason
                    self.reconnects.append(time.monotonic())
                if self.stop.is_set():
                    break
                try:
                    await asyncio.wait_for(self.stop.wait(), timeout=backoff)
                except TimeoutError:
                    pass
                backoff = min(backoff * 2, self.backoff_max_s)
        finally:
            heartbeat.cancel()
            self.day.close()
            self.sent_day.close()
            if gap["start_ns"] is not None:
                log_gap(self.gaps_path, source="ws", kind="shutdown_while_disconnected",
                        start_ns=gap["start_ns"], end_ns=time.time_ns(), reason=gap["reason"])
            self.write_heartbeat()


async def _main(recorder: Recorder) -> None:
    loop = asyncio.get_running_loop()
    for s in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(s, recorder.stop.set)
    await recorder.run()


def main() -> None:
    cfg = config_mod.load()
    if cfg["mode"] != "ws":
        log(f"[ws] mode is {cfg['mode']!r}; the WebSocket recorder only runs in 'ws' mode")
        sys.exit(EX_CONFIG)
    try:
        key_id, key = load_credentials(cfg["envs_dir"])
    except (OSError, ValueError, TypeError) as e:
        log(f"[ws] cannot load credentials from {cfg['envs_dir']}: {e}")
        sys.exit(EX_CONFIG)
    asyncio.run(_main(Recorder(cfg, Signer(key_id, key))))
    log("[ws] stopped")


if __name__ == "__main__":
    main()
