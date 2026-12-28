# Kalshi Recorder — Implementation Plan

How to build and run the recorder designed in `../kalshi.md`. The design rationale (why record, why raw files, why not kdb+) lives there. API facts are in `recon.md` (dated). Module behaviour is documented in each module's docstring. This file covers **layout, on-disk formats, deployment, and milestone status**.

## Status (2026-09-29)

| # | Milestone | Status |
|---|---|---|
| 0 | Recon | **Done** — see `recon.md`. UK: an API key for data is available, trading is not |
| 1 | Skeleton + auth | Code + tests done. **Not yet run against Kalshi with a real key** (no account) |
| 2 | WS recorder (trade/ticker/lifecycle, all markets) | Code + fault tests against a fake server done. Not yet run against Kalshi (the WS needs a key) |
| 3 | Order book + seq | Code + fault tests done (seq gap → `get_snapshot`, subscription add/remove). Not yet run against Kalshi |
| 4 | REST poller | Done, and **run against the live public API** in both modes: discovery, incremental, settlements, trade backfill, book sample, REST-only book/trade polling |
| 5 | Health + backups | Code done; healthcheck run locally. Alert channel not chosen; backup target not set; not yet on the server |
| 6 | Soak | Not started — needs the server |

Next actions: create the API key (demo first) → run `ws_recorder` against demo → deploy to the server → soak.

## Layout

```
kalshi/
  plan.md  recon.md  config.toml  requirements.txt  pytest.ini  .gitignore
  .envs/                  api_key_id, private_key.pem (chmod 600; gitignored)
  recorder/
    config.py             config.toml + defaults; KALSHI_CONFIG env var overrides the path
    auth.py               Signer.headers(method, path); RSA-PSS or Ed25519
    storage.py            DayFile (one gzip per UTC day per stream), read_lines
    gaps.py               log_gap -> data/gaps.ndjson
    state.py              atomic JSON state files
    seq.py                SeqTracker (per-sid)
    heartbeat.py          data/state/<proc>.heartbeat.json
    ws_recorder.py        process 1: WebSocket capture
    rest_client.py        GET + rate limit + retry/backoff + pagination, records every response
    rest_poller.py        process 2: scheduled REST tasks
  scripts/
    healthcheck.py        run by timer; alerts; logs clock offset
    backup.sh             rsync closed day files off the box + checksum verify
    replay_check.py       rebuild books from WS files, compare with REST samples
  systemd/                kalshi-ws, kalshi-rest, kalshi-health(.timer), kalshi-backup(.timer)
  tests/                  pytest; the WS tests run against a fake local Kalshi server
  data/                   (gitignored)
    raw/ws/<day>.<ns>.ndjson.gz            every WS frame received
    raw/ws_sent/<day>.<ns>.ndjson.gz       every command we sent
    raw/rest/<stream>/<day>.<ns>.ndjson.gz every REST response (errors included)
    state/  subscriptions.json  poller_cursors.json  *.heartbeat.json  alerts_sent.json
    gaps.ndjson  clock.ndjson
```

## On-disk formats (fixed — the replayer's future input)

- **WS line**: `<recv_ns>\t<frame text exactly as received>`. `recv_ns` = `time.time_ns()` taken as soon as the frame arrives, and the line is written before any parsing. Raw newlines (only possible in JSON whitespace) are replaced with spaces so a record can't span lines.
- **REST line**: `<recv_ns>\t<request meta json>\t<raw response body>`, where the meta is `{"method","url","params","status"}`. The body is kept verbatim rather than re-serialised.
- **Gap record** (`gaps.ndjson`): `{"source":"ws"|"rest","kind":..,"start_ns":..,"end_ns":.., ...}`. The kinds are:
  - `disconnect` and `shutdown_while_disconnected`: start = the last frame received, not the moment the loss was noticed.
  - `seq_gap`: carries `sid`, `channel`, `tickers`, `expected` and `got`.
  - `buffer_overflow`.
  - `http_error`: carries `path`, `params` and `detail`.
- **subscriptions.json**: `{"generated_ns","series","orderbook_tickers"}`. The poller writes it and the WS recorder re-reads it every 30s. There is no all-markets list: `trade`/`ticker`/`market_lifecycle_v2` subscribe with no market list, which means all markets.
- **clock.ndjson**: one line per healthcheck run, `{"ts_ns","offset_ms","ntp_synchronized"}`. It's there to tell later analysis how far to trust `recv_ns`.

- **Segment files**: each time a process opens a day it creates a new file, `<day>.<ns>.ndjson.gz`, where `<ns>` is the `recv_ns` of its first record. A process never appends to an existing file: a crash leaves the last gzip member unfinished, and appending after it made the rest of the day unreadable (fixed 2026-12-28). Names sort chronologically, so a day is `sorted(glob("<day>.*.ndjson.gz"))`.

A segment can end in a truncated gzip member after a crash. `storage.read_lines` stops cleanly at that point, and any reader should do the same.

## Modes

- `mode = "ws"` (needs a key): `ws_recorder` records the live feed. `rest_poller` handles discovery, metadata, settlements, trade backfill after WS gaps, and book samples for `replay_check`.
- `mode = "rest_only"` (Plan B, no key, public endpoints): only `rest_poller` runs. It polls every order-book market every 10s (in batches of 100) and all trades every 30s. The result is **periodic snapshots rather than a delta stream**, which is coarser: it can't show changes between polls. Same file formats. `ws_recorder` exits 78 in this mode, and systemd won't restart it.

## Running locally

```bash
cd kalshi
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/pytest                                   # all tests
.venv/bin/python -m recorder.rest_poller           # Ctrl-C to stop
.venv/bin/python -m recorder.ws_recorder           # ws mode + .envs/ key required
.venv/bin/python -m scripts.healthcheck
.venv/bin/python -m scripts.replay_check [--date YYYY-MM-DD]
KALSHI_CONFIG=/path/to/other.toml ...              # alternative config (e.g. env = "demo")
```

## Deploying to the server

1. Check out to `/opt/kalshi` (or anywhere; then edit `WorkingDirectory`/`ExecStart` in the units). Create the venv and `pip install -r requirements.txt`.
2. `config.toml`: set `mode`, `orderbook_series`, and `[alerts]`.
3. ws mode: put `api_key_id` and `private_key.pem` in `.envs/`, then `chmod 700 .envs && chmod 600 .envs/*`. The recorder refuses a group- or world-readable key.
4. Check the clock: `chronyc tracking`, or `timedatectl` should show NTP synchronised.
5. Install the units: replace `KALSHI_USER` (and `/opt/kalshi` if different) in `systemd/*`, and set `BACKUP_TARGET` in `kalshi-backup.service`. Then:
   ```bash
   sudo cp systemd/* /etc/systemd/system/ && sudo systemctl daemon-reload
   sudo systemctl enable --now kalshi-rest kalshi-health.timer kalshi-backup.timer
   sudo systemctl enable --now kalshi-ws        # ws mode only
   journalctl -u kalshi-ws -u kalshi-rest -f
   ```
6. Milestone 5 acceptance checks:
   - `sudo systemctl stop kalshi-ws` → an alert within ~4 min.
   - `kill -9` the recorder → systemd restarts it and a `disconnect` gap appears.
   - Restore one backed-up file and `zcat` it.

## Milestone 6 — soak (fill in on the server)

A week of uptime. Explain every entry in `gaps.ndjson`. Run `replay_check`.

| Metric | Value | Date |
|---|---|---|
| WS messages/s — mean / peak | | |
| Raw MB/day — ws / rest | | |
| Projected disk full date | | |
| Reconnects/day | | |
| Seconds of gap/day | | |
| `ws_recorder` CPU % / RSS MB | | |
| `replay_check` match rate | | |

These numbers decide whether anything needs optimising (batching flushes, fewer channels, or Rust), and whether kdb+ is ever worth revisiting (`../kalshi.md`). Optimise nothing before they exist. One known input: a daily full scan is ~240 MB raw of REST JSON before gzip (`recon.md`).

## Known limitations

- **The per-subscription market limit is undocumented.** Chunks default to 50, and the recorder halves the chunk size on error 26.
- **Resync window**: after a `get_snapshot`, seq checking for that sid pauses until the first delta, because the sequence may restart. A delta lost inside that window for a market whose fresh snapshot already arrived would go undetected. `replay_check` is the backstop.
- **Order-book state during a gap is unrecoverable**, since Kalshi sells no book history. Only trades are backfilled.
- **`replay_check` holds all REST samples in memory** and streams WS files. Fine for the sample stream at its default size.

## Out of scope here

Parquet transcoding, the parser/replayer proper, any strategy or order placement. The recorder never places orders. If Kalshi supports read-only keys (not checked), use one.
