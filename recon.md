# Kalshi recon — 2026-09-29

Milestone 0 output. Sources: docs.kalshi.com (API reference and websocket pages, fetched 2026-09-29) and live unauthenticated calls to the production REST API made the same day. These details change, so re-check anything older than a few months before relying on it.

## Eligibility — resolved 2026-09-29

- **A UK resident can get an API key for market data but can't trade** (confirmed by the account holder). That's enough for this recorder, which never places orders, so the plan is `mode = "ws"`.
- Third-party sites describe the UK as restricted. That applies to trading, not to data access.
- **The WebSocket rejects unauthenticated connections** (HTTP 401 on both hosts, tested), so the key is required for the WS feed. `mode = "rest_only"` remains the fallback if the key is ever revoked.
- Consequence for later phases: any strategy built on this data can be backtested and paper-traded from the UK but **not run live on Kalshi**.

## Endpoints

| | Prod | Demo |
|---|---|---|
| REST | `https://api.elections.kalshi.com/trade-api/v2` | `https://demo-api.kalshi.co/trade-api/v2` |
| WS | `wss://external-api-ws.kalshi.com/trade-api/ws/v2` | `wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2` |

The older shared WS hosts (`wss://api.elections.kalshi.com/trade-api/ws/v2`, `wss://demo-api.kalshi.co/trade-api/ws/v2`) are documented as still supported.

## Auth

- Headers: `KALSHI-ACCESS-KEY`, `KALSHI-ACCESS-TIMESTAMP` (ms), `KALSHI-ACCESS-SIGNATURE` (base64).
- Message = `timestamp_ms + METHOD + path`. The path **includes** `/trade-api/v2` and **excludes** the query string.
- RSA keys: PSS, SHA-256, `salt_length = DIGEST_LENGTH`. Ed25519 keys are also accepted and sign the message directly.
- WS handshake: sign `GET /trade-api/ws/v2`. The Python `websockets` library handles ping/pong, and no app-level heartbeat is documented.
- Read-only key scopes: **not checked**.

## WebSocket

- Commands: `subscribe` `{channels, market_ticker|market_tickers}`, `unsubscribe` `{sids}`, `update_subscription` `{sids, market_tickers, action: add_markets|delete_markets}` and `{sid, action: get_snapshot}`, and `list_subscriptions`. Replies: `subscribed` `{channel, sid}`, `ok`, `unsubscribed`, `error` `{code, msg}`.
- Which channels need a market list:
  - `orderbook_delta` **requires** tickers.
  - `trade` and `ticker` are optional; omit them to get all markets.
  - `market_lifecycle_v2` takes no filter and always sends everything, including `event_lifecycle` messages.
- `seq` counts **per subscription (sid)**, across all of its markets. It appears on orderbook, trade, lifecycle and `ok` messages, but **not** on ticker messages.
- Error codes of note: 25 is a subscription buffer overflow (data lost), 26 is the per-subscription market limit, 27 is the command rate limit. The per-subscription market limit **number is not documented**, so the chunk size (50) is a guess, and the recorder halves it if it gets error 26.
- Order-book messages: `orderbook_snapshot` has `yes_dollars_fp` / `no_dollars_fp` as `[[price, size], ...]`. `orderbook_delta` has `price_dollars`, `delta_fp`, `side`, and `ts_ms`.

## Data format facts

- Prices are dollar fixed-point strings (`"0.4800"`). **Sub-penny levels exist**, e.g. `0.0010` was seen in a live book (`price_level_structure` varies by market).
- Sizes are fixed-point strings and **can be fractional** (`"10.97"` contracts).
- The book is YES bids and NO bids only.
- Markets carry an `exchange_index` (shards 0–3: Default, Combos, Crypto & Commodities, Tennis/Baseball/Basketball).

## REST (public: none of these need a key)

- `GET /markets`:
  - `limit` goes up to 1000, with cursor paging.
  - Filters: `status` (unopened/open/paused/closed/settled), `series_ticker`, `event_ticker`, `tickers`, `min/max_created_ts`, `min/max_close_ts`, `min/max_settled_ts`, `min/max_updated_ts`, and `mve_filter` (only/exclude).
  - The market object has **no series field**. Use the `series_ticker` filter instead.
- `GET /markets/trades`: `ticker`, `min_ts`, `max_ts` (Unix seconds), `limit` up to 1000, cursor.
- `GET /markets/orderbooks`: up to 100 tickers per call, passed as a **repeated** `tickers=` parameter. A comma-joined value is read as a single ticker, which I confirmed by hitting it.
- `GET /events`: `limit` max **200** (1000 returns 400).
- `GET /series`: unpaginated, ~14.5k series, ~18 MB.
- **Historical cutoff**: settled markets, trades and orders move from the live endpoints to `/historical/*` after a cutoff. `GET /historical/cutoff` returned `market_settled_ts` = `trades_created_ts` = 2026-07-31, about 2 months back. Settlements are polled every 15 min, well inside that.

## Rate limits

Basic tier: 200 read tokens/s, and most requests cost 10, so **20 req/s**. A 429 carries no penalty (continuous refill). The poller uses 50% of that. No WebSocket limits are documented.

## Scale (2026-09-29, ~12:30 UTC)

- **114,179** open non-multivariate markets, across 1,600+ series prefixes. A full scan is 115 pages, **240 MB raw**, and takes ~55 s.
- More than 60,000 open multivariate (MVE) combo markets. These are excluded from REST scans by default.
- About 300–340 markets are updated per 5 minutes, which makes the incremental scan cheap.
- The 15-minute crypto series (`KXBTC15M`, `KXETH15M`) have exactly 1 open market at a time, with ~100–180 price levels a side.

## Not checked (not needed to record data)

- The fee schedule (taker fee by price).
- Whether the ToS allows storing and redistributing market data.
- Rate-limit tiers for unauthenticated clients.
