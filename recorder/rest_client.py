"""
Kalshi REST client: signed (when a signer is given) GETs, a simple rate limiter,
backoff on 429/5xx/network errors, and cursor pagination.

Every response - errors included - is written raw to data/raw/rest/<stream>/<day>.<ns>.ndjson.gz
before the caller sees it, as:

    <recv_ns>\\t<request meta json>\\t<raw response body>

Market-data endpoints (markets, trades, orderbooks, events, series) are public and work
without a key (confirmed 2026-09-29).
"""
import json
import random
import time
from pathlib import Path
from typing import Iterator
from urllib.parse import urlsplit

import requests

from recorder.gaps import log_gap
from recorder.storage import DayFile

RETRYABLE = {429, 500, 502, 503, 504}


class RestError(Exception):
    pass


class RestClient:
    def __init__(self, base_url: str, data_dir: Path, signer=None, rate_rps: float = 10.0,
                 session=None, max_attempts: int = 5, sleep=time.sleep):
        self.base_url = base_url.rstrip("/")
        self.base_path = urlsplit(self.base_url).path
        self.signer = signer
        self.session = session or requests.Session()
        self.min_interval = 1.0 / rate_rps
        self.max_attempts = max_attempts
        self.sleep = sleep
        self.raw_dir = data_dir / "raw" / "rest"
        self.gaps_path = data_dir / "gaps.ndjson"
        self._next_ok = 0.0
        self._files: dict[str, DayFile] = {}

    def _throttle(self) -> None:
        now = time.monotonic()
        if now < self._next_ok:
            self.sleep(self._next_ok - now)
        self._next_ok = max(now, self._next_ok) + self.min_interval

    def _record(self, stream: str, recv_ns: int, meta: dict, body: str) -> None:
        if stream not in self._files:
            self._files[stream] = DayFile(self.raw_dir / stream)
        self._files[stream].write(recv_ns, json.dumps(meta, separators=(",", ":")) + "\t" + body)

    def get(self, path: str, params: dict | None = None, stream: str | None = None) -> dict | None:
        """Returns parsed JSON on success. After exhausting retries, logs a gap record and
        returns None."""
        url = self.base_url + path
        stream = stream or path.strip("/").replace("/", "_")
        delay, first_fail_ns, last_err = 1.0, None, None
        for attempt in range(1, self.max_attempts + 1):
            self._throttle()
            headers = self.signer.headers("GET", self.base_path + path) if self.signer else {}
            retry = True
            try:
                r = self.session.get(url, params=params, headers=headers, timeout=30)
            except requests.RequestException as e:
                last_err = f"{type(e).__name__}: {e}"
            else:
                recv_ns = time.time_ns()
                self._record(stream, recv_ns,
                             {"method": "GET", "url": url, "params": params or {}, "status": r.status_code},
                             r.text)
                if r.status_code == 200:
                    try:
                        return r.json()
                    except ValueError:
                        last_err = "HTTP 200 with unparseable body"
                else:
                    last_err = f"HTTP {r.status_code}: {r.text[:200]}"
                    retry = r.status_code in RETRYABLE
            first_fail_ns = first_fail_ns or time.time_ns()
            if not retry or attempt == self.max_attempts:
                break
            self.sleep(delay + random.uniform(0, delay / 2))
            delay = min(delay * 2, 30.0)
        log_gap(self.gaps_path, source="rest", kind="http_error", start_ns=first_fail_ns,
                end_ns=time.time_ns(), path=path, params=params, detail=last_err)
        return None

    def paginate(self, path: str, params: dict, stream: str | None = None) -> Iterator[dict]:
        """Yields each page. Raises RestError if any page fails, so a caller can never mistake
        a partial listing for a complete one."""
        params = dict(params)
        while True:
            page = self.get(path, params, stream)
            if page is None:
                raise RestError(f"GET {path} failed (params={params})")
            yield page
            cursor = page.get("cursor")
            if not cursor:
                return
            params["cursor"] = cursor

    def roll(self, now_ns: int | None = None) -> None:
        """Close any stream's file whose UTC day is over (see DayFile.roll)."""
        for f in self._files.values():
            f.roll(now_ns)

    def close(self) -> None:
        for f in self._files.values():
            f.close()
