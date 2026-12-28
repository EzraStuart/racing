"""
Append-only raw storage: gzip segment files per UTC day per stream, one line per record:

    <recv_ns>\\t<text>

Generalised from racing/recorder/stream_client.py's DayFile. The day is taken from recv_ns,
not from the wall clock at write time, so a message received at 23:59:59.999 lands in the
right file even if the write happens after midnight.

Each time a DayFile opens a day it creates a NEW segment, <day>.<first recv_ns>.ndjson.gz,
and never appends to an existing file. A crash (kill -9) leaves the last gzip member
unfinished; appending a new member after it would make everything after the crash
unreadable, because the decompressor reads the new member's header as more deflate data.
Segment names sort chronologically, so a day is `sorted(dir.glob(f"{day}.*.ndjson.gz"))`.

Readers must tolerate an unfinished final member (a crash, or a file still being written):
read_lines stops cleanly at that point.
"""
import gzip
import sys
import time
import zlib
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator


def utc_date(recv_ns: int) -> str:
    return datetime.fromtimestamp(recv_ns / 1e9, tz=timezone.utc).strftime("%Y-%m-%d")


class DayFile:
    def __init__(self, directory: Path):
        self.directory = directory
        self._date = None
        self._fh = None

    def _open_segment(self, date_str: str, recv_ns: int):
        self.directory.mkdir(parents=True, exist_ok=True)
        n = recv_ns
        while True:
            try:  # "x": exclusive create, so an existing (possibly crashed) file is never touched
                return gzip.open(self.directory / f"{date_str}.{n}.ndjson.gz", "xt", encoding="utf-8")
            except FileExistsError:
                n += 1

    def write(self, recv_ns: int, text: str) -> None:
        date_str = utc_date(recv_ns)
        if date_str != self._date:
            self.close()
            self._fh = self._open_segment(date_str, recv_ns)
            self._date = date_str
        # A raw newline can only sit in JSON whitespace (it's invalid inside a JSON string),
        # so replacing it keeps the payload equivalent and the one-record-per-line format intact.
        if "\n" in text or "\r" in text:
            text = text.replace("\r", " ").replace("\n", " ")
        self._fh.write(f"{recv_ns}\t{text}\n")
        self._fh.flush()  # per-message flush for v1; measure the cost in the soak before changing

    def roll(self, now_ns: int | None = None) -> None:
        """Close the file once its UTC day is over. A stream that sees no write after
        midnight would otherwise keep yesterday's file open, unfinished, for hours."""
        now_ns = time.time_ns() if now_ns is None else now_ns
        if self._fh and utc_date(now_ns) != self._date:
            self.close()

    def close(self) -> None:
        if self._fh:
            self._fh.close()
            self._fh = None
            self._date = None


def read_lines(path: Path) -> Iterator[tuple[int, str]]:
    """Yields (recv_ns, text). Stops quietly at an unfinished final gzip member; stops with
    a warning on damaged data, since anything after the damage is lost to this reader."""
    try:
        with gzip.open(path, "rt", encoding="utf-8") as f:
            for line in f:
                if not line.endswith("\n"):
                    return  # partial last line from a crash
                recv_ns, _, text = line.rstrip("\n").partition("\t")
                yield int(recv_ns), text
    except EOFError:
        return
    except (gzip.BadGzipFile, zlib.error) as e:
        print(f"[storage] {path}: damaged gzip data ({e}); stopped reading there", file=sys.stderr)
