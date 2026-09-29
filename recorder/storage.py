"""
Append-only raw storage: one gzip file per UTC day per stream, one line per record:

    <recv_ns>\\t<text>

Generalised from racing/recorder/stream_client.py's DayFile. The day is taken from recv_ns,
not from the wall clock at write time, so a message received at 23:59:59.999 lands in the
right file even if the write happens after midnight.

Appending to an existing file adds a new gzip member; Python's gzip reads concatenated
members transparently. A crash can leave a truncated final member - readers must tolerate
EOFError at the end of a file (see read_lines).
"""
import gzip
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

    def path_for(self, date_str: str) -> Path:
        return self.directory / f"{date_str}.ndjson.gz"

    def write(self, recv_ns: int, text: str) -> None:
        date_str = utc_date(recv_ns)
        if date_str != self._date:
            self.close()
            self.directory.mkdir(parents=True, exist_ok=True)
            self._fh = gzip.open(self.path_for(date_str), "at", encoding="utf-8")
            self._date = date_str
        # A raw newline can only sit in JSON whitespace (it's invalid inside a JSON string),
        # so replacing it keeps the payload equivalent and the one-record-per-line format intact.
        if "\n" in text or "\r" in text:
            text = text.replace("\r", " ").replace("\n", " ")
        self._fh.write(f"{recv_ns}\t{text}\n")
        self._fh.flush()  # per-message flush for v1; measure the cost in the soak before changing

    def close(self) -> None:
        if self._fh:
            self._fh.close()
            self._fh = None
            self._date = None


def read_lines(path: Path) -> Iterator[tuple[int, str]]:
    """Yields (recv_ns, text). Stops quietly at a truncated final gzip member."""
    try:
        with gzip.open(path, "rt", encoding="utf-8") as f:
            for line in f:
                if not line.endswith("\n"):
                    return  # partial last line from a crash
                recv_ns, _, text = line.rstrip("\n").partition("\t")
                yield int(recv_ns), text
    except (EOFError, gzip.BadGzipFile):
        return
