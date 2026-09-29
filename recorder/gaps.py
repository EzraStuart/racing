"""
Gap records: data/gaps.ndjson, one JSON object per line. Machine-readable because
rest_poller consumes it to drive trade backfill.

    {"source": "ws"|"rest", "kind": ..., "start_ns": ..., "end_ns": ..., ...extra fields}
"""
import json
import sys
from pathlib import Path


def log_gap(gaps_file: Path, /, source: str, kind: str, start_ns: int, end_ns: int, **fields) -> None:
    # gaps_file is positional-only so a record can carry its own "path" field (REST gaps do).
    record = {"source": source, "kind": kind, "start_ns": start_ns, "end_ns": end_ns, **fields}
    gaps_file.parent.mkdir(parents=True, exist_ok=True)
    with open(gaps_file, "a") as f:
        f.write(json.dumps(record, separators=(",", ":")) + "\n")
    print(f"[gap] {source}/{kind}: {(end_ns - start_ns) / 1e9:.1f}s {fields}", file=sys.stderr)
