"""scripts/backup.sh, run for real against a local rsync target."""
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent


def run_backup(tmp_path, files: dict[str, bytes]):
    root = tmp_path / "checkout"
    (root / "scripts").mkdir(parents=True)
    shutil.copy(REPO / "scripts" / "backup.sh", root / "scripts")
    for rel, data in files.items():
        p = root / "data" / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    target = tmp_path / "target"
    target.mkdir()
    r = subprocess.run(["bash", str(root / "scripts" / "backup.sh"), f"{target}/"],
                       capture_output=True, text=True)
    return r, target


def test_backup_skips_todays_segments(tmp_path):
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    r, target = run_backup(tmp_path, {
        f"raw/ws/{today}.1790812800000000001.ndjson.gz": b"still being written",
        "raw/ws/2026-10-01.1790812800000000001.ndjson.gz": b"closed",
    })
    assert r.returncode == 0, r.stderr
    assert [p.name for p in (target / "raw" / "ws").iterdir()] == ["2026-10-01.1790812800000000001.ndjson.gz"]
