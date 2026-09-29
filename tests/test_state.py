import os

import pytest

from recorder.state import read_json, write_json_atomic


def test_round_trip_and_default(tmp_path):
    assert read_json(tmp_path / "x.json", {"d": 1}) == {"d": 1}
    write_json_atomic(tmp_path / "x.json", {"a": [1, 2]})
    assert read_json(tmp_path / "x.json") == {"a": [1, 2]}


def test_crash_mid_write_leaves_old_file(tmp_path, monkeypatch):
    path = tmp_path / "x.json"
    write_json_atomic(path, {"old": True})

    def boom(*_):
        raise OSError("disk died")

    monkeypatch.setattr(os, "replace", boom)
    with pytest.raises(OSError):
        write_json_atomic(path, {"new": True})
    assert read_json(path) == {"old": True}
    assert [p.name for p in tmp_path.iterdir()] == ["x.json"]  # temp file cleaned up
