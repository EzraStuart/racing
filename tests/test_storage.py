import gzip

from recorder.storage import DayFile, read_lines

DAY1_END = 1790812799_999_000_000   # 2026-09-30T23:59:59.999Z
DAY2 = 1790812800_000_000_001       # 2026-10-01T00:00:00Z


def test_round_trip_and_utc_rollover(tmp_path):
    f = DayFile(tmp_path)
    f.write(DAY1_END, '{"a":1}')
    f.write(DAY2, '{"b":2}')
    f.close()
    assert [p.name for p in sorted(tmp_path.iterdir())] == ["2026-09-30.ndjson.gz", "2026-10-01.ndjson.gz"]
    assert list(read_lines(tmp_path / "2026-09-30.ndjson.gz")) == [(DAY1_END, '{"a":1}')]
    assert list(read_lines(tmp_path / "2026-10-01.ndjson.gz")) == [(DAY2, '{"b":2}')]


def test_append_after_reopen_is_readable(tmp_path):
    for i in range(3):
        f = DayFile(tmp_path)
        f.write(DAY2 + i, f'{{"i":{i}}}')
        f.close()
    assert [t for _, t in read_lines(tmp_path / "2026-10-01.ndjson.gz")] == ['{"i":0}', '{"i":1}', '{"i":2}']


def test_newlines_cannot_split_a_record(tmp_path):
    f = DayFile(tmp_path)
    f.write(DAY2, '{\n "a": 1\r\n}')
    f.close()
    assert list(read_lines(tmp_path / "2026-10-01.ndjson.gz")) == [(DAY2, '{  "a": 1  }')]


def test_truncated_file_yields_complete_lines_only(tmp_path):
    f = DayFile(tmp_path)
    for i in range(200):
        f.write(DAY2 + i, '{"x":"' + "y" * 50 + '"}')
    f.close()
    path = tmp_path / "2026-10-01.ndjson.gz"
    data = path.read_bytes()
    path.write_bytes(data[: len(data) - 20])  # simulate a crash mid-write
    lines = list(read_lines(path))
    assert all(t.endswith('"}') for _, t in lines)
    assert len(lines) < 200
