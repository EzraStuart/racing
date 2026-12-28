import gzip
import zlib

from recorder.storage import DayFile, read_lines

DAY1_END = 1790812799_999_000_000   # 2026-09-30T23:59:59.999Z
DAY2 = 1790812800_000_000_001       # 2026-10-01T00:00:00Z


def day_rows(directory):
    return [row for p in sorted(directory.glob("*.ndjson.gz")) for row in read_lines(p)]


def test_round_trip_and_utc_rollover(tmp_path):
    f = DayFile(tmp_path)
    f.write(DAY1_END, '{"a":1}')
    f.write(DAY2, '{"b":2}')
    f.close()
    day1, day2 = sorted(tmp_path.iterdir())
    assert (day1.name, day2.name) == ("2026-09-30.1790812799999000000.ndjson.gz",
                                      "2026-10-01.1790812800000000001.ndjson.gz")
    assert list(read_lines(day1)) == [(DAY1_END, '{"a":1}')]
    assert list(read_lines(day2)) == [(DAY2, '{"b":2}')]


def test_each_open_is_a_new_segment_and_the_day_reads_in_order(tmp_path):
    for i in range(3):
        f = DayFile(tmp_path)
        f.write(DAY2 + i, f'{{"i":{i}}}')
        f.close()
    assert len(list(tmp_path.iterdir())) == 3
    assert [t for _, t in day_rows(tmp_path)] == ['{"i":0}', '{"i":1}', '{"i":2}']


def test_newlines_cannot_split_a_record(tmp_path):
    f = DayFile(tmp_path)
    f.write(DAY2, '{\n "a": 1\r\n}')
    f.close()
    assert day_rows(tmp_path) == [(DAY2, '{  "a": 1  }')]


def test_truncated_file_yields_complete_lines_only(tmp_path):
    f = DayFile(tmp_path)
    for i in range(200):
        f.write(DAY2 + i, '{"x":"' + "y" * 50 + '"}')
    f.close()
    [path] = tmp_path.iterdir()
    data = path.read_bytes()
    path.write_bytes(data[: len(data) - 20])  # simulate a crash mid-write
    lines = list(read_lines(path))
    assert all(t.endswith('"}') for _, t in lines)
    assert len(lines) < 200


def test_restart_after_crash_keeps_both_runs_readable(tmp_path):
    f = DayFile(tmp_path)
    f.write(DAY2, '{"run":1}')
    # What kill -9 leaves behind: every line flushed, but the gzip member never finished.
    crashed = {p: p.read_bytes() for p in tmp_path.iterdir()}
    f.close()
    for p, data in crashed.items():
        p.write_bytes(data)

    g = DayFile(tmp_path)  # systemd restarts the recorder the same day
    g.write(DAY2 + 1, '{"run":2}')
    g.close()
    assert day_rows(tmp_path) == [(DAY2, '{"run":1}'), (DAY2 + 1, '{"run":2}')]


def test_damaged_file_stops_with_a_warning_not_an_exception(tmp_path, capsys):
    # The layout the old append-after-crash produced: an unfinished member, then a new one.
    z = zlib.compressobj(wbits=31)  # gzip container
    unfinished = z.compress(b'1\t{"a":1}\n') + z.flush(zlib.Z_SYNC_FLUSH)
    path = tmp_path / "2026-10-01.ndjson.gz"
    path.write_bytes(unfinished + gzip.compress(b'2\t{"b":2}\n'))

    rows = list(read_lines(path))
    assert rows == [(1, '{"a":1}'), (2, '{"b":2}')][:len(rows)]  # a clean prefix, never garbage
    assert str(path) in capsys.readouterr().err


def test_roll_closes_a_past_days_file_without_waiting_for_a_write(tmp_path, is_complete_gzip):
    f = DayFile(tmp_path)
    f.write(DAY1_END, '{"a":1}')
    [path] = tmp_path.iterdir()
    assert not is_complete_gzip(path)
    f.roll(now_ns=DAY2)
    assert is_complete_gzip(path)


def test_roll_keeps_todays_file_open(tmp_path):
    f = DayFile(tmp_path)
    f.write(DAY2, '{"a":1}')
    f.roll(now_ns=DAY2 + 1)
    f.write(DAY2 + 2, '{"a":2}')
    f.close()
    assert len(list(tmp_path.iterdir())) == 1  # no new segment per heartbeat
