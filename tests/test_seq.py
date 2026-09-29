from recorder.seq import SeqTracker


def test_in_order_passes_and_skip_detected():
    s = SeqTracker()
    assert s.observe(1, 5) is None  # first message sets the baseline
    assert s.observe(1, 6) is None
    assert s.observe(1, 8) == (7, 8)
    assert s.observe(1, 9) is None  # continues from the new position


def test_sids_are_independent_and_reset_forget():
    s = SeqTracker()
    s.observe(1, 1)
    s.observe(2, 100)
    assert s.observe(1, 2) is None
    s.reset(2, 1)
    assert s.observe(2, 2) is None
    s.forget(1)
    assert s.observe(1, 50) is None  # unknown sid again: new baseline, not an error
