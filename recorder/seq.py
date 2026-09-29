"""
Sequence checking. Kalshi numbers messages per subscription (sid), not per market, so a
gap says the subscription lost something without saying which market - the caller has to
re-snapshot the whole subscription. That's why orderbook subscriptions are chunked.
"""


class SeqTracker:
    def __init__(self):
        self._last: dict[int, int] = {}

    def observe(self, sid: int, seq: int) -> tuple[int, int] | None:
        """Returns (expected, got) on a gap, else None. The first message seen for a sid sets
        the baseline - there's nothing earlier to compare it with."""
        last = self._last.get(sid)
        self._last[sid] = seq
        if last is None or seq == last + 1:
            return None
        return (last + 1, seq)

    def reset(self, sid: int, seq: int) -> None:
        self._last[sid] = seq

    def forget(self, sid: int) -> None:
        self._last.pop(sid, None)
