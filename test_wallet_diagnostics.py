"""Offline tests for compute_wallet_trading_diagnostics and its wiring in fetch_wallet_history_stats.

Run: python3 test_wallet_diagnostics.py
No network access needed (requests.get is mocked).
"""
import time

import analyze_activity as aa

NOW = time.time()
H = 3600.0


def row(side, market, outcome, shares, price, ts_offset_h=0.0):
    return {
        "side": side,
        "conditionId": market,
        "outcome": outcome,
        "size": shares,
        "price": price,
        "usdcSize": shares * price,
        "timestamp": int(NOW - ts_offset_h * H),
        "type": "TRADE",
    }


def test_empty():
    d = aa.compute_wallet_trading_diagnostics([])
    assert d["markets_bought"] == 0
    assert d["both_sides_rate"] is None
    assert d["sell_to_buy_ratio"] is None
    assert d["early_exit_rate"] is None
    assert d["median_exit_hold_hours"] is None


def test_directional_only():
    rows = [row("BUY", "m1", "Lakers", 200, 0.5), row("BUY", "m2", "Over", 400, 0.5)]
    d = aa.compute_wallet_trading_diagnostics(rows)
    assert d["markets_bought"] == 2
    assert d["both_sides_rate"] == 0.0
    assert d["sell_to_buy_ratio"] == 0.0
    assert d["early_exit_rate"] == 0.0


def test_both_sides_meaningful_vs_incidental():
    rows = [
        # m1: $500 vs $300 -> meaningful both sides
        row("BUY", "m1", "Lakers", 1000, 0.5),
        row("BUY", "m1", "Celtics", 600, 0.5),
        # m2: $1000 vs $60 (ratio 0.06) -> incidental, not counted
        row("BUY", "m2", "Over", 2000, 0.5),
        row("BUY", "m2", "Under", 120, 0.5),
        # m3: $200 vs $20 (below $50 floor) -> not counted
        row("BUY", "m3", "Yes", 400, 0.5),
        row("BUY", "m3", "No", 40, 0.5),
    ]
    d = aa.compute_wallet_trading_diagnostics(rows)
    assert d["markets_bought"] == 3, d
    assert d["both_sides_rate"] == round(1 / 3, 3), d


def test_exit_and_hold_time():
    rows = [
        row("BUY", "m1", "Lakers", 200, 0.5, ts_offset_h=10),   # $100 bought 10h ago
        row("SELL", "m1", "Lakers", 120, 0.6, ts_offset_h=4),   # sold 60% 4h ago -> exited, hold 6h
        row("BUY", "m2", "Over", 200, 0.5, ts_offset_h=8),      # $100
        row("SELL", "m2", "Over", 40, 0.6, ts_offset_h=2),      # sold 20% -> not exited
    ]
    d = aa.compute_wallet_trading_diagnostics(rows)
    assert d["positions_bought"] == 2
    assert d["early_exit_rate"] == 0.5, d
    assert abs(d["median_exit_hold_hours"] - 6.0) < 0.01, d
    # sells: 120*0.6 + 40*0.6 = 96 ; buys: 100 + 100 = 200
    assert d["sell_to_buy_ratio"] == round(96 / 200, 3), d


def test_slug_fallback_and_junk_rows():
    rows = [
        {"side": "BUY", "slug": "nba-lal-bos", "outcome": "Lakers", "size": 200, "price": 0.5, "usdcSize": 100,
         "timestamp": int(NOW)},
        {"side": "BUY", "outcome": "Lakers", "size": 200, "price": 0.5, "usdcSize": 100},   # no market key -> skipped
        {"side": "REDEEM", "slug": "nba-lal-bos", "outcome": "Lakers", "size": 200, "price": 1},  # not BUY/SELL
        "not a dict",
        {"side": "BUY", "slug": "x", "outcome": "A", "size": 0, "price": 0.5},              # zero size -> skipped
    ]
    d = aa.compute_wallet_trading_diagnostics(rows)
    assert d["markets_bought"] == 1, d
    assert d["buy_notional"] == 100.0, d


class FakeResponse:
    def __init__(self, rows, cursor):
        self.status_code = 200
        self._payload = {"data": rows, "pagination": {"next_cursor": cursor}}

    def raise_for_status(self):
        pass

    def json(self):
        return self._payload


def _run_fetch(pages_rows, last_cursor):
    calls = {"n": 0}

    def fake_get(url, params=None, timeout=None):
        i = calls["n"]
        calls["n"] += 1
        cursor = "next" if i < len(pages_rows) - 1 else last_cursor
        return FakeResponse(pages_rows[i], cursor)

    original = aa.requests.get
    aa.requests.get = fake_get
    try:
        return aa.fetch_wallet_history_stats("0x" + "ab" * 20), calls["n"]
    finally:
        aa.requests.get = original


def _page(n, offset_start):
    # unique rows, newest first, all inside the lookback window
    return [
        {
            "side": "BUY",
            "conditionId": f"m{offset_start + k}",
            "outcome": "Yes",
            "size": 200,
            "price": 0.5,
            "usdcSize": 100,
            "timestamp": int(NOW - (offset_start + k) * 60),
            "transactionHash": f"0x{offset_start + k}",
            "type": "TRADE",
        }
        for k in range(n)
    ]


def test_fetch_short_history_not_truncated():
    stats, calls = _run_fetch([_page(120, 0)], last_cursor=None)
    assert calls == 1
    assert stats["trade_count"] == 120
    assert stats["diag"]["truncated"] is False, stats["diag"]
    assert stats["diag"]["markets_bought"] == 120
    assert stats["diag"]["coverage_days"] is not None


def test_fetch_page_cap_marks_truncated():
    pages = [_page(aa.WALLET_HISTORY_STATS_PAGE_LIMIT, i * aa.WALLET_HISTORY_STATS_PAGE_LIMIT)
             for i in range(aa.WALLET_HISTORY_STATS_MAX_PAGES_PER_WALLET)]
    stats, calls = _run_fetch(pages, last_cursor="more")
    assert calls == aa.WALLET_HISTORY_STATS_MAX_PAGES_PER_WALLET
    assert stats["diag"]["truncated"] is True, stats["diag"]


def test_disabled_flag_leaves_stats_unchanged():
    aa.WALLET_DIAG_ENABLED = False
    try:
        stats, _ = _run_fetch([_page(10, 0)], last_cursor=None)
    finally:
        aa.WALLET_DIAG_ENABLED = True
    assert "diag" not in stats
    assert stats["trade_count"] == 10


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
        print(f"PASS {t.__name__}")
    print(f"{len(tests)} tests passed")
