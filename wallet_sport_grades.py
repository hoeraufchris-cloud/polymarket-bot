"""
wallet_sport_grades.py - display-only wallet x sport grading.

Grades each (wallet, sport) cell on resolved signals (live tracked alerts plus
shadow signals). Nothing here changes alerts, scoring, filters or execution.

Per cell:
    n           resolved signals
    roi_pct     flat 1u ROI, net of Polymarket taker fees when fees.py is available
    shrunk_pct  roi pulled toward the pool mean: (n*roi + K*pool) / (n + K)
    status      "insufficient" (n < MIN_N), "veto_candidate" (n >= VETO_MIN_N and
                roi <= VETO_ROI_PCT), else "ok"

Why shrinkage: per-bet return SD is about 100% of stake, so the standard error is
about 10 pts at n=100. Raw cell ROI at n<100 is mostly noise.
"""
import time

try:
    import fees as _fees
except Exception:
    _fees = None

MIN_N = 30
VETO_MIN_N = 40
VETO_ROI_PCT = -10.0
SHRINK_K = 100


def _unit_pnl(price, won, category="sports"):
    """Net P&L of a 1-unit taker bet at `price`; gross if fees are unavailable."""
    if _fees is not None:
        return _fees.bet_net_pnl(1.0, price, won, category=category)
    return (1.0 / price - 1.0) if won else -1.0


def compute_wallet_sport_grades(rows, category="sports", min_n=MIN_N, veto_min_n=VETO_MIN_N,
                                veto_roi_pct=VETO_ROI_PCT, shrink_k=SHRINK_K):
    """rows: iterable of tracked/shadow row dicts. Returns {"cells": {...}, "pool_roi_pct", "n"}."""
    sums = {}
    total_units = 0.0
    total_n = 0
    for row in rows:
        if not isinstance(row, dict) or not row.get("resolved"):
            continue
        result = str(row.get("result", "") or "").strip().upper()
        if result not in ("WIN", "LOSS"):
            continue
        wallet = str(row.get("wallet", "") or "").strip().lower()
        sport = str(row.get("sport", "") or "").strip() or "Other"
        try:
            price = float(row.get("current_price_at_alert"))
        except (TypeError, ValueError):
            continue
        if not wallet or not (0.02 <= price <= 0.98):
            continue
        units = _unit_pnl(price, result == "WIN", category)
        cell = sums.setdefault((wallet, sport), [0, 0.0])
        cell[0] += 1
        cell[1] += units
        total_units += units
        total_n += 1

    pool_roi = (total_units / total_n * 100.0) if total_n else 0.0
    cells = {}
    for (wallet, sport), (n, units) in sums.items():
        roi = units / n * 100.0
        shrunk = (n * roi + shrink_k * pool_roi) / (n + shrink_k)
        if n < min_n:
            status = "insufficient"
        elif n >= veto_min_n and roi <= veto_roi_pct:
            status = "veto_candidate"
        else:
            status = "ok"
        cells[(wallet, sport)] = {
            "n": n,
            "roi_pct": round(roi, 1),
            "shrunk_pct": round(shrunk, 1),
            "status": status,
        }
    return {"cells": cells, "pool_roi_pct": round(pool_roi, 1), "n": total_n, "ts": int(time.time())}


def lookup_cell(grades, wallet, sport):
    """Return the cell dict for (wallet, sport) or None."""
    if not isinstance(grades, dict):
        return None
    cells = grades.get("cells") or {}
    return cells.get((str(wallet or "").strip().lower(), str(sport or "").strip() or "Other"))


def format_grades_log(grades, top=8):
    """Short log lines: pool stats, veto candidates, best graded cells. Wallets shown as last 8 chars."""
    cells = (grades or {}).get("cells") or {}
    graded = [(k, v) for k, v in cells.items() if v["status"] != "insufficient"]
    lines = [
        f"[WALLET SPORT GRADES] cells={len(cells)} graded(n>={MIN_N})={len(graded)} "
        f"signals={grades.get('n', 0)} pool_roi={grades.get('pool_roi_pct', 0)}%"
    ]
    vetoes = sorted((x for x in graded if x[1]["status"] == "veto_candidate"), key=lambda x: x[1]["roi_pct"])
    for (w, s), v in vetoes[:top]:
        lines.append(f"[WALLET SPORT GRADES] veto_candidate wallet={w[-8:]} sport={s} n={v['n']} roi={v['roi_pct']}% shrunk={v['shrunk_pct']}%")
    best = sorted(graded, key=lambda x: x[1]["shrunk_pct"], reverse=True)
    for (w, s), v in best[:top]:
        lines.append(f"[WALLET SPORT GRADES] top wallet={w[-8:]} sport={s} n={v['n']} roi={v['roi_pct']}% shrunk={v['shrunk_pct']}%")
    return lines
