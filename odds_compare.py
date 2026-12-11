"""
odds_compare.py - SHADOW-LOG ONLY price comparison against Novig / Kalshi / Polymarket US using
The Odds API (https://the-odds-api.com). It never changes alerts, stakes or bets unless the
optional alert line is switched on (ODDS_COMPARE_ALERT_ENABLED=1, default OFF).

What it does for a Polymarket sports alert:
  1. Finds the matching Odds API event (sport from the slug prefix, start time, team names).
  2. Reads that event's price for the same side on the exchanges (us_ex region).
  3. Logs one line:  [ODDS] {json}   with quoted price, price age, and an all-in estimate per venue.

Supported markets in v1: moneyline (team-name outcome) and totals (Over/Under with a line in the
slug, e.g. ...-total-8pt5). Spreads, props and soccer Yes/No markets are logged as unsupported so
the match rate is measurable. Nothing here is verified against live responses; every miss logs a
reason.

Environment variables (the API key is NEVER stored in code):
  ODDS_API_KEY                      required. If unset the module does nothing.
  ODDS_COMPARE_ENABLED              default 1. 0/false/no/off switches the whole module off.
  ODDS_COMPARE_ALERT_ENABLED        default 0. 1 adds a "Best alt" line to the Pushover alert
                                    (adds a synchronous API call, bounded by ODDS_COMPARE_TIMEOUT).
  ODDS_COMPARE_BOOKS                default novig,kalshi,polymarket_us
  ODDS_COMPARE_TIMEOUT              seconds per HTTP call, default 4
  ODDS_COMPARE_MIN_REMAINING        stop calling when the API reports fewer credits left, default 2000
  ODDS_COMPARE_DAILY_CREDIT_CAP     max credits this process spends per UTC day, default 3000
  ODDS_FEE_RATE_NOVIG               default 0.03  (ASSUMED rate*p*(1-p) form; verify on Novig)
  ODDS_FEE_RATE_KALSHI              default 0.07  (matches kalshi_compare.py)
  ODDS_FEE_RATE_POLYMARKET_US       default POLY_FEE_RATE_SPORTS or 0.11
"""
import json
import os
import re
import threading
import time
from datetime import datetime, timedelta, timezone

import requests

_OFF = {"0", "false", "no", "off"}
ODDS_COMPARE_ENABLED = os.getenv("ODDS_COMPARE_ENABLED", "1").strip().lower() not in _OFF
ODDS_COMPARE_ALERT_ENABLED = os.getenv("ODDS_COMPARE_ALERT_ENABLED", "0").strip().lower() not in _OFF | {""}
ODDS_BASE = os.getenv("ODDS_API_BASE_URL", "https://api.the-odds-api.com/v4").rstrip("/")
BOOKS = [b.strip() for b in os.getenv("ODDS_COMPARE_BOOKS", "novig,kalshi,polymarket_us").split(",") if b.strip()]
TIMEOUT = float(os.getenv("ODDS_COMPARE_TIMEOUT", "4"))
MIN_REMAINING = int(os.getenv("ODDS_COMPARE_MIN_REMAINING", "2000"))
DAILY_CAP = int(os.getenv("ODDS_COMPARE_DAILY_CREDIT_CAP", "3000"))
EVENTS_TTL = 120   # seconds; /events is free
ODDS_TTL = 15      # seconds; avoids paying twice for the same event within one burst of alerts
START_TOLERANCE_MIN = 20

FEE_RATES = {
    "novig": float(os.getenv("ODDS_FEE_RATE_NOVIG", "0.03")),
    "kalshi": float(os.getenv("ODDS_FEE_RATE_KALSHI", "0.07")),
    "polymarket_us": float(os.getenv("ODDS_FEE_RATE_POLYMARKET_US", os.getenv("POLY_FEE_RATE_SPORTS", "0.11"))),
}
PM_FEE_RATE = float(os.getenv("POLY_FEE_RATE_SPORTS", "0.11"))

# Polymarket slug prefix -> Odds API sport key. Soccer/tennis/esports are not mapped in v1.
SPORT_MAP = {
    "nba": "basketball_nba",
    "wnba": "basketball_wnba",
    "cbb": "basketball_ncaab",
    "nfl": "americanfootball_nfl",
    "cfb": "americanfootball_ncaaf",
    "nhl": "icehockey_nhl",
    "mlb": "baseball_mlb",
}

_lock = threading.Lock()
_events_cache = {}   # sport_key -> (ts, events)
_odds_cache = {}     # (event_id, market) -> (ts, event_odds_json)
_credits = {"day": None, "spent": 0, "remaining": None}


# ---------------------------------------------------------------- helpers
def _api_key():
    return os.getenv("ODDS_API_KEY", "").strip()


def _active():
    return ODDS_COMPARE_ENABLED and bool(_api_key())


def _tokens(name):
    stop = {"fc", "cf", "sc", "afc", "ac", "the", "club", "de", "vs", "st"}
    return {t for t in re.sub(r"[^a-z0-9]+", " ", str(name or "").lower()).split() if t and t not in stop}


def _same_team(a, b):
    ta, tb = _tokens(a), _tokens(b)
    if not ta or not tb:
        return False
    return ta <= tb or tb <= ta


def _parse_ts(s):
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except Exception:
        return None


def classify(slug):
    s = str(slug or "").lower()
    if "-spread-" in s:
        return "spread"
    if "-total-" in s:
        return "total"
    return "moneyline"


def parse_slug(slug):
    """'nba-lal-bos-2026-11-20[-...]' -> (prefix, date) or None."""
    m = re.match(r"^([a-z0-9]+)-[a-z0-9]{2,10}-[a-z0-9]{2,10}-(\d{4})-(\d{2})-(\d{2})", str(slug or "").lower())
    if not m:
        return None
    try:
        return m.group(1), datetime(int(m.group(2)), int(m.group(3)), int(m.group(4)), tzinfo=timezone.utc)
    except ValueError:
        return None


def parse_total_line(slug):
    """'...-total-8pt5' -> 8.5"""
    m = re.search(r"-total-(\d+)pt(\d+)", str(slug or "").lower())
    if not m:
        return None
    return float(f"{m.group(1)}.{m.group(2)}")


def _note_credits(resp, cost):
    try:
        last = int(float(resp.headers.get("x-requests-last", cost)))
    except (TypeError, ValueError):
        last = cost
    try:
        rem = int(float(resp.headers.get("x-requests-remaining")))
    except (TypeError, ValueError):
        rem = None
    with _lock:
        today = datetime.now(timezone.utc).date()
        if _credits["day"] != today:
            _credits["day"], _credits["spent"] = today, 0
        _credits["spent"] += last
        if rem is not None:
            _credits["remaining"] = rem
    return last, rem


def _credit_ok(cost):
    with _lock:
        today = datetime.now(timezone.utc).date()
        if _credits["day"] != today:
            _credits["day"], _credits["spent"] = today, 0
        if _credits["spent"] + cost > DAILY_CAP:
            return False, f"daily_cap({DAILY_CAP})"
        rem = _credits["remaining"]
        if rem is not None and rem - cost < MIN_REMAINING:
            return False, f"credit_reserve(remaining={rem})"
    return True, ""


def _get(path, params, cost):
    ok, why = _credit_ok(cost)
    if not ok:
        raise RuntimeError(why)
    p = dict(params)
    p["apiKey"] = _api_key()
    r = requests.get(f"{ODDS_BASE}{path}", params=p, timeout=TIMEOUT)
    last, rem = _note_credits(r, cost)
    if r.status_code != 200:
        # never echo the URL (it contains the key)
        raise RuntimeError(f"http_{r.status_code}")
    return r.json()


def _events(sport_key):
    now = time.time()
    with _lock:
        hit = _events_cache.get(sport_key)
    if hit and now - hit[0] < EVENTS_TTL:
        return hit[1]
    ev = _get(f"/sports/{sport_key}/events", {}, 0)  # free endpoint
    with _lock:
        _events_cache[sport_key] = (now, ev)
    return ev


def _event_odds(sport_key, event_id, market):
    now = time.time()
    key = (event_id, market)
    with _lock:
        hit = _odds_cache.get(key)
    if hit and now - hit[0] < ODDS_TTL:
        return hit[1]
    data = _get(
        f"/sports/{sport_key}/events/{event_id}/odds",
        {"bookmakers": ",".join(BOOKS), "markets": market, "oddsFormat": "decimal"},
        1,
    )
    with _lock:
        _odds_cache[key] = (now, data)
    return data


def _find_event(sport_key, g, kind, outcome, title):
    events = _events(sport_key)
    start = _parse_ts(g.get("event_start_time"))
    parsed = parse_slug(g.get("slug") or g.get("market_slug"))
    cands = []
    for e in events:
        ct = _parse_ts(e.get("commence_time"))
        if ct is None:
            continue
        if start is not None:
            if abs((ct - start).total_seconds()) > START_TOLERANCE_MIN * 60:
                continue
        elif parsed is not None:
            if abs((ct - parsed[1]).total_seconds()) > 36 * 3600:
                continue
        cands.append(e)
    if not cands:
        return None, f"no_event_in_window(events={len(events)})"
    hits = []
    for e in cands:
        home, away = e.get("home_team", ""), e.get("away_team", "")
        if kind == "moneyline":
            if _same_team(outcome, home) or _same_team(outcome, away):
                hits.append(e)
        else:  # total: the market title names both teams
            m = re.match(r"^\s*(.+?)\s+vs\.?\s+(.+?)\s*(?::|$)", str(title or ""), re.I)
            if m and ((_same_team(m.group(1), home) and _same_team(m.group(2), away))
                      or (_same_team(m.group(1), away) and _same_team(m.group(2), home))):
                hits.append(e)
    if len(hits) == 1:
        return hits[0], "ok"
    return None, f"team_match_{len(hits)}_of_{len(cands)}"


def _all_in(p, rate):
    return p + rate * p * (1.0 - p)


def _book_side_price(book, market_key, kind, side_team, ou, line):
    """Returns (decimal, last_update_iso) for the requested side or (None, reason)."""
    for m in book.get("markets", []):
        if m.get("key") != market_key:
            continue
        for o in m.get("outcomes", []):
            if kind == "moneyline":
                if _same_team(o.get("name"), side_team):
                    return float(o["price"]), m.get("last_update") or book.get("last_update")
            else:
                pt = o.get("point")
                if str(o.get("name", "")).lower() == ou and pt is not None and abs(float(pt) - line) < 1e-9:
                    return float(o["price"]), m.get("last_update") or book.get("last_update")
    return None, "side_not_priced"


# ---------------------------------------------------------------- core
def compare(g, pm_price):
    """Returns a result dict (always, never raises). result['status'] is 'ok' or a reason string."""
    res = {"status": "disabled"}
    try:
        if not _active():
            return res
        slug = g.get("slug") or g.get("market_slug")
        outcome = str(g.get("outcome") or "")
        title = str(g.get("title") or g.get("market") or "")
        kind = classify(slug)
        res = {"slug": slug, "outcome": outcome, "kind": kind}
        parsed = parse_slug(slug)
        if not parsed:
            res["status"] = "slug_not_game_format"
            return res
        sport_key = SPORT_MAP.get(parsed[0])
        if not sport_key:
            res["status"] = f"sport_not_mapped({parsed[0]})"
            return res
        if kind == "spread":
            res["status"] = "unsupported_spread_v1"
            return res
        low = outcome.lower()
        if kind == "moneyline" and low in {"yes", "no", "draw"}:
            res["status"] = "unsupported_yes_no_moneyline_v1"
            return res
        line = ou = None
        if kind == "total":
            line = parse_total_line(slug)
            if line is None or not (low.startswith("over") or low.startswith("under")):
                res["status"] = "total_line_or_side_unparsed"
                return res
            ou = "over" if low.startswith("over") else "under"
        res["sport_key"] = sport_key
        ev, why = _find_event(sport_key, g, kind, outcome, title)
        if not ev:
            res["status"] = f"event_{why}"
            return res
        res["event_id"] = ev.get("id")
        market_key = "h2h" if kind == "moneyline" else "totals"
        data = _event_odds(sport_key, ev["id"], market_key)
        pm = float(pm_price)
        pm_all = _all_in(pm, PM_FEE_RATE)
        now = datetime.now(timezone.utc)
        books = {}
        for b in data.get("bookmakers", []):
            dec, lu = _book_side_price(b, market_key, kind, outcome, ou, line)
            if dec is None or dec <= 1.0:
                continue
            p = 1.0 / dec
            age = None
            t = _parse_ts(lu)
            if t is not None:
                age = int((now - t).total_seconds())
            rate = FEE_RATES.get(b.get("key"), 0.0)
            books[b.get("key")] = {
                "dec": round(dec, 3), "p": round(p, 4),
                "all_in": round(_all_in(p, rate), 4), "age_s": age,
            }
        res.update({
            "pm_price": round(pm, 4), "pm_all_in": round(pm_all, 4), "books": books,
            "credits_spent_today": _credits["spent"], "credits_remaining": _credits["remaining"],
        })
        alts = {k: v for k, v in books.items() if k != "polymarket_us"}
        if alts:
            best = min(alts.items(), key=lambda kv: kv[1]["all_in"])
            res["best_alt"] = best[0]
            res["best_alt_all_in"] = best[1]["all_in"]
            res["best_alt_minus_pm_c"] = round((best[1]["all_in"] - pm_all) * 100.0, 2)
        res["status"] = "ok" if books else "no_book_priced_side"
        return res
    except Exception as exc:
        res["status"] = f"error_{type(exc).__name__}:{str(exc)[:80]}"
        return res


def _log_now(g, pm_price):
    try:
        res = compare(g, pm_price)
        if res.get("status") != "disabled":
            print("[ODDS] " + json.dumps(res, separators=(",", ":"), default=str))
    except Exception as exc:
        print(f"[ODDS] error {type(exc).__name__}")


def log_comparison(g, pm_price):
    """Fire-and-forget: runs in a daemon thread so alert delivery is never delayed."""
    if not _active():
        return
    threading.Thread(target=_log_now, args=(dict(g), pm_price), daemon=True).start()


def alert_line(g, pm_price):
    """'Best alt: Novig 51.2c all-in (-1.1c vs PM)\\n' or ''. OFF unless ODDS_COMPARE_ALERT_ENABLED=1.
    Synchronous (bounded by ODDS_COMPARE_TIMEOUT). Shows only when the price is at least as good as PM."""
    if not (_active() and ODDS_COMPARE_ALERT_ENABLED):
        return ""
    try:
        res = compare(g, pm_price)
        if res.get("status") != "ok" or "best_alt" not in res:
            return ""
        diff = res["best_alt_minus_pm_c"]
        age = res["books"][res["best_alt"]].get("age_s")
        if diff > 0:
            return ""
        label = {"novig": "Novig", "kalshi": "Kalshi"}.get(res["best_alt"], res["best_alt"])
        age_txt = f", {age}s old" if age is not None and age >= 0 else ""
        return f"Best alt: {label} {res['best_alt_all_in'] * 100:.1f}c all-in ({diff:+.1f}c vs PM{age_txt})\n"
    except Exception:
        return ""
