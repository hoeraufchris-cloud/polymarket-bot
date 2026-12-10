import wallet_sport_grades as wsg


def row(wallet, sport, price, result, resolved=True):
    return {"wallet": wallet, "sport": sport, "current_price_at_alert": price,
            "resolved": resolved, "result": result}


def test_empty():
    g = wsg.compute_wallet_sport_grades([])
    assert g["cells"] == {} and g["n"] == 0


def test_skips_unresolved_and_bad_price():
    g = wsg.compute_wallet_sport_grades([
        row("0xa", "NBA", 0.5, "WIN", resolved=False),
        row("0xa", "NBA", 0.99, "WIN"),
        row("0xa", "NBA", None, "WIN"),
        row("0xa", "NBA", 0.5, "PUSH"),
    ])
    assert g["n"] == 0


def test_insufficient_and_roi_math():
    wsg._fees = None  # gross math for exact check
    rows = [row("0xA", "NBA", 0.5, "WIN"), row("0xa", "NBA", 0.5, "LOSS")]
    g = wsg.compute_wallet_sport_grades(rows)
    cell = wsg.lookup_cell(g, "0xa", "NBA")
    assert cell["n"] == 2 and cell["roi_pct"] == 0.0 and cell["status"] == "insufficient"


def test_veto_candidate_and_shrinkage():
    wsg._fees = None
    rows = [row("0xbad", "MLB", 0.5, "LOSS") for _ in range(40)]
    rows += [row("0xgood", "MLB", 0.5, "WIN") for _ in range(60)]
    g = wsg.compute_wallet_sport_grades(rows)
    bad = wsg.lookup_cell(g, "0xbad", "MLB")
    assert bad["status"] == "veto_candidate" and bad["roi_pct"] == -100.0
    # pool = (60*1 - 40*1)/100 = +20%; shrunk = (40*-100 + 100*20)/140
    assert abs(bad["shrunk_pct"] - round((-4000 + 2000) / 140, 1)) < 0.11
    assert wsg.lookup_cell(g, "0xgood", "MLB")["status"] == "ok"


def test_fee_lowers_roi():
    rows = [row("0xa", "NBA", 0.5, "WIN") for _ in range(30)]
    wsg._fees = None
    gross = wsg.compute_wallet_sport_grades(rows)["cells"][("0xa", "NBA")]["roi_pct"]
    import importlib, fees
    wsg._fees = fees
    net = wsg.compute_wallet_sport_grades(rows)["cells"][("0xa", "NBA")]["roi_pct"]
    assert net < gross


def test_log_format_uses_last8():
    wsg._fees = None
    rows = [row("0x" + "1" * 32 + "abcdef12", "NHL", 0.5, "LOSS") for _ in range(45)]
    lines = wsg.format_grades_log(wsg.compute_wallet_sport_grades(rows))
    assert any("wallet=abcdef12" in l and "veto_candidate" in l for l in lines)
    assert not any("1111" in l for l in lines)


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print("ok", name)
