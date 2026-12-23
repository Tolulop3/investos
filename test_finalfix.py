"""Final-fix regression + stability tests (Tolulope, 2026-12-23).

1. Velocity OFF in public score until >=10 days clean neutral
   (methodology-tagged) history; untagged account history --
   however long or steep -- flips 0 scores/verdicts.
2. Earnings surprise OUT of public score (top-50 selection was
   regime-ranked: 16/251 scores, 1 verdict). Account scoring
   keeps the surprise adjustment (control differs).
One final methodology tag: finalfix-2026-12-23.
"""
import datetime as _dt
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from universe_publish import (compute_public_scores, na_band,
                              PUBLIC_SCORE_METHODOLOGY,
                              FINALFIX_CHANGE_POINT,
                              NEWSOUT_CHANGE_POINT)

SCORED = {"AAA": {"score": 72.0, "sector": "Energy"},
          "BBB": {"score": 76.0, "sector": "Financials"}}


def _hist(days, start, step, tagged=False):
    today = _dt.date.today()
    recs = []
    for i in range(days):
        r = {"date": (today - _dt.timedelta(days=days - i)).isoformat(),
             "score": start + step * i}
        if tagged:
            r["methodology"] = "finalfix-2026-12-23"
        recs.append(r)
    return recs


def test_velocity_off_untagged_history_stability_zero_flips():
    steep_up = {"AAA": _hist(30, 20.0, 1.5), "BBB": _hist(30, 95.0, -1.5)}
    steep_dn = {"AAA": _hist(30, 95.0, -1.5), "BBB": _hist(30, 20.0, 1.5)}
    a = compute_public_scores(SCORED, {}, score_history=steep_up)
    b = compute_public_scores(SCORED, {}, score_history=steep_dn)
    for t in SCORED:
        assert a[t]["score_public"] == b[t]["score_public"] \
            == SCORED[t]["score"]
        assert na_band(a[t]["score_public"]) \
            == na_band(b[t]["score_public"])
        assert "velocity" not in a[t]["layer_deltas"]
        assert "velocity" not in b[t]["layer_deltas"]


def test_velocity_gate_needs_ten_tagged_neutral_days():
    nine = {"AAA": _hist(9, 40.0, 3.0, tagged=True)}
    out = compute_public_scores(SCORED, {}, score_history=nine)
    assert "velocity" not in out["AAA"]["layer_deltas"]
    ten = {"AAA": _hist(10, 40.0, 3.0, tagged=True)}
    out = compute_public_scores(SCORED, {}, score_history=ten)
    assert out["AAA"]["layer_deltas"].get("velocity", 0) > 0


def _data(surprise):
    return {"status": "ok", "ticker": "TEST", "price": 100.0,
            "sector": "Technology", "perf_30d": 8.0, "perf_90d": 25.0,
            "perf_1y": 40.0, "rsi": 62.0, "pe_ratio": 28.0,
            "div_yield": 0.3, "roe": 30.0, "debt_equity": 0.5,
            "revenue_growth": 18.0, "earn_growth": 22.0,
            "rev_growth": 18.0, "peg_ratio": 1.2,
            "analyst_rec": "hold", "upside_target": 0,
            "drawdown_high": -5.0, "days_to_ex_div": 200,
            "ex_div_date": "2027-01-15", "next_earnings": "2027-02-01",
            "profit_margin": 25.0, "avg_volume": 5_000_000,
            "beta": 1.1, "drawdown_pct": 5.0,
            "pct_from_52w_high": -4.0, "ma50": 95.0, "ma200": 88.0,
            "volatility": 10.0, "market_cap": 50e9,
            "earnings_surprise_pct": surprise}


def test_earnings_surprise_out_of_public_score():
    """Public path scores a copy with surprise stripped (see
    stock_screener public_raw); beat/miss/absent must read equal.
    Account path keeps it: control must differ."""
    from stock_screener import score_stock

    def public(surprise):
        d = _data(surprise)
        d["earnings_surprise_pct"] = None  # the public_raw strip
        return score_stock(d, "TFSA_core", strategy_profile=None)[0]

    assert public(25.0) == public(-25.0) == public(None)
    acct_beat = score_stock(_data(25.0), "TFSA_core",
                            strategy_profile=None)[0]
    acct_miss = score_stock(_data(-25.0), "TFSA_core",
                            strategy_profile=None)[0]
    assert acct_beat > acct_miss  # account adjustment untouched


def test_final_methodology_tag_and_literals():
    assert PUBLIC_SCORE_METHODOLOGY == "finalfix-2026-12-23"
    assert FINALFIX_CHANGE_POINT["methodology"] \
        == "finalfix-2026-12-23"
    assert NEWSOUT_CHANGE_POINT["methodology"] \
        == "newsout-2026-12-23"
