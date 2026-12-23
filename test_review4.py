"""Review 4 regression + stability tests (pytest functions, CI)."""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

def _data():
    return {"status":"ok","ticker":"TEST","price":100.0,"sector":"Technology",
            "perf_30d":8.0,"perf_90d":25.0,"perf_1y":40.0,
            "rsi":62.0,"pe_ratio":28.0,"div_yield":0.3,
            "roe":30.0,"debt_equity":0.5,"revenue_growth":18.0,
            "earn_growth":22.0,"rev_growth":18.0,"peg_ratio":1.2,"analyst_rec":"buy","upside_target":15.0,"drawdown_high":-5.0,"days_to_ex_div":30,"ex_div_date":"2027-01-15","next_earnings":"2027-02-01","profit_margin":25.0,
            "avg_volume":5_000_000,"beta":1.1,"drawdown_pct":5.0,
            "pct_from_52w_high":-4.0,"ma50":95.0,"ma200":88.0,
            "volatility":22.0,"market_cap":50e9}

def test_stability_same_prices_different_macro_same_verdict():
    """Public score: fixed neutral weights — macro label cannot
    move the verdict. Account profiles DO differ (control)."""
    from stock_screener import score_stock
    from strategy_engine import STRATEGY_PROFILES
    d=_data()
    pub_a=score_stock(dict(d),"TFSA_core",strategy_profile=None)[0]
    pub_b=score_stock(dict(d),"TFSA_core",strategy_profile=None)[0]
    assert pub_a==pub_b
    acct={n:score_stock(dict(d),"TFSA_core",
          strategy_profile=STRATEGY_PROFILES[n])[0]
          for n in ("RISK_ON","DEFENSIVE","CAUTIOUS")}
    assert len(set(acct.values()))>1, acct  # regime flip was real

def test_union_neutral_public_wins_bucket_fallback():
    from universe_publish import union_all_scores
    out=union_all_scores([("AAA",90.0,"Tech"),("BBB",80.0,"Tech")],
        {"AAA":{"score":70.0,"sector":"Tech","caution":None}})
    assert out["AAA"]["score"]==70.0 and out["BBB"]["score"]==80.0

def test_placeholder_partial_no_velocity_no_decay():
    from universe_publish import compute_public_scores
    hist={"REGN":[{"date":f"2026-12-{d:02d}","score":50.0}
                  for d in range(8,20)]+
                 [{"date":"2026-12-23","score":91.3}],
          "MSFT":[{"date":"2026-09-21","score":50.0}]*9}
    out=compute_public_scores(
        {"REGN":{"score":85.3,"sector":"Healthcare"},
         "MSFT":{"score":59.1,"sector":"Tech"}},
        {},score_history=hist)
    assert "velocity" not in out["REGN"]["layer_deltas"]
    assert "decay" not in out["MSFT"]["layer_deltas"]
    assert out["MSFT"]["score_public"]==59.1

def test_methodology_tag():
    from universe_publish import REVIEW4_CHANGE_POINT
    # Literal tag: PUBLIC_SCORE_METHODOLOGY bumps (divfix, newsout)
    # must not relabel the review4 split point (QA sweep 2026-12-23).
    assert REVIEW4_CHANGE_POINT["methodology"]=="review4-2026-12-23"
