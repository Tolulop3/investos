"""Locked shape (2026-12-23) regression tests.

RS/insider out of public score + coverage gate, 85/60 cutoffs with
published shares, every ETF facts-only, yield recalculation without
a magnitude filter, stability bar, research-priority note.
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from universe_publish import (PUBLIC_SCORE_METHODOLOGY, STABILITY_BAR,
                              build_universe_na, compute_public_scores,
                              na_band)
from yield_audit import audit_outcomes, recalculate_yield
from stability_check import compare


def _scored(n=4):
    return {f"T{i}": {"score": 90.0 - i * 10, "sector": "Tech"}
            for i in range(n)}


def test_cutoffs_reset_once():
    assert na_band(85.0) == "Investigate"
    assert na_band(84.9) == "Watch"
    assert na_band(60.0) == "Watch"
    assert na_band(59.9) == "Pass"
    assert PUBLIC_SCORE_METHODOLOGY == "locked-2026-12-23"


def test_rs_insider_out_and_off_at_partial_coverage():
    scored = _scored()
    out = compute_public_scores(
        scored,
        insider_scores={"T0": {"adjustment": 10}},
        rs_ratings={"T0": {"rs_rating": 99}, "T1": {"rs_rating": 1}})
    for t, v in out.items():
        assert v["score_public"] == v["score_raw"], t
        assert "rs" not in v["layer_deltas"]
        assert "insider" not in v["layer_deltas"]
        assert v["rs_context"] is None
        assert v["insider_context"] is None


def test_rs_insider_beside_only_at_full_coverage():
    scored = _scored()
    out = compute_public_scores(
        scored,
        insider_scores={t: {"adjustment": 5} for t in scored},
        rs_ratings={t: {"rs_rating": 70} for t in scored})
    for v in out.values():
        assert v["score_public"] == v["score_raw"]
        assert v["rs_context"]["rs_rating"] == 70
        assert v["insider_context"]["adjustment"] == 5


def test_every_etf_facts_only_and_shares_published():
    screener = {"dropped": {}, "failed_tickers": [],
                "universe_prices": {"VOO": {"price": 500.0,
                                            "price_date": "2026-12-23"}}}
    scored = {"AAA": {"score": 90.0, "sector": "Tech"},
              "BBB": {"score": 70.0, "sector": "Tech"},
              "CCC": {"score": 40.0, "sector": "Tech"},
              "VOO": {"score": 88.0, "sector": "ETF"}}
    payload = build_universe_na(
        screener, scored_map=scored,
        etf_scored=[{"ticker": "VOO", "score": 88.0, "price": 500.0,
                     "price_date": "2026-12-23", "sector": "ETF"},
                    {"ticker": "SPY", "score": 80.0, "price": 600.0,
                     "price_date": "2026-12-23", "sector": "ETF"}],
        known_etf_tickers={"VOO", "SPY"})
    by_t = {r["ticker"]: r for r in payload["names"]}
    for etf in ("VOO", "SPY"):
        assert by_t[etf]["scored_today"] is False
        assert by_t[etf]["score"] is None and by_t[etf]["band"] is None
        assert by_t[etf]["reason_code"] == "etf_facts_only"
        assert by_t[etf]["price"] is not None
    bands = payload["verdict_bands"]
    assert bands["counts"] == {"Investigate": 1, "Watch": 1, "Pass": 1}
    assert bands["scored_stocks"] == 3
    assert abs(sum(bands["shares_of_scored_pct"].values()) - 100.0) < 0.2
    assert "research priority, not a forecast" in \
        payload["methodology_note"]
    assert payload["stability_bar"]["pass_max_verdict_changes"] == 4
    assert payload["stability_bar"]["denominator_scored_stocks"] == 204


def test_yield_recalculation_no_magnitude_filter():
    # MU class: logged 5.0, DPS evidence proves true 0.05 (below any
    # >12 filter — must still be recalculated, not kept as 5%).
    v = recalculate_yield(5.0, 920.0, evidence_rate=0.46)
    assert v["status"] == "corrected" and v["yield_pct"] == 0.05
    # True high yield stays: logged 14.0 with matching rate evidence.
    v = recalculate_yield(14.0, 100.0, evidence_rate=14.0)
    assert v["status"] == "verified" and v["yield_pct"] == 14.0
    # Integer with no evidence: unverifiable at ANY magnitude.
    assert recalculate_yield(2.0, 100.0)["status"] == "unverifiable"
    assert recalculate_yield(24.0, 100.0)["status"] == "unverifiable"
    # Decimal form verifies without evidence.
    assert recalculate_yield(2.38, 100.0)["status"] == "verified"


def test_yield_audit_excludes_unverifiable_discloses_count():
    rows = [
        {"ticker": "AAA", "signal_date": "2026-07-01",
         "div_yield": 24.0, "entry_price": 100.0},
        {"ticker": "BBB", "signal_date": "2026-07-01",
         "div_yield": 2.38, "entry_price": 100.0},
        {"ticker": "CCC", "signal_date": "2026-06-01",
         "div_yield": 24.0, "entry_price": 100.0},
    ]
    ann, summary = audit_outcomes(rows, dps_evidence={})
    assert summary["audited"] == 2
    assert summary["unverifiable_excluded_from_grading"] == 1
    assert ann[0]["grading_excluded"] is True
    assert ann[1]["grading_excluded"] is False
    assert ann[2] is None  # before 2026-06-15, out of scope


def test_stability_bar():
    def payload(flips):
        names = [{"ticker": f"T{i}", "scored_today": True,
                  "band": "Watch"} for i in range(204)]
        for i in range(flips):
            names[i]["band"] = "Pass"
        return {"names": names}
    base = {"names": [{"ticker": f"T{i}", "scored_today": True,
                       "band": "Watch"} for i in range(204)]}
    assert compare(base, payload(4))["result"] == "PASS"
    fail = compare(base, payload(5))
    assert fail["result"] == "FAIL" and fail["denominator"] == 204
    assert STABILITY_BAR["pass_max_verdict_changes"] == 4
