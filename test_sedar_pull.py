#!/usr/bin/env python3
"""Offline tests for sedar_pull.py — plain asserts, pytest-compatible.
Run: python3 test_sedar_pull.py"""
import sedar_pull as sp

SAMPLE = """
Consolidated Statements of Earnings
For the years ended December 31, 2024 and 2023
Revenue 11,508 11,517
Common equity shareholders 1,606 1,506
Diluted $ 3.24 $ 3.10
Dividends paid per common share ($) 2.39 2.29 0.10
"""


def test_dual_read_agrees():
    vals, _ = sp.dual_read_field(SAMPLE, ["Revenue"], 1_000_000)
    assert vals == [11_508_000_000, 11_517_000_000], vals


def test_dual_read_disagreement_is_dash():
    text = "Revenue 100 90\nSome prose Revenue 999 888\n"
    # parse A takes first row; parse B candidates include prose-free rows
    # only, so the prose row cannot manufacture agreement/disagreement.
    vals, _ = sp.dual_read_field(text, ["Revenue"], 1)
    assert vals == [100, 90], vals
    vals, note = sp.dual_read_field("Revenue 100 90\n", ["Missing"], 1)
    assert vals is None and "not found" in note


def test_annual_points_accepts_40f_cad():
    pts = [{"fp": "FY", "form": "40-F", "start": "2024-01-01",
            "end": "2024-12-31", "val": 5, "filed": "2025-03-01",
            "accn": "x"}]
    assert len(sp._annual_points(pts)) == 1
    facts = {"entityName": "Test Co", "facts": {"ifrs-full": {
        "Revenue": {"units": {"CAD": pts}}}}}
    out = sp.summarise_facts(facts, 123)
    assert out["fields"]["revenue"]["unit"] == "CAD"
    assert out["fields"]["revenue"]["years"][0]["value"] == 5
    assert out["fields"]["net_income"] is None


def test_etf_and_unknown_statuses():
    import tempfile, json, os
    uni = [{"ticker": "XEQT.TO", "score_public": 30, "sector": "TSX_BROAD"},
           {"ticker": "DOL.TO", "score_public": 66, "sector": "CONSUMER"}]
    orig = sp.probe_sedar
    sp.probe_sedar = lambda: {"status": "blocked", "evidence": "fixture"}
    try:
        with tempfile.TemporaryDirectory() as d:
            summary = sp.run(uni, d)
            rows = json.load(open(os.path.join(
                d, "company_facts_summary.json")))["rows"]
    finally:
        sp.probe_sedar = orig
    assert rows[0]["status"] == "not_applicable_etf"
    assert rows[1]["status"] == "not_found" and rows[1]["fields"] is None
    assert summary["sedar_probe"]["status"] == "blocked"


def test_no_blind_symbol_matching():
    # X.TO (TMX) must never resolve via SEC ticker X (US Steel).
    assert "X.TO" not in sp.SEC_DUAL_LISTED
    assert "NA.TO" not in sp.SEC_DUAL_LISTED


def test_tier_a_failure_falls_back_to_tier_b():
    # First-run defect 2026-12-14: SEC ticker map 403'd, map silently
    # empty, FTS.TO's verified issuer-PDF route never attempted.
    import tempfile, json, os
    uni = [{"ticker": "FTS.TO", "score_public": 60, "sector": "UTILITIES"}]
    orig = (sp.probe_sedar, sp.http_get, sp.tier_b_row)
    sp.probe_sedar = lambda: {"status": "blocked", "evidence": "fixture"}

    def failing_get(url, binary=False):
        raise RuntimeError(f"GET failed: {url} (HTTP Error 403: Forbidden)")
    sp.http_get = failing_get
    sp.tier_b_row = lambda ticker, cfg: {
        "ticker": ticker, "status": "ok", "route": "issuer_pdf_dual_read",
        "fields": {"revenue": {"years": []}}}
    try:
        with tempfile.TemporaryDirectory() as d:
            summary = sp.run(uni, d)
            rows = json.load(open(os.path.join(
                d, "company_facts_summary.json")))["rows"]
    finally:
        sp.probe_sedar, sp.http_get, sp.tier_b_row = orig
    assert rows[0]["status"] == "ok"
    assert rows[0]["route"] == "issuer_pdf_dual_read"
    assert "not in company_tickers" in rows[0]["tier_a_fallback_reason"]
    # Map failure recorded, never swallowed.
    assert summary["sec_ticker_map"]["size"] == 0
    assert "403" in summary["sec_ticker_map"]["error"]


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            fn()
            print(f"PASS {name}")
    print("all tests passed")
