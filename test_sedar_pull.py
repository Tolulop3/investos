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


def _fy(end, val, filed, form="40-F"):
    return {"start": f"{end[:4]}-01-01", "end": end, "val": val,
            "filed": filed, "form": form, "fp": "FY", "accn": "x"}


def test_concept_pick_prefers_current_series_over_stale_first_match():
    # Dec 14, 2026 defect (ABX): first candidate concept's series ended
    # 2010 while a later candidate was current; first-match shipped it.
    facts = {"entityName": "Barrick-like Co", "facts": {
        "us-gaap": {"NetIncomeLoss": {"units": {"USD": [
            _fy("2010-12-31", 10, "2011-03-01"),
            _fy("2009-12-31", 9, "2010-03-01"),
            _fy("2008-12-31", 8, "2009-03-01"),
        ]}}},
        "ifrs-full": {"ProfitLoss": {"units": {"CAD": [
            _fy("2025-12-31", 50, "2026-02-15"),
            _fy("2024-12-31", 45, "2025-02-15"),
        ]}}},
    }}
    s = sp.summarise_facts(facts, 756894)
    ni = s["fields"]["net_income"]
    assert ni["concept"] == "ifrs-full:ProfitLoss", ni
    assert ni["unit"] == "CAD"
    assert ni["years"][0]["period_end"] == "2025-12-31"
    assert ni["stale"] is False
    assert s["latest_filing_year"] == 2026
    considered = {c["concept"]: c for c in ni["candidates_considered"]}
    assert considered["us-gaap:NetIncomeLoss"]["latest_period_end"] == \
        "2010-12-31"


def test_concept_pick_cad_wins_unit_tie_and_stale_guard():
    # Same concept, same latest end/year count in CAD and USD: CAD wins
    # (TSX reporting currency), as before the fix.
    pts_cad = [_fy("2025-12-31", 5, "2026-02-15")]
    pts_usd = [_fy("2025-12-31", 4, "2026-02-15")]
    facts = {"entityName": "Tie Co", "facts": {"ifrs-full": {
        "Revenue": {"units": {"USD": pts_usd, "CAD": pts_cad}}}}}
    rev = sp.summarise_facts(facts, 123)["fields"]["revenue"]
    assert rev["unit"] == "CAD" and rev["stale"] is False
    # Only a stale series + recent filings elsewhere: flagged stale.
    facts = {"entityName": "Stale Co", "facts": {
        "us-gaap": {
            "SalesRevenueNet": {"units": {"USD": [
                _fy("2009-12-31", 10, "2010-03-01", form="10-K")]}},
            "NetIncomeLoss": {"units": {"USD": [
                _fy("2025-12-31", 5, "2026-02-01", form="10-K")]}},
        }}}
    s = sp.summarise_facts(facts, 123)
    assert s["fields"]["revenue"]["stale"] is True
    assert s["fields"]["net_income"]["stale"] is False


def test_dividend_never_total_cash_paid():
    # ifrs-full DividendsPaidClassifiedAsFinancingActivities is total
    # cash, not per-share: it must not fill dividend_per_share_declared
    # even when it is the only/current dividend-ish series.
    facts = {"entityName": "Div Co", "facts": {"ifrs-full": {
        "DividendsPaidClassifiedAsFinancingActivities": {"units": {"CAD": [
            _fy("2025-12-31", 900_000_000, "2026-02-15")]}}}}}
    s = sp.summarise_facts(facts, 123)
    assert s["fields"]["dividend_per_share_declared"] is None


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            fn()
            print(f"PASS {name}")
    print("all tests passed")
