#!/usr/bin/env python3
"""Offline tests for edgar_pull.py — fixture data only, no network.
Run: python3 -m pytest test_edgar_pull.py -q   (or plain python3)."""
import json
import os
import sys
import tempfile
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import edgar_pull as ep

TODAY = date(2026, 12, 14)

SUBS_BLOCK = {
    "form": ["8-K", "8-K", "8-K/A", "4", "4", "10-K"],
    "filingDate": ["2026-10-30", "2026-07-31", "2025-05-02",
                   "2026-11-03", "2025-01-15", "2026-02-01"],
    "accessionNumber": ["0000320193-26-000001", "0000320193-26-000002",
                        "0000320193-25-000003", "0000320193-26-000004",
                        "0000320193-25-000005", "0000320193-26-000006"],
    "primaryDocument": ["aapl-20261030.htm", "aapl-20260731.htm",
                        "aapl-20250502.htm", "xslF345X05/wk-form4.xml",
                        "wk-form4-old.xml", "aapl-10k.htm"],
    "items": ["2.02,9.01", "7.01,9.01", "2.02", "", "", ""],
    "reportDate": ["2026-09-26", "2026-06-27", "2025-03-29",
                   "2026-11-01", "2025-01-13", "2025-09-27"],
    "acceptanceDateTime": ["2026-10-30T20:31:12.000Z", "2026-07-31T20:30:00.000Z",
                           "2025-05-02T20:30:00.000Z", "2026-11-03T23:01:00.000Z",
                           "2025-01-15T23:01:00.000Z", "2026-02-01T13:00:00.000Z"],
}

FORM4_XML = b"""<?xml version="1.0"?>
<ownershipDocument>
  <reportingOwner>
    <reportingOwnerId><rptOwnerCik>0001234567</rptOwnerCik>
    <rptOwnerName>DOE JANE</rptOwnerName></reportingOwnerId>
    <reportingOwnerRelationship><isOfficer>1</isOfficer>
    <officerTitle>Chief Financial Officer</officerTitle>
    </reportingOwnerRelationship>
  </reportingOwner>
  <nonDerivativeTable>
    <nonDerivativeTransaction>
      <transactionDate><value>2026-11-01</value></transactionDate>
      <transactionCoding><transactionCode>P</transactionCode></transactionCoding>
      <transactionAmounts>
        <transactionShares><value>1000</value></transactionShares>
        <transactionPricePerShare><value>271.50</value></transactionPricePerShare>
        <transactionAcquiredDisposedCode><value>A</value>
        </transactionAcquiredDisposedCode>
      </transactionAmounts>
    </nonDerivativeTransaction>
  </nonDerivativeTable>
</ownershipDocument>"""


def _fy(end, val, filed, form="10-K", fp="FY", start=None):
    y = int(end[:4])
    return {"start": start or f"{y-1}-10-01", "end": end, "val": val,
            "filed": filed, "form": form, "fp": fp, "accn": "0000320193-26-1"}


FACTS = {"entityName": "Apple Inc.", "facts": {"us-gaap": {
    "RevenueFromContractWithCustomerExcludingAssessedTax": {"units": {"USD": [
        _fy("2026-09-26", 400_000_000_000, "2026-10-30"),
        _fy("2025-09-27", 380_000_000_000, "2025-10-31"),
        _fy("2025-09-27", 381_000_000_000, "2026-01-15", form="10-K/A"),
        _fy("2024-09-28", 360_000_000_000, "2024-11-01"),
        _fy("2023-09-30", 340_000_000_000, "2023-11-03"),
        {"start": "2026-06-28", "end": "2026-09-26", "val": 1, "filed": "2026-10-30",
         "form": "10-Q", "fp": "Q4", "accn": "x"},  # quarterly — excluded
    ]}},
    "NetIncomeLoss": {"units": {"USD": [
        _fy("2026-09-26", 100_000_000_000, "2026-10-30")]}},
    "EarningsPerShareDiluted": {"units": {"USD/shares": [
        _fy("2026-09-26", 6.50, "2026-10-30")]}},
    # no dividend concept -> honest null
}}}


class FakeClient:
    """Serves fixture payloads by URL substring; counts fetches."""
    def __init__(self):
        self.fetches = 0
        self.cache_hits = 0

    def get(self, url, binary=False, cache_ttl_s=0):
        self.fetches += 1
        if "company_tickers" in url:
            return {"0": {"cik_str": 320193, "ticker": "AAPL", "title": "Apple Inc."},
                    "1": {"cik_str": 1067983, "ticker": "BRK-B", "title": "Berkshire"}}
        if "submissions" in url:
            return {"name": "Apple Inc.", "filings": {"recent": SUBS_BLOCK}}
        if "companyfacts" in url:
            return FACTS
        if url.endswith(".xml"):
            return FORM4_XML
        raise AssertionError(url)


def test_resolve_cik():
    tmap, err = ep.load_ticker_map(FakeClient())
    assert err is None and len(tmap) == 2
    assert ep.resolve_cik("AAPL", "US", tmap)["cik"] == 320193
    assert ep.resolve_cik("BRK.B", "US", tmap)["cik"] == 1067983  # dot -> dash
    tsx = ep.resolve_cik("SHOP.TO", "TSX", tmap)
    assert tsx["cik"] is None and tsx["status"] == "no_cik"
    miss = ep.resolve_cik("ZZZZ", "US", tmap)
    assert miss["cik"] is None and "not in SEC" in miss["reason"]


def test_earnings_events_filter_and_acceptance():
    rows = ep.filing_rows(SUBS_BLOCK)
    ev = ep.earnings_events("AAPL", 320193, rows, TODAY)
    assert len(ev) == 2                      # 7.01-only 8-K excluded
    assert ev[0]["filing_date"] == "2026-10-30"
    assert ev[0]["acceptance_datetime"] == "2026-10-30T20:31:12.000Z"
    assert ev[1]["form"] == "8-K/A"          # amendments kept
    assert ev[0]["url"].endswith("/320193/000032019326000001/aapl-20261030.htm")


def test_form4_window_parse_and_doc_prefix():
    rows = ep.filing_rows(SUBS_BLOCK)
    f4 = ep.form4_filings(FakeClient(), "AAPL", 320193, rows, TODAY)
    assert len(f4) == 1                      # Jan-2025 filing outside 370d
    assert f4[0]["primary_document"] == "wk-form4.xml"   # xsl prefix stripped
    p = f4[0]["parsed"]
    assert p["reporting_owner"] == "DOE JANE" and p["is_officer"]
    assert p["transactions"][0] == {"date": "2026-11-01", "code": "P",
                                    "acquired_disposed": "A",
                                    "shares": 1000.0, "price": 271.50}


def test_facts_summary_years_restatement_and_null():
    s = ep.summarise_facts(FACTS, 320193)
    rev = s["fields"]["revenue"]["years"]
    assert [y["period_end"] for y in rev] == ["2026-09-26", "2025-09-27",
                                              "2024-09-28"]   # last 3 FY only
    assert rev[1]["value"] == 381_000_000_000  # 10-K/A restatement wins
    assert s["fields"]["eps_diluted"]["years"][0]["value"] == 6.50
    assert s["fields"]["dividend_per_share_declared"] is None  # honest null


def test_run_end_to_end_fixture():
    universe = [{"ticker": "AAPL", "market": "US"},
                {"ticker": "RY.TO", "market": "TSX"}]
    with tempfile.TemporaryDirectory() as out:
        summary = ep.run(universe, FakeClient(), out, today=TODAY)
        assert summary["cik_resolved"] == 1 and summary["no_cik"] == 1
        assert summary["earnings_events_total"] == 2
        assert summary["form4_parsed_ok_total"] == 1
        assert summary["facts_with_any_field"] == 1
        for name in ("cik_map.json", "earnings_events.json",
                     "form4_filings.json", "company_facts_summary.json",
                     "run_summary.json"):
            payload = json.load(open(os.path.join(out, name)))
            assert payload["fetched_at"] and payload["source"]


class FailingMapClient(FakeClient):
    """Ticker-map fetch 403s; stale cache optionally present."""
    def __init__(self, cached=None):
        super().__init__()
        self._cached = cached

    def get(self, url, binary=False, cache_ttl_s=0):
        if "company_tickers" in url:
            raise RuntimeError("GET failed after 3 tries: HTTP 403")
        return super().get(url, binary=binary, cache_ttl_s=cache_ttl_s)

    def cached_bytes(self, url):
        return self._cached


def test_ticker_map_failure_non_fatal():
    # No cache: empty map + recorded error, run still writes outputs and
    # US names read "error", never a false "no_cik".
    universe = [{"ticker": "AAPL", "market": "US"},
                {"ticker": "RY.TO", "market": "TSX"}]
    with tempfile.TemporaryDirectory() as out:
        summary = ep.run(universe, FailingMapClient(), out, today=TODAY)
        assert summary["ticker_map_size"] == 0
        assert "403" in summary["ticker_map_error"]
        assert summary["per_ticker"]["AAPL"]["status"] == "error"
        assert summary["per_ticker"]["RY.TO"]["status"] == "no_cik"
        cik = json.load(open(os.path.join(out, "cik_map.json")))
        aapl = [r for r in cik["rows"] if r["ticker"] == "AAPL"][0]
        assert aapl["status"] == "error"
        assert "ticker map unavailable" in aapl["reason"]
    # Stale cache: map recovered, error still recorded with fallback note.
    cached = json.dumps({"0": {"cik_str": 320193, "ticker": "AAPL",
                               "title": "Apple Inc."}}).encode()
    tmap, err = ep.load_ticker_map(FailingMapClient(cached=cached))
    assert tmap["AAPL"]["cik"] == 320193
    assert "stale cached" in err


def _fy_dec(end, val, filed):
    return _fy(end, val, filed, start=f"{end[:4]}-01-01")


def test_concept_pick_prefers_current_series_over_stale_first_match():
    # Dec 14, 2026 defect: first candidate concept had a series ending
    # 2019 (issuer migrated concepts); a later candidate was current.
    # First-match picking shipped the stale series (LMT/MA/TJX/NEE).
    facts = {"entityName": "Stale First Co", "facts": {"us-gaap": {
        "RevenueFromContractWithCustomerExcludingAssessedTax": {"units": {"USD": [
            _fy_dec("2019-12-31", 10, "2020-02-01"),
            _fy_dec("2018-12-31", 9, "2019-02-01"),
            _fy_dec("2017-12-31", 8, "2018-02-01"),
            _fy_dec("2016-12-31", 7, "2017-02-01"),
        ]}},
        "Revenues": {"units": {"USD": [
            _fy_dec("2025-12-31", 50, "2026-02-01"),
            _fy_dec("2024-12-31", 45, "2025-02-01"),
        ]}},
        "NetIncomeLoss": {"units": {"USD": [
            _fy_dec("2025-12-31", 5, "2026-02-01")]}},
    }}}
    s = ep.summarise_facts(facts, 999)
    rev = s["fields"]["revenue"]
    assert rev["concept"] == "us-gaap:Revenues", rev
    assert rev["years"][0]["period_end"] == "2025-12-31"
    assert rev["stale"] is False
    assert s["latest_filing_year"] == 2026
    considered = {c["concept"]: c for c in rev["candidates_considered"]}
    assert considered[
        "us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax"
    ]["latest_period_end"] == "2019-12-31"
    assert s["fields"]["net_income"]["stale"] is False


def test_concept_pick_tie_break_more_years_then_preference():
    facts = {"entityName": "Tie Co", "facts": {"us-gaap": {
        "RevenueFromContractWithCustomerExcludingAssessedTax": {"units": {"USD": [
            _fy_dec("2025-12-31", 10, "2026-02-01")]}},
        "Revenues": {"units": {"USD": [
            _fy_dec("2025-12-31", 11, "2026-02-01"),
            _fy_dec("2024-12-31", 9, "2025-02-01"),
            _fy_dec("2023-12-31", 8, "2024-02-01")]}},
    }}}
    rev = ep.summarise_facts(facts, 999)["fields"]["revenue"]
    assert rev["concept"] == "us-gaap:Revenues"  # same latest end, more years
    # Equal latest end AND year count: preference order wins.
    facts["facts"]["us-gaap"]["Revenues"]["units"]["USD"] = [
        _fy_dec("2025-12-31", 11, "2026-02-01")]
    rev = ep.summarise_facts(facts, 999)["fields"]["revenue"]
    assert rev["concept"] == \
        "us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax"


def test_stale_guard_flags_series_ending_over_2y_before_latest_filing():
    # Only a stale revenue concept exists; entity still files (net
    # income filed 2026), so revenue must be flagged, not current.
    facts = {"entityName": "Stale Only Co", "facts": {"us-gaap": {
        "SalesRevenueNet": {"units": {"USD": [
            _fy_dec("2012-12-31", 10, "2013-02-01")]}},
        "NetIncomeLoss": {"units": {"USD": [
            _fy_dec("2025-12-31", 5, "2026-02-01")]}},
    }}}
    s = ep.summarise_facts(facts, 999)
    assert s["fields"]["revenue"]["stale"] is True
    assert s["fields"]["revenue"]["years"][0]["period_end"] == "2012-12-31"
    assert s["fields"]["net_income"]["stale"] is False
    # Boundary: ending exactly 2 years before latest filing year is
    # not stale; 3 years is.
    facts["facts"]["us-gaap"]["SalesRevenueNet"]["units"]["USD"] = [
        _fy_dec("2024-12-31", 10, "2025-02-01")]
    assert ep.summarise_facts(facts, 999)["fields"]["revenue"]["stale"] is False
    facts["facts"]["us-gaap"]["SalesRevenueNet"]["units"]["USD"] = [
        _fy_dec("2023-12-31", 10, "2024-02-01")]
    assert ep.summarise_facts(facts, 999)["fields"]["revenue"]["stale"] is True


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            fn()
            print(f"ok {name}")
    print("all edgar_pull tests passed")
