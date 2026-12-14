#!/usr/bin/env python3
"""
InvestOS — EDGAR live pull (runs in GitHub Actions; SEC blocks the dev VM)
==========================================================================
Wires the Dec 6 EDGAR foundation (edgar_foundation.py, offline-validated)
into a scheduled Actions job. For every SCORED name in universe_na.json:

  - CIK mapping            -> data/edgar/cik_map.json
       (TSX names recorded as no_cik — EDGAR is US filers only)
  - 8-K / 8-K/A Item 2.02  -> data/edgar/earnings_events.json
       earnings-announcement events with acceptance datetime
       (the actuals anchor for Phase 0 logged-vs-actual spot-checks
        and the later PEAD pre-registration)
  - Form 4 filings         -> data/edgar/form4_filings.json
       last 370 days listed; newest 10 per ticker parsed
       (insider, code, shares, price — raw material for the
        insider-cluster test; no cluster logic here)
  - Company-facts summary  -> data/edgar/company_facts_summary.json
       revenue / net income / EPS diluted / dividend per share,
       last 3 fiscal years where filed (Vett lookup depth §02)
  - Run summary            -> data/edgar/run_summary.json

Honesty rules: every value carries its source URL and filed date;
missing data is an explicit null with a reason, never invented;
per-ticker failures are recorded and never abort the run.

SEC fair access: descriptive User-Agent with contact, 0.15s pacing
(≈6.7 req/s, limit is 10), retries with backoff, company_tickers.json
cached on disk for 24h (actions/cache carries it between runs).

Stdlib only. New file — touches no scoring, rules, or brief writers.

Usage:
  python3 edgar_pull.py                 # full scored universe
  python3 edgar_pull.py --tickers AAPL,MSFT --out /tmp/edgar_test
"""

import argparse
import gzip
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone

# SEC fair access: UA must declare organisation name + contact email in
# "Company Name AdminContact@example.com" form. The previous UA
# ("InvestOS research tolulop3@users.noreply.github.com") drew HTTP 403
# on every SEC request from Actions (run #1, 2026-12-14).
USER_AGENT = "Adejuwon Advisory john8ade@gmail.com"
SEC_FILES = "https://www.sec.gov/files"
SEC_DATA = "https://data.sec.gov"
SEC_ARCHIVES = "https://www.sec.gov/Archives/edgar/data"

REQUEST_DELAY_S = 0.15      # ≤ ~6.7 req/s — EDGAR max is 10 req/s
MAX_RETRIES = 3
TICKER_MAP_TTL_S = 24 * 3600
FORM4_WINDOW_DAYS = 370
FORM4_PARSE_MAX = 10
EARNINGS_WINDOW_DAYS = 3 * 366


def utcnow_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ─────────────────────────────────────────────────────────────────────────
# HTTP with pacing, retry, and a 24h cache for company_tickers.json only
# (submissions/companyfacts must be fresh every run).
# ─────────────────────────────────────────────────────────────────────────
class EdgarClient:
    def __init__(self, cache_dir=".edgar_cache", delay=REQUEST_DELAY_S):
        self.cache_dir = cache_dir
        self.delay = delay
        self.fetches = 0
        self.cache_hits = 0
        os.makedirs(cache_dir, exist_ok=True)

    def _cache_path(self, url):
        key = hashlib.sha256(url.encode("utf-8")).hexdigest()[:24]
        return os.path.join(self.cache_dir, f"{key}_{url.rstrip('/').split('/')[-1]}")

    def cached_bytes(self, url):
        """Stale cache contents for url, or None. Used as a fallback when
        a live fetch fails — a day-old ticker map beats a dead run."""
        path = self._cache_path(url)
        if os.path.exists(path):
            with open(path, "rb") as f:
                return f.read()
        return None

    def get(self, url, binary=False, cache_ttl_s=0):
        if cache_ttl_s:
            path = self._cache_path(url)
            if os.path.exists(path) and \
                    time.time() - os.path.getmtime(path) < cache_ttl_s:
                self.cache_hits += 1
                with open(path, "rb") as f:
                    raw = f.read()
                return raw if binary else json.loads(raw.decode("utf-8"))
        last_err = None
        for attempt in range(MAX_RETRIES):
            try:
                req = urllib.request.Request(
                    url, headers={"User-Agent": USER_AGENT,
                                  "Accept-Encoding": "gzip, deflate",
                                  "Accept": "application/json",
                                  "Host": urllib.parse.urlparse(url).netloc})
                with urllib.request.urlopen(req, timeout=30) as resp:
                    raw = resp.read()
                    if resp.headers.get("Content-Encoding") == "gzip":
                        raw = gzip.decompress(raw)
                self.fetches += 1
                if cache_ttl_s:
                    with open(self._cache_path(url), "wb") as f:
                        f.write(raw)
                time.sleep(self.delay)
                return raw if binary else json.loads(raw.decode("utf-8"))
            except (urllib.error.HTTPError, urllib.error.URLError,
                    TimeoutError, ValueError) as e:
                last_err = e
                if getattr(e, "code", None) == 404:
                    raise
                time.sleep(1.0 * (2 ** attempt))
        raise RuntimeError(f"GET failed after {MAX_RETRIES} tries: {url} ({last_err})")


# ─────────────────────────────────────────────────────────────────────────
# Universe + CIK mapping
# ─────────────────────────────────────────────────────────────────────────
def load_scored_universe(path="universe_na.json"):
    """Scored names from the published universe file: [{ticker, market}]."""
    with open(path) as f:
        data = json.load(f)
    return [{"ticker": n["ticker"], "market": n.get("market")}
            for n in data.get("names", []) if n.get("scored_today")]


def load_ticker_map(client):
    """Returns (ticker_map, error_or_None). Never raises: on fetch failure
    fall back to a stale cached map if one exists; if none, return an
    empty map with the error so the run records it in run_summary and
    still writes its outputs instead of crashing with no evidence."""
    url = f"{SEC_FILES}/company_tickers.json"
    error = None
    try:
        data = client.get(url, cache_ttl_s=TICKER_MAP_TTL_S)
    except Exception as e:                           # noqa: BLE001
        error = str(e)[:300]
        raw = client.cached_bytes(url)
        if raw is None:
            return {}, error
        try:
            data = json.loads(raw.decode("utf-8"))
        except Exception:                            # noqa: BLE001
            return {}, error
        error = f"{error} (fell back to stale cached ticker map)"
    out = {}
    rows = data.values() if isinstance(data, dict) else data
    for row in rows:
        out[row["ticker"].upper()] = {"cik": int(row["cik_str"]),
                                      "name": row.get("title", "")}
    return out, error


def resolve_cik(ticker, market, tmap):
    """TSX names have no EDGAR CIK by construction; US names resolve via
    the SEC ticker map (BRK.B-style dots are dashes on EDGAR)."""
    if market == "TSX" or ticker.upper().endswith(".TO"):
        return {"ticker": ticker, "market": market, "cik": None,
                "status": "no_cik", "reason": "TSX listing — not an EDGAR filer"}
    hit = tmap.get(ticker.upper()) or tmap.get(ticker.upper().replace(".", "-"))
    if not hit:
        return {"ticker": ticker, "market": market, "cik": None,
                "status": "no_cik", "reason": "ticker not in SEC company_tickers.json"}
    return {"ticker": ticker, "market": market, "cik": hit["cik"],
            "name": hit["name"], "status": "resolved"}


def submissions_url(cik):
    return f"{SEC_DATA}/submissions/CIK{cik:010d}.json"


def companyfacts_url(cik):
    return f"{SEC_DATA}/api/xbrl/companyfacts/CIK{cik:010d}.json"


# ─────────────────────────────────────────────────────────────────────────
# Filings (recent block only in v1 — bounded; ~1–3 years for most filers)
# ─────────────────────────────────────────────────────────────────────────
def filing_rows(block):
    n = len(block.get("form", []))
    def col(name):
        v = block.get(name) or []
        return v + [""] * (n - len(v))
    forms, dates, accs = col("form"), col("filingDate"), col("accessionNumber")
    docs, items, reports = col("primaryDocument"), col("items"), col("reportDate")
    accepted = col("acceptanceDateTime")
    return [{"form": forms[i], "filing_date": dates[i], "accession": accs[i],
             "primary_document": docs[i], "items": items[i],
             "report_date": reports[i], "acceptance_datetime": accepted[i] or None}
            for i in range(n)]


def _within(date_str, days, today):
    try:
        d = datetime.strptime(date_str, "%Y-%m-%d").date()
    except (ValueError, TypeError):
        return False
    return today - timedelta(days=days) <= d <= today + timedelta(days=1)


def earnings_events(ticker, cik, rows, today):
    out = []
    for r in rows:
        if r["form"] not in ("8-K", "8-K/A"):
            continue
        items = [s.strip() for s in (r["items"] or "").split(",") if s.strip()]
        if "2.02" not in items:
            continue
        if not _within(r["filing_date"], EARNINGS_WINDOW_DAYS, today):
            continue
        acc = r["accession"].replace("-", "")
        out.append({
            "ticker": ticker, "cik": cik, "form": r["form"],
            "filing_date": r["filing_date"],
            "acceptance_datetime": r["acceptance_datetime"],
            "period_of_report": r["report_date"] or None,
            "items": items, "accession": r["accession"],
            "url": f"{SEC_ARCHIVES}/{cik}/{acc}/{r['primary_document']}",
        })
    out.sort(key=lambda e: e["filing_date"], reverse=True)
    return out


def _text(node, path):
    el = node.find(path) if node is not None else None
    return el.text.strip() if el is not None and el.text else None


def _num(s):
    try:
        return float(s) if s is not None else None
    except ValueError:
        return None


def parse_form4_xml(raw):
    root = ET.fromstring(raw)
    if root.tag != "ownershipDocument":
        raise ValueError(f"unexpected root element: {root.tag}")
    owner = root.find("reportingOwner/reportingOwnerId")
    rel = root.find("reportingOwner/reportingOwnerRelationship")
    txs = []
    for tx in root.findall("nonDerivativeTable/nonDerivativeTransaction"):
        txs.append({
            "date": _text(tx, "transactionDate/value"),
            "code": _text(tx, "transactionCoding/transactionCode"),
            "acquired_disposed": _text(
                tx, "transactionAmounts/transactionAcquiredDisposedCode/value"),
            "shares": _num(_text(tx, "transactionAmounts/transactionShares/value")),
            "price": _num(_text(
                tx, "transactionAmounts/transactionPricePerShare/value")),
        })
    return {
        "reporting_owner": _text(owner, "rptOwnerName"),
        "owner_cik": _text(owner, "rptOwnerCik"),
        "is_officer": _text(rel, "isOfficer") in ("1", "true"),
        "is_director": _text(rel, "isDirector") in ("1", "true"),
        "officer_title": _text(rel, "officerTitle"),
        "transactions": txs,
        "transaction_codes": sorted({t["code"] for t in txs if t["code"]}),
    }


def form4_filings(client, ticker, cik, rows, today, max_parse=FORM4_PARSE_MAX):
    out = []
    for r in rows:
        if r["form"] != "4" or not _within(r["filing_date"], FORM4_WINDOW_DAYS, today):
            continue
        doc = r["primary_document"].split("/")[-1]  # strip xslF345X05/ prefix
        acc = r["accession"].replace("-", "")
        out.append({
            "ticker": ticker, "cik": cik, "filing_date": r["filing_date"],
            "acceptance_datetime": r["acceptance_datetime"],
            "period_of_report": r["report_date"] or None,
            "accession": r["accession"], "primary_document": doc,
            "url": f"{SEC_ARCHIVES}/{cik}/{acc}/{doc}", "parsed": None,
        })
    out.sort(key=lambda e: e["filing_date"], reverse=True)
    for entry in out[:max_parse]:
        try:
            entry["parsed"] = parse_form4_xml(client.get(entry["url"], binary=True))
        except Exception as e:
            entry["parsed"] = {"parse_error": str(e)[:120]}
    return out


# ─────────────────────────────────────────────────────────────────────────
# Company-facts summary — last 3 fiscal years, sourced + dated per value
# ─────────────────────────────────────────────────────────────────────────
# (output field, [(namespace, concept, unit), ...] in preference order;
# preference only breaks ties — recency picks the series, see
# summarise_facts). Candidate lists widened Dec 15, 2026 after live
# checks showed current series under concepts not listed here:
# TJX/NEE revenue (IncludingAssessedTax / regulated operating
# revenue), MA net income (us-gaap ProfitLoss), IFRS filers'
# RevenueFromContractsWithCustomers and per-share dividends.
FACT_FIELDS = [
    ("revenue", [("us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax", "USD"),
                 ("us-gaap", "RevenueFromContractWithCustomerIncludingAssessedTax", "USD"),
                 ("us-gaap", "Revenues", "USD"),
                 ("us-gaap", "SalesRevenueNet", "USD"),
                 ("us-gaap", "RegulatedAndUnregulatedOperatingRevenue", "USD"),
                 ("ifrs-full", "Revenue", "USD"),
                 ("ifrs-full", "RevenueFromContractsWithCustomers", "USD")]),
    ("net_income", [("us-gaap", "NetIncomeLoss", "USD"),
                    ("us-gaap", "ProfitLoss", "USD"),
                    ("ifrs-full", "ProfitLoss", "USD")]),
    ("eps_diluted", [("us-gaap", "EarningsPerShareDiluted", "USD/shares"),
                     ("ifrs-full", "DilutedEarningsLossPerShare", "USD/shares")]),
    ("dividend_per_share_declared",
     [("us-gaap", "CommonStockDividendsPerShareDeclared", "USD/shares"),
      ("us-gaap", "CommonStockDividendsPerShareCashPaid", "USD/shares"),
      ("ifrs-full", "DividendsRecognisedAsDistributionsToOwnersPerShare", "USD/shares"),
      ("ifrs-full", "DividendsPaidOrdinarySharesPerShare", "USD/shares")]),
]


def _annual_points(points):
    """Fiscal-year duration points (10-K / 20-F, fp=FY, ~300–400 day span),
    deduped by period end keeping the latest filed (restatements win)."""
    by_end = {}
    for p in points:
        if p.get("fp") != "FY" or not str(p.get("form", "")).startswith(("10-K", "20-F")):
            continue
        try:
            start = datetime.strptime(p["start"], "%Y-%m-%d").date()
            end = datetime.strptime(p["end"], "%Y-%m-%d").date()
        except (KeyError, ValueError, TypeError):
            continue
        if not 300 <= (end - start).days <= 400:
            continue
        if end not in by_end or p.get("filed", "") > by_end[end].get("filed", ""):
            by_end[end] = p
    return [by_end[e] for e in sorted(by_end, reverse=True)]


def _latest_filing_year(facts):
    """Most recent `filed` year anywhere in the entity's companyfacts —
    the reference point for the staleness guard."""
    latest = None
    for namespace in facts.values():
        if not isinstance(namespace, dict):
            continue
        for concept in namespace.values():
            if not isinstance(concept, dict):
                continue
            for points in concept.get("units", {}).values():
                for p in points:
                    filed = str(p.get("filed") or "")
                    if len(filed) >= 4 and filed[:4].isdigit():
                        year = int(filed[:4])
                        if latest is None or year > latest:
                            latest = year
    return latest


def summarise_facts(facts_json, cik):
    facts = facts_json.get("facts", {})
    latest_filing_year = _latest_filing_year(facts)
    fields = {}
    for field, candidates in FACT_FIELDS:
        # Evaluate EVERY candidate concept and pick the series whose
        # latest annual period_end is most recent (tie-break: more
        # year-values, then preference order). First-match picking
        # shipped stale series when an issuer migrated concepts
        # (e.g. LMT revenue ending 2019, NEE 2012 — Dec 14, 2026).
        options = []
        for pref, (ns, concept, unit) in enumerate(candidates):
            points = (facts.get(ns, {}).get(concept, {})
                      .get("units", {}).get(unit, []))
            annual = _annual_points(points)
            if annual:
                options.append((annual[0]["end"], len(annual), -pref,
                                ns, concept, unit, annual))
        if not options:
            fields[field] = None
            continue
        _, _, _, ns, concept, unit, annual = max(
            options, key=lambda o: o[:3])
        latest_end = annual[0]["end"]
        # Staleness guard: a series ending >2 years before the entity's
        # latest filing year is flagged, never presented as current.
        stale = (latest_filing_year is not None
                 and latest_filing_year - int(latest_end[:4]) > 2)
        fields[field] = {
            "concept": f"{ns}:{concept}", "unit": unit, "stale": stale,
            "candidates_considered": [
                {"concept": f"{o[3]}:{o[4]}", "unit": o[5],
                 "latest_period_end": o[0], "year_count": o[1]}
                for o in sorted(options, key=lambda o: o[:3],
                                reverse=True)],
            "years": [{"period_end": p["end"], "value": p["val"],
                       "filed": p.get("filed"), "form": p.get("form"),
                       "accession": p.get("accn")} for p in annual[:3]],
        }
    return {"entity_name": facts_json.get("entityName"),
            "source_url": companyfacts_url(cik),
            "latest_filing_year": latest_filing_year, "fields": fields}


# ─────────────────────────────────────────────────────────────────────────
# Main pull
# ─────────────────────────────────────────────────────────────────────────
def write_json(out_dir, name, payload):
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, name), "w") as f:
        json.dump(payload, f, indent=1)
        f.write("\n")


def run(universe, client, out_dir, today=None):
    today = today or datetime.now(timezone.utc).date()
    fetched_at = utcnow_iso()
    tmap, ticker_map_error = load_ticker_map(client)
    cik_rows = [resolve_cik(u["ticker"], u["market"], tmap) for u in universe]
    if ticker_map_error and not tmap:
        # Map fetch failed with no cache: US names are "error", not
        # "no_cik" — the record must not claim they aren't SEC filers.
        for row in cik_rows:
            if row["status"] == "no_cik" and \
                    "not in SEC company_tickers" in row.get("reason", ""):
                row["status"] = "error"
                row["reason"] = f"ticker map unavailable: {ticker_map_error}"

    all_earnings, all_form4, facts_rows, per_ticker = [], [], [], {}
    for row in cik_rows:
        ticker, cik = row["ticker"], row["cik"]
        if cik is None:
            per_ticker[ticker] = {"status": row["status"]}
            continue
        entry = {"cik": cik, "status": "ok"}
        try:
            subs = client.get(submissions_url(cik))
            rows = filing_rows(subs.get("filings", {}).get("recent", {}))
            ev = earnings_events(ticker, cik, rows, today)
            f4 = form4_filings(client, ticker, cik, rows, today)
            all_earnings.extend(ev)
            all_form4.extend(f4)
            entry.update({"filings_recent_block": len(rows),
                          "earnings_events": len(ev),
                          "form4_listed": len(f4),
                          "form4_parsed_ok": sum(
                              1 for e in f4 if e["parsed"]
                              and "parse_error" not in e["parsed"])})
        except Exception as e:
            entry.update({"status": "error", "submissions_error": str(e)[:200]})
        try:
            summary = summarise_facts(client.get(companyfacts_url(cik)), cik)
            summary.update({"ticker": ticker, "cik": cik, "status": "ok"})
            entry["facts_fields_present"] = sum(
                1 for v in summary["fields"].values() if v)
        except urllib.error.HTTPError as e:
            summary = {"ticker": ticker, "cik": cik, "status": "not_found"
                       if e.code == 404 else "error",
                       "reason": f"companyfacts HTTP {e.code}",
                       "source_url": companyfacts_url(cik), "fields": None}
            entry["facts_fields_present"] = 0
        except Exception as e:
            summary = {"ticker": ticker, "cik": cik, "status": "error",
                       "reason": str(e)[:200],
                       "source_url": companyfacts_url(cik), "fields": None}
            entry["facts_fields_present"] = 0
        facts_rows.append(summary)
        per_ticker[ticker] = entry
        print(f"  {ticker}: {entry['status']} "
              f"earnings={entry.get('earnings_events', '-')} "
              f"form4={entry.get('form4_listed', '-')} "
              f"facts={entry.get('facts_fields_present', '-')}/4")

    resolved = [r for r in cik_rows if r["cik"] is not None]
    ok = [t for t, e in per_ticker.items() if e["status"] == "ok"]
    envelope = {"fetched_at": fetched_at, "source": "SEC EDGAR (data.sec.gov)",
                "user_agent": USER_AGENT}
    write_json(out_dir, "cik_map.json", {**envelope,
        "source_url": f"{SEC_FILES}/company_tickers.json",
        "universe_scored": len(cik_rows), "resolved": len(resolved),
        "no_cik": len(cik_rows) - len(resolved), "rows": cik_rows})
    write_json(out_dir, "earnings_events.json", {**envelope,
        "window_days": EARNINGS_WINDOW_DAYS, "count": len(all_earnings),
        "rows": all_earnings})
    write_json(out_dir, "form4_filings.json", {**envelope,
        "window_days": FORM4_WINDOW_DAYS, "parse_max_per_ticker": FORM4_PARSE_MAX,
        "count": len(all_form4), "rows": all_form4})
    write_json(out_dir, "company_facts_summary.json", {**envelope,
        "count": len(facts_rows), "rows": facts_rows})
    summary = {**envelope,
        "universe_scored": len(cik_rows),
        "cik_resolved": len(resolved),
        "no_cik": len(cik_rows) - len(resolved),
        "tickers_ok": len(ok),
        "tickers_error": len(resolved) - len(ok),
        "earnings_events_total": len(all_earnings),
        "form4_listed_total": len(all_form4),
        "form4_parsed_ok_total": sum(e.get("form4_parsed_ok", 0)
                                     for e in per_ticker.values()),
        "facts_rows": len(facts_rows),
        "facts_with_any_field": sum(1 for r in facts_rows
                                    if r.get("fields") and
                                    any(r["fields"].values())),
        "ticker_map_size": len(tmap),
        "ticker_map_error": ticker_map_error,
        "http_fetches": client.fetches, "cache_hits": client.cache_hits,
        "per_ticker": per_ticker}
    write_json(out_dir, "run_summary.json", summary)
    print(f"\nDone: {len(resolved)}/{len(cik_rows)} CIKs resolved, "
          f"{len(all_earnings)} earnings events, {len(all_form4)} Form 4 listed "
          f"({summary['form4_parsed_ok_total']} parsed), "
          f"{summary['facts_with_any_field']} facts rows with data, "
          f"{client.fetches} fetches -> {out_dir}/")
    return summary


def main():
    ap = argparse.ArgumentParser(description="InvestOS EDGAR live pull")
    ap.add_argument("--universe", default="universe_na.json")
    ap.add_argument("--tickers", help="comma list override (market assumed US)")
    ap.add_argument("--out", default="data/edgar")
    ap.add_argument("--cache", default=".edgar_cache")
    args = ap.parse_args()
    if args.tickers:
        universe = [{"ticker": t.strip().upper(), "market": "US"}
                    for t in args.tickers.split(",") if t.strip()]
    else:
        universe = load_scored_universe(args.universe)
    client = EdgarClient(args.cache)
    summary = run(universe, client, args.out)
    # Fail the job only if nothing resolved — partial data with recorded
    # errors still commits, so the record shows exactly what broke.
    return 0 if summary["tickers_ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
