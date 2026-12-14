#!/usr/bin/env python3
"""
InvestOS — TSX filings pipeline (Vett lookup depth §02, Canadian names)
======================================================================
SEDAR+ has no public bulk API and sits behind Radware bot protection;
its terms limit automated/bulk use (30-document batches, authorization
for live collection tooling). We do NOT scrape around that. Measured
2026-12-14 from the dev VM: every sedarplus.ca URL returns the Radware
loader page, no search/document content. This script re-probes each run
and records the block honestly in run_summary.json.

$0 route actually used, in order:
  Tier A — dual-listed SEC registrants: many scored TSX names also file
           with the SEC (10-K / 40-F MJDS). Their companyfacts are
           structured, sourced, and already the EDGAR wire's shape.
           Curated ticker map only — never blind symbol matching
           (X.TO is TMX Group, not US Steel).
  Tier B — issuer investor-relations PDFs: annual financial statements
           companies publish for investors. Dual-read extraction: two
           independent parses of the same document must agree, else
           the cell is null + flagged (Sabi filings pattern). Curated
           registry; grows name by name, top scores first.
  ETFs   — no issuer financials; status not_applicable_etf, fields null.
  Rest   — status not_found until a registry entry is verified. No
           invented coverage.

Output mirrors data/edgar/company_facts_summary.json exactly (same row
shape) so Vett renders US and TSX depth the same way:
  data/sedar/company_facts_summary.json
  data/sedar/run_summary.json   (per-ticker ok/not_found/parse_failed/
                                 blocked/not_applicable_etf)

Runs in GitHub Actions (SEC blocks the dev VM; issuer PDFs are polite
single fetches). pypdf is the only non-stdlib dependency, used only
for Tier B. New file — touches no scoring, rules, or brief writers.
"""

import argparse
import gzip
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

# SEC fair access: UA must declare organisation name + contact email in
# "Company Name AdminContact@example.com" form. The previous UA drew
# HTTP 403 from SEC (first run 2026-12-14: ticker map empty, 0/58 facts).
USER_AGENT = "Adejuwon Advisory john8ade@gmail.com"
SEC_FILES = "https://www.sec.gov/files"
SEC_DATA = "https://data.sec.gov"
SEDAR_PROBE_URL = "https://www.sedarplus.ca/"
REQUEST_DELAY_S = 0.5        # polite pacing, issuer sites + SEC
MAX_RETRIES = 3

# Tier A: TSX ticker -> SEC ticker, curated. Only names verified as SEC
# registrants (dual-listed / MJDS 40-F / 10-K filers). Entity name from
# companyfacts is recorded on every row so a wrong mapping is visible.
SEC_DUAL_LISTED = {
    "BN.TO": "BN", "BAM.TO": "BAM", "FTS.TO": "FTS", "AQN.TO": "AQN",
    "STN.TO": "STN", "TRP.TO": "TRP", "MG.TO": "MGA", "BCE.TO": "BCE",
    "GFL.TO": "GFL", "ENB.TO": "ENB", "ABX.TO": "GOLD", "AEM.TO": "AEM",
    "SU.TO": "SU", "WPM.TO": "WPM", "CNQ.TO": "CNQ", "TD.TO": "TD",
    "OTEX.TO": "OTEX", "MFC.TO": "MFC", "SLF.TO": "SLF", "LSPD.TO": "LSPD",
}

# Tier B: issuer IR annual-report / financial-statements PDFs.
# Each entry: documents newest-first; labels = per-field line labels as
# printed; scale = multiplier to whole currency units for statement
# figures (EPS/dividend are per-share, unscaled). A document typically
# carries 2 fiscal years; registry lists enough documents for 3.
# Verified reachable + parseable 2026-12-14: FTS.TO.
ISSUER_PDFS = {
    "FTS.TO": {
        "entity_name": "Fortis Inc.",
        "currency": "CAD",
        "scale": 1_000_000,          # statements in $ millions
        "documents": [
            {"title": "Fortis Q4 2024 PR/MD&A/FS (annual financial statements)",
             "filed": "2025-02-14",
             "url": "https://www.fortisinc.com/docs/default-source/"
                    "finance-regulatory-reports/annual-reports/"
                    "q4-2024---pr-mda-fs---final.pdf?sfvrsn=973c115d_15"},
        ],
        "labels": {
            "revenue": ["Revenue"],
            "net_income": ["Net earnings attributable to common equity shareholders",
                           "Common equity shareholders"],
            "eps_diluted": ["Diluted $", "Diluted"],
            "dividend_per_share_declared": ["Dividends paid per common share ($)",
                                            "Paid per common share ($)"],
        },
    },
}

ETF_SECTORS = {"ETF_CA", "TSX_BROAD", "CANADIAN_ENERGY", "CANADIAN_BANKS",
               "GOLD"}
KNOWN_ETFS = {"ZGD.TO", "CDZ.TO", "XRE.TO", "XIC.TO", "ZWC.TO", "XDIV.TO",
              "XBAL.TO", "ZDV.TO", "VFV.TO", "XCS.TO", "XEF.TO", "XEQT.TO",
              "XEG.TO", "ZEB.TO", "ZFL.TO", "CASH.TO", "XBB.TO", "ZAG.TO",
              "ZCS.TO", "ZLB.TO", "ZPR.TO"}


def utcnow_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def http_get(url, binary=False):
    last = None
    for attempt in range(MAX_RETRIES):
        try:
            req = urllib.request.Request(
                url, headers={"User-Agent": USER_AGENT,
                              "Accept": "*/*",
                              "Accept-Encoding": "gzip, deflate",
                              "Host": urllib.parse.urlparse(url).netloc})
            with urllib.request.urlopen(req, timeout=60) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.decompress(raw)
                status, ctype = resp.status, resp.headers.get("Content-Type", "")
            time.sleep(REQUEST_DELAY_S)
            return status, ctype, raw if binary else raw.decode("utf-8", "ignore")
        except Exception as e:                       # noqa: BLE001
            last = e
            if getattr(e, "code", None) == 404:
                raise
            time.sleep(1.0 * (2 ** attempt))
    raise RuntimeError(f"GET failed: {url} ({last})")


# ─────────────────────────────────────────────────────────────────────
# SEDAR+ probe — record the block, never circumvent it
# ─────────────────────────────────────────────────────────────────────
def probe_sedar():
    try:
        status, ctype, body = http_get(SEDAR_PROBE_URL)
        blocked = "Radware" in body or "Loader page" in body
        return {"url": SEDAR_PROBE_URL, "http_status": status,
                "content_type": ctype,
                "status": "blocked" if blocked else "reachable",
                "evidence": ("Radware bot-protection loader page; no "
                             "search/document content served"
                             if blocked else body[:200])}
    except Exception as e:                           # noqa: BLE001
        return {"url": SEDAR_PROBE_URL, "status": "blocked",
                "evidence": f"{type(e).__name__}: {e}"[:200]}


# ─────────────────────────────────────────────────────────────────────
# Tier A — EDGAR companyfacts for dual-listed names (40-F aware)
# ─────────────────────────────────────────────────────────────────────
# Preference order only breaks ties — recency picks the series, see
# summarise_facts. Candidate lists widened Dec 15, 2026 after live
# checks showed current series under concepts not listed here:
# BCE/SU/STN revenue (ifrs RevenueFromContractsWithCustomers; plain
# ifrs Revenue ended 2017–2019), IFRS per-share dividends, us-gaap
# ProfitLoss for dual-listed US filers.
FACT_FIELDS = [
    ("revenue", [("us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax"),
                 ("us-gaap", "RevenueFromContractWithCustomerIncludingAssessedTax"),
                 ("us-gaap", "Revenues"), ("us-gaap", "SalesRevenueNet"),
                 ("us-gaap", "RegulatedAndUnregulatedOperatingRevenue"),
                 ("ifrs-full", "Revenue"),
                 ("ifrs-full", "RevenueFromContractsWithCustomers")]),
    ("net_income", [("us-gaap", "NetIncomeLoss"),
                    ("us-gaap", "ProfitLoss"),
                    ("ifrs-full", "ProfitLoss")]),
    ("eps_diluted", [("us-gaap", "EarningsPerShareDiluted"),
                     ("ifrs-full", "DilutedEarningsLossPerShare")]),
    # Per-share concepts only. ifrs-full
    # DividendsPaidClassifiedAsFinancingActivities is TOTAL cash paid,
    # not per-share — removed Dec 15, 2026: under recency-based
    # concept picking it could outrank a per-share series and ship
    # totals labelled as per-share. No per-share series = honest null
    # (ABX/STN have none current in companyfacts; ABX's 2010 series
    # ships stale-flagged, STN null).
    ("dividend_per_share_declared",
     [("us-gaap", "CommonStockDividendsPerShareDeclared"),
      ("us-gaap", "CommonStockDividendsPerShareCashPaid"),
      ("ifrs-full", "DividendsRecognisedAsDistributionsToOwnersPerShare"),
      ("ifrs-full", "DividendsPaidOrdinarySharesPerShare")]),
]
ANNUAL_FORMS = ("10-K", "20-F", "40-F")


def _annual_points(points):
    by_end = {}
    for p in points:
        if p.get("fp") != "FY" or not str(p.get("form", "")).startswith(ANNUAL_FORMS):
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
        # Evaluate EVERY candidate concept/unit and pick the series
        # whose latest annual period_end is most recent (tie-break:
        # more year-values, then preference order, then CAD before
        # USD). First-match picking shipped stale series when an
        # issuer migrated concepts (e.g. ABX net income 2008–2010,
        # AEM revenue ending 2009 — Dec 14, 2026).
        options = []
        for pref, (ns, concept) in enumerate(candidates):
            units = facts.get(ns, {}).get(concept, {}).get("units", {})
            for unit, points in units.items():
                annual = _annual_points(points)
                if annual:
                    # CAD is the reporting currency for most TSX issuers.
                    unit_rank = {"CAD": 0, "USD": 1}.get(unit, 2)
                    options.append((annual[0]["end"], len(annual), -pref,
                                    -unit_rank, ns, concept, unit, annual))
        if not options:
            fields[field] = None
            continue
        _, _, _, _, ns, concept, unit, annual = max(
            options, key=lambda o: o[:4])
        latest_end = annual[0]["end"]
        # Staleness guard: a series ending >2 years before the entity's
        # latest filing year is flagged, never presented as current.
        stale = (latest_filing_year is not None
                 and latest_filing_year - int(latest_end[:4]) > 2)
        fields[field] = {
            "concept": f"{ns}:{concept}", "unit": unit, "stale": stale,
            "candidates_considered": [
                {"concept": f"{o[4]}:{o[5]}", "unit": o[6],
                 "latest_period_end": o[0], "year_count": o[1]}
                for o in sorted(options, key=lambda o: o[:4],
                                reverse=True)],
            "years": [{"period_end": p["end"], "value": p["val"],
                       "filed": p.get("filed"), "form": p.get("form"),
                       "accession": p.get("accn")} for p in annual[:3]],
        }
    return {"entity_name": facts_json.get("entityName"),
            "source_url": f"{SEC_DATA}/api/xbrl/companyfacts/CIK{cik:010d}.json",
            "latest_filing_year": latest_filing_year, "fields": fields}


# CIK overrides where the SEC ticker now belongs to another issuer.
# ABX.TO (Barrick Mining, CIK 756894) traded as GOLD on NYSE; GOLD now
# resolves to Gold.com, Inc. (CIK 1591588) — verified Dec 14, 2026.
SEC_CIK_OVERRIDES = {"ABX.TO": 756894}


def tier_a_row(ticker, sec_ticker, ticker_map):
    cik = SEC_CIK_OVERRIDES.get(ticker) or ticker_map.get(sec_ticker)
    if cik is None:
        return {"ticker": ticker, "status": "not_found",
                "reason": f"SEC ticker {sec_ticker} not in company_tickers.json",
                "fields": None}
    _, _, body = http_get(
        f"{SEC_DATA}/api/xbrl/companyfacts/CIK{cik:010d}.json")
    summary = summarise_facts(json.loads(body), cik)
    summary.update({"ticker": ticker, "cik": cik, "status": "ok",
                    "route": "sec_dual_listed", "sec_ticker": sec_ticker})
    if not any(summary["fields"].values()):
        summary["status"] = "parse_failed"
        summary["reason"] = "companyfacts present, no annual fields matched"
    return summary


# ─────────────────────────────────────────────────────────────────────
# Tier B — issuer PDF dual-read extraction
# ─────────────────────────────────────────────────────────────────────
_NUM = r"\(?\$?\s*([\d,]+(?:\.\d+)?)\)?"
_NUM_RE = re.compile(r"\(?\$?\s*(\d[\d,]*(?:\.\d+)?)\)?")


def _nums(s):
    return [float(n.replace(",", "")) for n in _NUM_RE.findall(s)]


def _label_values(text, label):
    """All number-rows following an exact printed label (parse A)."""
    out = []
    pat = re.compile(r"(?im)^\s*" + re.escape(label) +
                     r"(?![A-Za-z])[^\n]*?((?:\s+" + _NUM + r"){1,4})\s*$")
    for m in pat.finditer(text):
        nums = _nums(m.group(1))
        neg = m.group(1).strip().startswith("(")
        if neg and nums:
            nums[0] = -nums[0]
        out.append(nums)
    return out


def _label_values_loose(text, label):
    """Independent parse B: any line containing the label whose remainder
    is only numbers/punctuation (a table row, not prose)."""
    out = []
    for line in text.split("\n"):
        idx = line.lower().find(label.lower())
        if idx < 0:
            continue
        rest = line[idx + len(label):]
        if re.search(r"[A-Za-z]{3,}", rest):
            continue
        nums = _nums(rest)
        if nums:
            out.append(nums)
    return out


def dual_read_field(text, labels, scale):
    """Two independent parses must agree on the first (newest-year)
    value; disagreement or absence -> None (dash) with reason."""
    for label in labels:
        a = _label_values(text, label)
        b = _label_values_loose(text, label)
        if a and b:
            va = a[0]
            if va and any(vb and abs(va[0] - vb[0]) <=
                          max(0.01, abs(va[0]) * 0.001) for vb in b):
                return [v * scale for v in va], label
            return None, f"dual-read disagreement for '{label}': {va} vs {b[:3]}"
    return None, "label not found"


def extract_pdf_text(raw):
    try:
        from pypdf import PdfReader
    except ImportError:
        return None, "pypdf not installed"
    import io
    try:
        reader = PdfReader(io.BytesIO(raw))
        text = "\n".join((p.extract_text() or "") for p in reader.pages)
        return text.replace("\xa0", " "), None
    except Exception as e:                           # noqa: BLE001
        return None, f"pdf parse: {e}"[:200]


def tier_b_row(ticker, cfg, fetch=http_get):
    years_by_field = {f: {} for f in cfg["labels"]}
    flags = []
    for doc in cfg["documents"]:
        try:
            _, _, raw = fetch(doc["url"], binary=True)
        except Exception as e:                       # noqa: BLE001
            flags.append(f"{doc['title']}: fetch failed {e}"[:200])
            continue
        text, err = extract_pdf_text(raw)
        if text is None:
            flags.append(f"{doc['title']}: {err}")
            continue
        # Fiscal years named in the document header area.
        fy = sorted({int(y) for y in
                     re.findall(r"years? ended December 31, (20\d\d)", text)},
                    reverse=True)
        if not fy:
            flags.append(f"{doc['title']}: fiscal year not identified")
            continue
        for field, labels in cfg["labels"].items():
            scale = cfg["scale"] if field in ("revenue", "net_income") else 1
            values, note = dual_read_field(text, labels, scale)
            if values is None:
                flags.append(f"{field}: {note}")
                continue
            for i, v in enumerate(values[:2]):       # current + comparative
                year = fy[0] - i
                years_by_field[field].setdefault(year, {
                    "period_end": f"{year}-12-31", "value": v,
                    "filed": doc["filed"], "form": "Annual financial statements",
                    "accession": None, "document": doc["title"],
                    "source_url": doc["url"]})
    fields = {}
    for field, years in years_by_field.items():
        if not years:
            fields[field] = None
            continue
        top = [years[y] for y in sorted(years, reverse=True)[:3]]
        fields[field] = {"concept": f"issuer_pdf:{field}",
                         "unit": cfg["currency"] if field in
                         ("revenue", "net_income")
                         else f"{cfg['currency']}/shares",
                         "years": top}
    ok = any(fields.values())
    return {"ticker": ticker, "entity_name": cfg["entity_name"],
            "status": "ok" if ok else "parse_failed",
            "route": "issuer_pdf_dual_read",
            "source_url": cfg["documents"][0]["url"],
            "fields": fields, "flags": flags}


# ─────────────────────────────────────────────────────────────────────
def load_scored_tsx(path="universe_na.json"):
    with open(path) as f:
        data = json.load(f)
    rows = [r for r in data["names"]
            if r["ticker"].endswith(".TO") and r.get("score_public") is not None]
    return sorted(rows, key=lambda r: -r["score_public"])


def write_json(out_dir, name, payload):
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, name), "w") as f:
        json.dump(payload, f, indent=1)
        f.write("\n")


def run(universe, out_dir):
    fetched_at = utcnow_iso()
    sedar = probe_sedar()
    ticker_map, ticker_map_error = {}, None
    try:
        _, _, body = http_get(f"{SEC_FILES}/company_tickers.json")
        ticker_map = {v["ticker"]: v["cik_str"]
                      for v in json.loads(body).values()}
    except Exception as e:                           # noqa: BLE001
        # Never swallow: size + error land in run_summary so an empty
        # map can never again masquerade as 20 "not in map" names.
        ticker_map_error = str(e)[:300]
        print(f"  SEC ticker map unavailable: {e}", file=sys.stderr)
    print(f"  SEC ticker map: {len(ticker_map)} tickers"
          + (f" (error: {ticker_map_error})" if ticker_map_error else ""))

    rows, per_ticker = [], {}
    for u in universe:
        ticker = u["ticker"]
        try:
            if ticker in KNOWN_ETFS or u.get("sector") in ETF_SECTORS:
                row = {"ticker": ticker, "status": "not_applicable_etf",
                       "reason": "ETF — no issuer financial statements",
                       "fields": None}
            elif ticker in SEC_DUAL_LISTED:
                try:
                    row = tier_a_row(ticker, SEC_DUAL_LISTED[ticker],
                                     ticker_map)
                except Exception as e:               # noqa: BLE001
                    row = {"ticker": ticker, "status": "blocked",
                           "reason": f"Tier A failed: {e}"[:200],
                           "fields": None}
                if row["status"] != "ok" and ticker in ISSUER_PDFS:
                    # Tier A→B fallback: a verified issuer-PDF route
                    # must not sit unused behind a failed SEC route
                    # (FTS.TO, first run 2026-12-14).
                    tier_a_reason = row.get("reason", row["status"])
                    row = tier_b_row(ticker, ISSUER_PDFS[ticker])
                    row["tier_a_fallback_reason"] = tier_a_reason
            elif ticker in ISSUER_PDFS:
                row = tier_b_row(ticker, ISSUER_PDFS[ticker])
            else:
                row = {"ticker": ticker, "status": "not_found",
                       "reason": "no verified SEC listing or issuer-PDF "
                                 "registry entry yet (SEDAR+ blocked)",
                       "fields": None}
        except urllib.error.HTTPError as e:
            row = {"ticker": ticker,
                   "status": "not_found" if e.code == 404 else "blocked",
                   "reason": f"HTTP {e.code}", "fields": None}
        except Exception as e:                       # noqa: BLE001
            row = {"ticker": ticker, "status": "parse_failed",
                   "reason": str(e)[:200], "fields": None}
        rows.append(row)
        per_ticker[ticker] = {
            "status": row["status"], "route": row.get("route"),
            "fields_present": sum(1 for v in (row.get("fields") or {}).values()
                                  if v)}
        print(f"  {ticker}: {row['status']} "
              f"fields={per_ticker[ticker]['fields_present']}/4")

    envelope = {"fetched_at": fetched_at,
                "source": "TSX filings pipeline (SEC dual-listed + "
                          "issuer IR PDFs; SEDAR+ blocked — see run_summary)",
                "user_agent": USER_AGENT}
    write_json(out_dir, "company_facts_summary.json",
               {**envelope, "count": len(rows), "rows": rows})
    counts = {}
    for r in rows:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    summary = {**envelope, "universe_scored_tsx": len(rows),
               "status_counts": counts,
               "facts_with_any_field": sum(
                   1 for r in rows if r.get("fields")
                   and any(r["fields"].values())),
               "sec_ticker_map": {"size": len(ticker_map),
                                  "error": ticker_map_error},
               "sedar_probe": sedar, "per_ticker": per_ticker}
    write_json(out_dir, "run_summary.json", summary)
    print(f"\nDone: {counts}, {summary['facts_with_any_field']} rows with "
          f"data -> {out_dir}/")
    return summary


def main():
    ap = argparse.ArgumentParser(description="TSX filings pipeline")
    ap.add_argument("--universe", default="universe_na.json")
    ap.add_argument("--out", default="data/sedar")
    ap.add_argument("--tickers", help="comma list, overrides universe")
    args = ap.parse_args()
    if args.tickers:
        universe = [{"ticker": t.strip(), "score_public": 0}
                    for t in args.tickers.split(",")]
    else:
        universe = load_scored_tsx(args.universe)
    run(universe, args.out)


if __name__ == "__main__":
    main()
