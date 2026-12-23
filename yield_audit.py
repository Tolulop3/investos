"""
Yield audit — recalculate every logged div_yield from 2026-06-15.

Locked shape (Tolulope, 2026-12-23): "recalculate each logged yield
from June 15 2026; exclude unverifiable picks from grading, disclose
count. Do NOT filter yield>12%."

The pre-divfix screener read Yahoo's percent-form dividendYield with
``raw > 0.30 ? raw : raw * 100`` (cap 30), so a true 0.24% yield was
logged as 24.0 and fed the v4.2 >3%/>5% score bonus. Inverting that
transform per logged row gives two candidates for the true yield:

  true-branch:  logged          (raw percent was > 0.30)
  false-branch: logged / 100    (raw percent was <= 0.30, scaled x100)

Magnitude alone cannot separate them (a logged 5.0 is MU's false
0.05% and also a plausible true 5.0%), which is why a yield>12%
filter is forbidden. Each row is recalculated against dividend-rate
evidence instead:

  1. EDGAR/SEDAR dividend-per-share-declared (data/edgar|sedar
     company_facts_summary.json): annual DPS whose period ended
     before the signal date. Candidates differ 100x, so annual-DPS
     vs trailing-rate drift cannot flip the decision; a candidate
     must land within a factor of 2.5 of the evidence rate.
  2. Internal evidence: the same ticker's decimal (non-integer)
     logged yields are true-branch form (Yahoo percent carries two
     decimals, so the false branch logs integers); their implied
     dividend rate (yield x entry price) is the evidence rate.
  3. Form alone: a decimal logged yield with no rate evidence is
     true-branch. An integer logged yield with no rate evidence is
     ambiguous 100x either way -> UNVERIFIABLE.
  4. Logged 0: verified zero unless rate evidence says the name
     paid a dividend, in which case the yield is recalculated from
     the evidence rate (missing-yield correction).

Daily-verdict ruling (Tolulope, 2026-12-23 evening): the public
headline record keeps EVERY pick; the cleaned read (unverifiable
picks set aside, count + reason + their own stats) publishes second,
never instead. Unverifiable picks stay out of ml_retrainer training
rows, and corrected picks train on the recalculated yield, not the
logged false one. Rows before 2026-06-15 and rows with no div_yield
field are outside this audit's scope and grade as before.
"""

import json
import math
import os
from collections import Counter

AUDIT_START_DATE = "2026-06-15"
_EVIDENCE_FILES = (
    os.path.join("data", "edgar", "company_facts_summary.json"),
    os.path.join("data", "sedar", "company_facts_summary.json"),
)
# Candidates are 100x apart; annual declared DPS vs the trailing
# rate Yahoo used can drift with dividend raises/cuts, never 100x.
_EVIDENCE_FACTOR = 2.5


def _is_num(v):
    return isinstance(v, (int, float)) and math.isfinite(v)


def load_dps_evidence(paths=_EVIDENCE_FILES):
    """{ticker: [(period_end, annual_dps), ...]} from EDGAR/SEDAR facts."""
    evidence = {}
    for path in paths:
        try:
            with open(path) as f:
                rows = json.load(f).get("rows", [])
        except Exception:
            continue
        for row in rows or []:
            ticker = row.get("ticker")
            field = (row.get("fields") or {}).get(
                "dividend_per_share_declared")
            if not ticker or not field:
                continue
            years = [(y.get("period_end"), y.get("value"))
                     for y in field.get("years", []) or []
                     if y.get("period_end") and _is_num(y.get("value"))
                     and y["value"] > 0]
            if years:
                evidence.setdefault(ticker, []).extend(years)
    for ticker in evidence:
        evidence[ticker] = sorted(set(evidence[ticker]))
    return evidence


def _dps_rate(evidence, ticker, signal_date):
    """Most recent annual DPS whose period ended before the signal."""
    best = None
    for period_end, value in (evidence or {}).get(ticker, []):
        if period_end < (signal_date or "9999"):
            best = value
    return best


def _internal_rates(rows):
    """Median implied dividend rate per ticker from decimal yields.

    Decimal logged yields are true-branch form, so yield% x entry
    price recovers the dividend rate the screener saw. Integer
    yields are the ambiguous ones and never contribute evidence.
    """
    rates = {}
    for r in rows:
        y = r.get("div_yield")
        price = r.get("entry_price")
        if not _is_num(y) or y <= 0 or y == int(y):
            continue
        if not _is_num(price) or price <= 0:
            continue
        rates.setdefault(r.get("ticker"), []).append(y / 100.0 * price)
    out = {}
    for ticker, vals in rates.items():
        vals = sorted(vals)
        out[ticker] = vals[len(vals) // 2]
    return out


def recalculate_yield(logged, entry_price, evidence_rate=None):
    """Recalculate one logged yield. Returns a verdict dict:

    {status: verified|corrected|unverifiable, yield_pct, basis}
    ``yield_pct`` is the recalculated true yield in percent, or
    None when unverifiable.
    """
    if not _is_num(logged) or logged < 0:
        return {"status": "unverifiable", "yield_pct": None,
                "basis": "logged yield missing or invalid"}
    if logged == 0:
        if evidence_rate and _is_num(entry_price) and entry_price > 0:
            return {"status": "corrected",
                    "yield_pct": round(evidence_rate / entry_price * 100, 2),
                    "basis": "logged 0 but dividend-rate evidence "
                             "shows a payer; recalculated rate/price"}
        return {"status": "verified", "yield_pct": 0.0,
                "basis": "logged 0, no dividend-rate evidence"}
    if evidence_rate and _is_num(entry_price) and entry_price > 0:
        # Implied dividend rate under each branch of the old transform.
        # DPS evidence mixes annual-sum and single-quarter declared
        # values (XBRL duration is not stored), so match against the
        # evidence rate and 4x it; candidates are 100x apart, so the
        # quarterly/annual ambiguity cannot flip the branch decision.
        rate_true = logged / 100.0 * entry_price
        rate_false = logged / 10000.0 * entry_price
        def _within(rate):
            return any(ev / _EVIDENCE_FACTOR <= rate
                       <= ev * _EVIDENCE_FACTOR
                       for ev in (evidence_rate, 4 * evidence_rate))
        true_ok, false_ok = _within(rate_true), _within(rate_false)
        if false_ok and not true_ok:
            return {"status": "corrected",
                    "yield_pct": round(logged / 100.0, 2),
                    "basis": "dividend-rate evidence matches logged/100 "
                             "(x100 unit bug); recalculated"}
        if true_ok and not false_ok:
            return {"status": "verified", "yield_pct": round(logged, 2),
                    "basis": "dividend-rate evidence matches logged yield"}
        if logged != int(logged):
            # Decimal form is true-branch by construction; stale DPS
            # evidence (last declared period) contradicting it does
            # not make the row unverifiable.
            return {"status": "verified", "yield_pct": round(logged, 2),
                    "basis": "decimal form is true-branch; DPS evidence "
                             "stale/contradictory, form decides"}
        return {"status": "unverifiable", "yield_pct": None,
                "basis": "dividend-rate evidence matches neither "
                         "logged nor logged/100"}
    if logged != int(logged):
        return {"status": "verified", "yield_pct": round(logged, 2),
                "basis": "decimal form is true-branch (false branch "
                         "logs integers); no rate evidence to contradict"}
    return {"status": "unverifiable", "yield_pct": None,
            "basis": "integer yield with no dividend-rate evidence; "
                     "true yield ambiguous 100x either way"}


def audit_outcomes(rows, dps_evidence=None):
    """Audit every in-scope row; return (annotations, summary).

    annotations[i] is None for out-of-scope rows, else the
    recalculate_yield verdict plus grading_excluded flag. Rows are
    never mutated.
    """
    rows = rows or []
    if dps_evidence is None:
        dps_evidence = load_dps_evidence()
    internal = _internal_rates(
        [r for r in rows
         if str(r.get("signal_date") or "") >= AUDIT_START_DATE
         and "div_yield" in r])
    annotations = []
    counts = Counter()
    excluded_by_ticker = Counter()
    for r in rows:
        if (str(r.get("signal_date") or "") < AUDIT_START_DATE
                or "div_yield" not in r):
            annotations.append(None)
            counts["out_of_scope"] += 1
            continue
        rate = _dps_rate(dps_evidence, r.get("ticker"),
                         r.get("signal_date"))
        if rate is None:
            rate = internal.get(r.get("ticker"))
        verdict = recalculate_yield(r.get("div_yield"),
                                    r.get("entry_price"), rate)
        verdict["grading_excluded"] = verdict["status"] == "unverifiable"
        verdict["logged_yield"] = r.get("div_yield")
        annotations.append(verdict)
        counts["audited"] += 1
        counts[verdict["status"]] += 1
        if verdict["grading_excluded"]:
            excluded_by_ticker[r.get("ticker")] += 1
    summary = {
        "audit_start_date": AUDIT_START_DATE,
        "audited": counts["audited"],
        "verified": counts["verified"],
        "corrected": counts["corrected"],
        "unverifiable_excluded_from_grading": counts["unverifiable"],
        "excluded_by_ticker": dict(excluded_by_ticker.most_common()),
        "note": ("Every logged div_yield from 2026-06-15 recalculated "
                 "against dividend-rate evidence (EDGAR/SEDAR DPS, "
                 "same-ticker decimal yields); no yield-magnitude "
                 "filter. Headline record keeps every pick; "
                 "unverifiable picks are set aside only in the "
                 "cleaned second read and in ML training, counted "
                 "here with the reason."),
    }
    return annotations, summary


def grading_partition(rows, dps_evidence=None):
    """(gradeable_rows, excluded_rows, summary) for grading surfaces."""
    annotations, summary = audit_outcomes(rows, dps_evidence)
    gradeable, excluded = [], []
    for row, ann in zip(rows or [], annotations):
        if ann and ann["grading_excluded"]:
            excluded.append(row)
        else:
            gradeable.append(row)
    return gradeable, excluded, summary


def apply_corrected_yields(rows, dps_evidence=None):
    """(rows_copy, corrected_count): corrected picks carry the
    recalculated yield_pct as div_yield (logged value preserved as
    div_yield_logged). Originals never mutated. Training reads this
    so a false logged yield (GOOGL/MU/HWM/HLT/ENTG/META class) never
    trains as a feature."""
    annotations, _summary = audit_outcomes(rows, dps_evidence)
    out, corrected = [], 0
    for row, ann in zip(rows or [], annotations):
        if ann and ann["status"] == "corrected":
            row = dict(row)
            row["div_yield_logged"] = row.get("div_yield")
            row["div_yield"] = ann["yield_pct"]
            corrected += 1
        out.append(row)
    return out, corrected
