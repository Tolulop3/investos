"""
Universe publish — full-universe daily exports for the two storefronts.

Tolulope's ruling (2026-12-07): "the engine should be able to publish n
score every one scored, n for the ones not scored, give live price etc
but not a score."

The daily brief only ever carried the day's surfaced picks, so the Vett
landing lookup could only search the ~57 names in the brief's lists, and
the Sabi board had to be assembled lane-side. This module makes the
ENGINE publish the full universe it already works with, in the same run
and from the same scoring pass:

  universe_na.json   — every name in the NA screener universe (US + TSX).
                       Vett is North America only: NGX names never appear.
  universe_ngx.json  — every name in the NGX feed universe (the day's
                       tradelines price list ∪ the engine's NGX_ALL).

Per name: ticker, market, scored_today. Scored names carry score + band.
Unscored names carry the run's own latest price + price date + a plain
reason code — and NEVER a score or a band.

Publishing only: nothing here feeds back into scoring, the brief, the
signal ledger, or any gate. Written at repo root by run_daily.py; the
daily workflow's existing `git add -A` commit publishes them to GitHub
Pages alongside latest_brief.json.
"""

import json
import os
import re
from datetime import date as _date, datetime, timedelta, timezone

from exchange_calendar import close_time_et, is_trading_day, market_for

# Vett's published score bands (landing + extension card).
# Locked shape (Tolulope, 2026-12-23): cutoffs reset once to
# Investigate >=85, Watch 60-84.9, Pass <60, then frozen. The score
# is a research priority, not a forecast.
NA_INVESTIGATE_MIN = 85.0
NA_WATCH_MIN = 60.0
RESEARCH_PRIORITY_NOTE = "research priority, not a forecast"


def na_band(score):
    if score is None:
        return None
    if score >= NA_INVESTIGATE_MIN:
        return "Investigate"
    if score >= NA_WATCH_MIN:
        return "Watch"
    return "Pass"


# Sabi's conditions language (the live board's wording: 55/100 renders as
# "Mixed conditions"). Same 75 / 50 cut points, conditions labels.
def ngx_band(score):
    if score is None:
        return None
    if score >= 75:
        return "Strong conditions"
    if score >= 50:
        return "Mixed conditions"
    return "Weak conditions"


_NA_REASON_CODES = {
    "fetch":        "no_price_data",
    "below_floor":  "below_score_floor",
    "hard_filter":  "filtered_out",
    "sector_cap":   "sector_cap",
    "unclassified": "no_score_today",
}


def _na_tier(score):
    """Public-feed tier, aligned to the locked verdict cutoffs."""
    if score >= NA_INVESTIGATE_MIN:
        return "85-100"
    if score >= NA_WATCH_MIN:
        return "60-84"
    return "below-60"


# ── Feed fix 2 (external review, 2026-12-23) ─────────────────────
# Methodology change point: public scores before 2026-12-23 are NOT
# comparable with scores from 2026-12-23 on. Pre-change, the union
# took max(bucket, public_raw), so the pre-earnings-adjustment raw
# score could outrank a bucket score the earnings adjustment had
# legitimately lowered (35 names inflated 1-2 pts); ETF names could
# carry a stock score + stock layers; hard-filter reasons vanished
# once a name was scored. Graders must split the record here.
PUBLIC_SCORE_CHANGE_POINT = {
    "methodology": "feedfix2-2026-12-23",
    "date": "2026-12-23",
    "note": ("Feed fix 2: bucket score wins where present (earnings "
             "adjustment can lower the public score); public_raw only "
             "for names without a bucket score; ETF-engine score wins "
             "for ETFs, stock layers never applied; hard-filter "
             "reason kept as caution on scored names. Public scores "
             "before this date are not comparable with scores from "
             "this date on."),
}
PUBLIC_SCORE_METHODOLOGY = "locked-2026-12-23"
# Final fix (2026-12-23, Tolulope: "Fix velocity + regime + CI,
# then run workflow"): ONE final methodology tag for the day.
# (1) Velocity OFF in the public score until ~10 days of clean
# neutral history exist (41/213 names affected, 7 verdicts, off
# account score_history that is regime-weighted + placeholder-
# scarred). Gate: >=10 distinct dates whose records are tagged
# with a neutral public methodology (finalfix onward); today's
# untagged account history can never open it. Account velocity
# untouched. (2) Earnings surprise OUT of the public score: the
# top-50 enrichment selection ranks regime-weighted bucket
# scores, so which names carried the surprise bonus depended on
# the regime label (16/251 scores, 1 verdict) — a regime leak
# into a neutral score. Public score is now earnings-free;
# account buckets keep the surprise adjustment untouched.
FINALFIX_CHANGE_POINT = {
    "methodology": "finalfix-2026-12-23",  # literal, never follows bumps
    "date": "2026-12-23",
    "note": ("Final fix: velocity off in public score until "
             ">=10 days clean neutral (methodology-tagged) "
             "history; earnings surprise removed from public "
             "score (top-50 selection was regime-ranked, a "
             "regime leak). Scores before this tag are not "
             "comparable with scores under it."),
}
# Locked shape (2026-12-23, Tolulope: "okay build"): ONE final tag,
# then freeze. RS + insider adjustments OUT of the public score
# (computed for 85/204 and 14/204 scored stocks on the Dec 23 feed —
# not every stock, so off entirely, not beside the score either;
# the coverage gate in compute_public_scores enforces this).
# Cutoffs reset once: Investigate >=85, Watch 60-84.9, Pass <60,
# band shares published in the feed. Every ETF facts-only, no
# verdict. Verdict = research priority, not a forecast. Stability
# bar pre-set before the freeze runs: two same-code runs ~15 min
# apart, PASS <=4/204 verdict changes; FAIL = no score touch,
# verdict daily after-close only (stability_check.py).
LOCKED_CHANGE_POINT = {
    "methodology": "locked-2026-12-23",  # literal, never follows bumps
    "date": "2026-12-23",
    "note": ("Locked shape: RS and insider adjustments removed from "
             "the public score (not computed for every stock, so off "
             "entirely); cutoffs Investigate >=85, Watch 60-84.9, "
             "Pass <60 with band shares published; every ETF "
             "facts-only, no verdict; verdict is a research "
             "priority, not a forecast. Methodology frozen under "
             "this tag. Scores before this tag are not comparable "
             "with scores under it."),
}
# Verdict-timing change points (Head QA sweep 2026-12-30): the Dec 24
# verdict-date fix, Dec 25 exchange calendar and Dec 27 Sep-30 TSX
# correction changed WHEN a verdict publishes, never the score formula
# or cutoffs (locked-2026-12-23 freeze untouched). Logged here so no
# grader reads Dec 24-26 verdict dates as same-rule with Dec 23.
VERDICTDATE_CHANGE_POINT = {
    "methodology": "verdictdate-2026-12-24",  # literal
    "date": "2026-12-24",
    "note": ("Verdict-date: verdict dated by price_date, published "
             "once per price date, only >=30 min after that market's "
             "close; intraday feed carries the last published "
             "verdict/verdict_score/verdict_date (pending only if "
             "never published); append-only verdict_log.jsonl. Score "
             "formula and cutoffs unchanged (locked freeze); verdict "
             "timing/dating before this tag is not comparable."),
}
CALENDAR_CHANGE_POINT = {
    "methodology": "calendar-2026-12-25",  # literal
    "date": "2026-12-25",
    "note": ("Exchange calendar: US/TSX holidays and 13:00 ET early "
             "closes gate verdict eligibility per market (.TO = TSX); "
             "a non-trading price date is never verdict-eligible; a "
             "holiday-dated verdict in log/snapshot freezes new "
             "publication. Score formula and cutoffs unchanged."),
}
SEP30_CHANGE_POINT = {
    "methodology": "sep30-2026-12-27",  # literal
    "date": "2026-12-27",
    "note": ("Sep-30 correction: Sep 30 is a normal TSX trading day "
             "(banking holiday only, TMX notice) and was removed from "
             "TSX closures. Score formula and cutoffs unchanged."),
}
STABILITY_BAR = {
    "runs": "two same-code runs ~15 minutes apart",
    "pass_max_verdict_changes": 4,
    "denominator_scored_stocks": 204,
    "fail_action": ("no score touch; verdict computed daily "
                    "after-close only"),
}
# News-out (2026-12-23, Tolulope approved): news delta REMOVED from
# the live public score; news ships as news_context beside the
# score. A material-news shadow model is graded offline first
# (~/workspace/investos/news_shadow/) and may only enter the score
# after grading + Tolulope's tap. Account path keeps news untouched.
NEWSOUT_CHANGE_POINT = {
    "methodology": "newsout-2026-12-23",  # literal: must not follow bumps
    "date": "2026-12-23",
    "note": ("News-out: ticker news adjustment + sector headwind no "
             "longer move the public score; news_context beside the "
             "score carries sentiment/reasons/headwind as context "
             "only. layer_deltas carries no news key. Scores before "
             "this tag are not comparable with scores under it."),
}
# Divfix (2026-12-23, Tolulope approved: "we want it to read the
# right thing, and be accurate"): dividendYield is percent-form;
# the screener's <=0.30 -> x100 rule logged META 0.29% as 30.0
# (HWM 0.23% as 23.0; ENTG/HLT/DOL.TO same class) from Dec 18,
# and the false yield fed the live v4.2 score bonus (>3% +10,
# >5% +15). Yield now reads dividendRate/price, percent-form
# fallback. This corrects a v4.2 scoring INPUT (no rule change);
# scores either side of this tag are not comparable. Supersedes
# the review4 2-week methodology freeze for this accuracy fix only.
DIVFIX_CHANGE_POINT = {
    "methodology": "divfix-2026-12-23",  # literal: must not follow bumps
    "date": "2026-12-23",
    "note": ("Divfix: dividend yield unit corrected (percent-form; "
             "rate/price ground truth). META 30.0 -> ~0.29, HWM "
             "23.0 -> ~0.23; false >3%/>5% v4.2 bonus removed "
             "for affected names. Scores before this tag are not "
             "comparable with scores under it."),
}
# Review 4 (2026-12-23, external review, verified on records):
# (1) fixed neutral weights for the public score — regime strategy
# profile flipped DEFENSIVE->RISK_ON via the FULL_EXPOSURE check
# ahead of CAUTIOUS while public regime read NEUTRAL both days;
# regime now ships as context only. (3) placeholder 50.0 records
# stripped from velocity history (REGN/THC +10 leak; MSFT/VEEV
# age loss). (4) decay/age penalty removed from public score
# (90/277 names hit, 79 at the -18 cap — account signal-age
# machinery, not a public verdict input). Dividend-yield unit
# bug verified separately, NOT in this change (live picks,
# Tolulope approval pending). Score freeze: no further public
# methodology changes for 2 weeks from this tag.
REVIEW4_CHANGE_POINT = {
    # Literal tag (divfix): must not follow PUBLIC_SCORE_METHODOLOGY
    # bumps or the review4 split point relabels itself.
    "methodology": "review4-2026-12-23",
    "date": "2026-12-23",
    "note": ("Review 4: public score on fixed neutral weights "
             "(regime is context, not a weight); placeholder "
             "50.0 history stripped from velocity; decay/age "
             "penalty removed. Scores before this tag are not "
             "comparable with scores under it."),
}
# Review 3 (2026-12-23): the split key is the methodology TAG stamped
# by the code that produced the block, never the calendar date. The
# Dec 23 01:09 UTC run checked out pre-feedfix2 code yet its block
# was date-tagged "feedfix2" — date-keying mislabels exactly the runs
# a grader most needs to separate. Untagged legacy blocks read as
# LEGACY_METHODOLOGY.
LEGACY_METHODOLOGY = "pre-feedfix2"
REVIEW3_CHANGE_POINT = {
    "methodology": "review3-2026-12-23",
    "date": "2026-12-23",
    "note": ("Review 3: ETF names the ETF engine did not score publish "
             "facts only (price/date, no score, no verdict band); "
             "layer_deltas published per name so a public-score swing "
             "is explainable from the feed; methodology tag (not date) "
             "is the record split key. Scores before this tag are not "
             "comparable with scores under it."),
}


# Cap fix (2026-12-23, Tolulope: "ok fix"): account sizing caps and
# placeholder-history velocity no longer distort the public score.
# MPWR was capped 85.8 -> 50 -> 46 by the SWING+RS>=80 sizing guard;
# BBIO was boosted ~+10 because its 3 score_history records are all
# the 50.0 placeholder. Account picks/machinery unchanged.
CAPFIX_CHANGE_POINT = {
    "methodology": "capfix-2026-12-23",
    "date": "2026-12-23",
    "note": ("Cap fix: public score no longer applies the account "
             "SWING sizing caps (50 for SWING+RS>=80, 85 for SWING) "
             "and no velocity boost/penalty is computed from "
             "placeholder score_history (all records 50.0). Layer "
             "deltas stay published. Scores before this tag are not "
             "comparable with scores under it."),
}


VERDICT_SNAPSHOT_FILE = "verdict_snapshot.json"
VERDICT_LOG_FILE = "verdict_log.jsonl"
# A verdict for a price date may publish only >=30 min after that
# session's close, read from the exchange calendar per market
# (exchange_calendar.py, 2026-12-25) -- never from a fixed clock:
# 21:00 UTC is at the normal 16:00 ET close in winter and an hour
# after it in summer, and early closes (Dec 24, 13:00 ET) are
# invisible to any fixed time. A price date that is not a trading
# day for the ticker's market can never carry a verdict.
VERDICT_PUBLISH_LAG_MIN = 30


def _toronto_now(now=None):
    from zoneinfo import ZoneInfo
    tz = ZoneInfo("America/Toronto")
    if now is None:
        return datetime.now(tz)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return now.astimezone(tz)


def _parse_date(s):
    try:
        y, m, d = (int(x) for x in str(s)[:10].split("-"))
        return _date(y, m, d)
    except Exception:
        return None


def _verdict_eligible(price_date, now=None, ticker=None):
    """True once >=30 min past the close of price_date's session.

    Dating by price_date, not run date, is the Dec 24 fix: a
    holiday run (Dec 25 / Jan 1, no new prices) can only ever
    publish or hold the prior price date's verdict -- never a
    false verdict dated the holiday -- and a late run after
    midnight still publishes the prior price date. Dec 25 fix:
    the close itself comes from the exchange calendar for the
    ticker's market (US vs TSX holidays and 13:00 ET early
    closes), and a price date that is not a trading day for that
    market is never eligible, whatever the clock says.
    """
    d = _parse_date(price_date)
    if d is None:
        return False
    close_hm = close_time_et(market_for(ticker), d)
    if close_hm is None:
        return False
    from zoneinfo import ZoneInfo
    close = datetime(d.year, d.month, d.day, *close_hm,
                     tzinfo=ZoneInfo("America/Toronto"))
    return _toronto_now(now) >= close + timedelta(
        minutes=VERDICT_PUBLISH_LAG_MIN)


def _holiday_verdicts(log_idx, entries):
    """Published verdicts dated a non-trading day for their market.

    Guardrail (Strategist Dec 25): any holiday verdict published
    freezes publishes -- a verdict dated a day its market never
    traded means the dating mechanism is broken, and no new
    verdict may publish until a human clears it.
    """
    bad = []
    for (dstr, t) in log_idx:
        d = _parse_date(dstr)
        if d is None or not is_trading_day(market_for(t), d):
            bad.append({"date": dstr, "ticker": t})
    for t, e in entries.items():
        d = _parse_date(e.get("verdict_date"))
        if e.get("verdict_date") and (
                d is None or not is_trading_day(market_for(t), d)):
            bad.append({"date": e.get("verdict_date"), "ticker": t})
    return sorted(bad, key=lambda x: (str(x["date"]), x["ticker"]))


def _load_verdict_log(log_path):
    """{(date, ticker): row} from the append-only verdict log."""
    idx = {}
    try:
        with open(log_path) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                if r.get("date") and r.get("ticker"):
                    idx[(r["date"], r["ticker"])] = r
    except Exception:
        pass
    return idx


def _snapshot_entries(snapshot_path, score_log_path):
    """Latest published verdict per ticker from the snapshot file.

    Migrates the pre-Dec-24 format ({bands, tiers, verdict_date})
    in place: verdict_score is filled only where provable, from
    the public-score-log block generated at verdict_as_of (the
    run that published those bands); otherwise None, never
    guessed from a later score.
    """
    try:
        with open(snapshot_path) as f:
            snap = json.load(f)
    except Exception:
        return {}
    if isinstance(snap.get("entries"), dict):
        return snap["entries"]
    bands = snap.get("bands") or {}
    if not bands:
        return {}
    scores = {}
    try:
        with open(score_log_path) as f:
            for e in (json.load(f).get("entries") or []):
                if e.get("generated_at") == snap.get("verdict_as_of"):
                    raw = e.get("scores") or {}
                    if isinstance(raw, list):
                        scores = {r.get("ticker"): r.get("score_public")
                                  for r in raw if isinstance(r, dict)}
                    else:
                        scores = raw
    except Exception:
        scores = {}
    tiers = snap.get("tiers") or {}
    return {t: {"verdict": b,
                "verdict_score": scores.get(t),
                "verdict_date": snap.get("verdict_date"),
                "verdict_as_of": snap.get("verdict_as_of"),
                "tier": tiers.get(t),
                "methodology": snap.get("methodology")}
            for t, b in bands.items()}


def apply_daily_verdict(feed, snapshot_path=VERDICT_SNAPSHOT_FILE,
                        now=None, seed_path="universe_na.json",
                        log_path=VERDICT_LOG_FILE,
                        score_log_path="public_score_log.json"):
    """Publish/hold the daily verdict, dated by price_date.

    Tolulope 2026-12-24 ("okay lets fix"), freeze untouched: a
    verdict is dated by the price date it was scored on, published
    once per price date, and only >=30 min after that market
    close. Holiday runs hold the prior price date (no false
    holiday verdict); a late run after midnight publishes the
    prior price date. Each row carries verdict, verdict_score
    (the score at publication -- display this, not the live
    intraday score), verdict_date and pending (True only if the
    name has never had a published verdict; a held verdict is
    carried intraday, with next_verdict_pending marking a newer
    price date awaiting its own verdict). Every
    publication appends to the permanent verdict log
    (verdict_log.jsonl: date, ticker, verdict, verdict_score,
    methodology); the log is also the once-per-price-date guard
    if the snapshot is lost. Backfill is provable-only: the
    Dec 23 snapshot bands + their publishing run's scores.
    """
    entries = _snapshot_entries(snapshot_path, score_log_path)
    log_idx = _load_verdict_log(log_path)
    if not entries and seed_path and os.path.exists(seed_path):
        try:
            with open(seed_path) as f:
                old = json.load(f)
            for r in old.get("names", []):
                if r.get("band") and r.get("verdict_date"):
                    entries[r["ticker"]] = {
                        "verdict": r["band"],
                        "verdict_score": r.get("verdict_score"),
                        "verdict_close_price": r.get("verdict_close_price"),
                        "verdict_date": r["verdict_date"],
                        "verdict_as_of": r.get("verdict_as_of"),
                        "tier": r.get("tier"),
                        "methodology": old.get("methodology")}
        except Exception:
            entries = {}
    # Provable backfill: verdicts already published (snapshot)
    # that the log does not carry yet.
    to_append = []
    for t, e in entries.items():
        _d = _parse_date(e.get("verdict_date"))
        if (e.get("verdict_date") and _d is not None
                and is_trading_day(market_for(t), _d)
                and (e["verdict_date"], t) not in log_idx):
            to_append.append({"date": e["verdict_date"], "ticker": t,
                              "verdict": e.get("verdict"),
                              "verdict_score": e.get("verdict_score"),
                              "close_price": e.get("verdict_close_price"),
                              "methodology": e.get("methodology")})
    # Guardrail: a holiday-dated verdict already published freezes
    # all new publication (held verdicts still display).
    frozen = _holiday_verdicts(log_idx, entries)
    # Publish new verdicts: eligible price date, not yet published
    # for that ticker+date (snapshot or log), newer than held.
    for r in feed.get("names", []):
        if frozen:
            break
        if not r.get("scored_today") or r.get("score") is None:
            continue
        pd = str(r.get("price_date") or "")[:10]
        if not pd or not _verdict_eligible(pd, now, r.get("ticker")):
            continue
        held = entries.get(r["ticker"]) or {}
        if held.get("verdict_date") and held["verdict_date"] >= pd:
            continue
        logged = log_idx.get((pd, r["ticker"]))
        if logged:  # published before; restore, never republish
            entries[r["ticker"]] = {
                "verdict": logged.get("verdict"),
                "verdict_score": logged.get("verdict_score"),
                "verdict_close_price": logged.get("close_price"),
                "verdict_date": pd,
                "verdict_as_of": feed.get("generated_at"),
                "tier": _na_tier(logged.get("verdict_score"))
                        if logged.get("verdict_score") is not None
                        else None,
                "methodology": logged.get("methodology")}
            continue
        verdict = na_band(r["score"])
        # Closing price saved with the verdict (2026-12-31): the
        # feed price on the verdict's own price date, so grading
        # never reconstructs the entry. None if dates differ.
        close_price = r.get("price") if str(
            r.get("price_date") or "")[:10] == pd else None
        entries[r["ticker"]] = {
            "verdict": verdict,
            "verdict_score": r["score"],
            "verdict_close_price": close_price,
            "verdict_date": pd,
            "verdict_as_of": feed.get("generated_at"),
            "tier": _na_tier(r["score"]),
            "methodology": feed.get("methodology")}
        to_append.append({"date": pd, "ticker": r["ticker"],
                          "verdict": verdict,
                          "verdict_score": r["score"],
                          "close_price": close_price,
                          "methodology": feed.get("methodology")})
    if to_append:
        to_append.sort(key=lambda x: (x["date"], x["ticker"]))
        with open(log_path, "a") as f:
            for row in to_append:
                f.write(json.dumps(row) + "\n")
        for row in to_append:
            log_idx[(row["date"], row["ticker"])] = row
    # Retained verdict names (2026-12-30): the site promises every
    # published verdict is graded, but scout rotation dropped
    # THC/GWO.TO/QCOM from the universe after their Dec 23/24
    # verdicts, so a lookup found no score and no verdict. Any
    # ticker with a verdict_log row that is no longer in today's
    # feed stays published as a retained row -- facts + held
    # verdict, scored_today False, no live score invented -- until
    # a grading design resolves it (a ticker listed in
    # verdict_graded.jsonl beside the log is resolved and drops
    # out). No scoring change; freeze untouched.
    graded = set()
    try:
        with open(os.path.join(os.path.dirname(log_path) or ".",
                               "verdict_graded.jsonl")) as f:
            for line in f:
                line = line.strip()
                if line:
                    graded.add(json.loads(line).get("ticker"))
    except Exception:
        pass
    latest_log = {}
    for (dstr, t), row in log_idx.items():
        if t not in latest_log or dstr > latest_log[t]["date"]:
            latest_log[t] = row
    in_feed = {r.get("ticker") for r in feed.get("names", [])}
    retained = []
    for t in sorted(latest_log):
        if t in in_feed or t in graded or t.upper().endswith(".LG"):
            continue
        row = latest_log[t]
        e = entries.get(t) or {}
        if not e.get("verdict"):
            e = {"verdict": row.get("verdict"),
                 "verdict_score": row.get("verdict_score"),
                 "verdict_close_price": row.get("close_price"),
                 "verdict_date": row.get("date"),
                 "verdict_as_of": None,
                 "tier": _na_tier(row["verdict_score"])
                         if row.get("verdict_score") is not None
                         else None,
                 "methodology": row.get("methodology")}
            entries[t] = e
        retained.append({
            "ticker": t,
            "market": "TSX" if t.upper().endswith(".TO") else "US",
            "scored_today": False, "score": None,
            "band": e.get("verdict"), "tier": e.get("tier"),
            "sector": None, "price": None, "price_date": None,
            "reason_code": "verdict_retained_until_graded",
            "reason_detail": ("No longer scored today; last "
                              "published verdict held until graded"),
            "caution": None, "engine_source": "verdict_log",
            "retained_until_graded": True})
    if retained:
        feed.setdefault("names", []).extend(retained)
        feed["universe_size"] = len(feed["names"])
        feed["unscored_count"] = sum(
            1 for r in feed["names"] if not r.get("scored_today"))
    feed["verdict_retained"] = {
        "count": len(retained),
        "tickers": [r["ticker"] for r in retained],
        "rule": ("names with a published verdict stay in the "
                 "published universe, verdict held, until graded"),
    }
    if entries:
        dates = [e["verdict_date"] for e in entries.values()
                 if e.get("verdict_date")]
        with open(snapshot_path, "w") as f:
            json.dump({"verdict_date": max(dates) if dates else None,
                       "methodology": feed.get("methodology"),
                       "entries": entries}, f, indent=2)
    for r in feed.get("names", []):
        r["score_as_of"] = feed.get("generated_at")
        if not r.get("scored_today") and not r.get(
                "retained_until_graded"):
            r.update(verdict=None, verdict_score=None,
                     verdict_close_price=None,
                     verdict_date=None, verdict_as_of=None,
                     pending=False, next_verdict_pending=False)
            continue
        e = entries.get(r["ticker"]) or {}
        pd = str(r.get("price_date") or "")[:10]
        r["verdict"] = e.get("verdict")
        r["band"] = e.get("verdict")
        r["tier"] = e.get("tier") if e.get("verdict") else None
        r["verdict_score"] = e.get("verdict_score")
        r["verdict_close_price"] = e.get("verdict_close_price")
        r["verdict_date"] = e.get("verdict_date")
        r["verdict_as_of"] = e.get("verdict_as_of")
        # v1.0.3 (Tolulope 2026-12-24): pending means NEVER had a
        # published verdict. A name with a held verdict carries
        # verdict/verdict_score/verdict_date intraday with
        # pending=False -- consumers must never blank it. The
        # newer price date awaiting its own verdict is the
        # separate next_verdict_pending flag.
        r["pending"] = not e.get("verdict")
        r["next_verdict_pending"] = bool(
            pd and e.get("verdict_date")
            and e["verdict_date"] < pd)
        if r["pending"]:
            r["verdict_pending"] = (
                "no published verdict yet; verdicts publish once "
                "per price date, >=30 min after that market close")
        else:
            r.pop("verdict_pending", None)
    scored = [r for r in feed.get("names", []) if r.get("scored_today")]
    counts = {b: sum(1 for r in scored if r.get("verdict") == b)
              for b in ("Investigate", "Watch", "Pass")}
    n = len(scored)
    feed["verdict_bands"] = {
        "cutoffs": {"Investigate": ">=85", "Watch": "60-84.9", "Pass": "<60"},
        "counts": counts,
        "shares_of_scored_pct": {
            b: (round(c / n * 100, 1) if n else None)
            for b, c in counts.items()},
        "scored_stocks": n,
        "verdict_pending": sum(1 for r in scored if r.get("pending")),
        "next_verdict_pending": sum(
            1 for r in scored if r.get("next_verdict_pending")),
        "note": RESEARCH_PRIORITY_NOTE,
    }
    vdates = [r["verdict_date"] for r in scored if r.get("verdict_date")]
    feed["verdict_publication"] = {
        "rule": ("verdict dated by price_date, published once per "
                 "price date, >=30 min after that session's close "
                 "per the exchange calendar (US/TSX holidays and "
                 "13:00 ET early closes); display verdict_score + "
                 "verdict_date, not the live intraday score"),
        "verdict_date": max(vdates) if vdates else None,
        "pending": sum(1 for r in scored if r.get("pending")),
        "next_verdict_pending": sum(
            1 for r in scored if r.get("next_verdict_pending")),
        "score_as_of": feed.get("generated_at"),
        "frozen": bool(frozen),
        "frozen_reason": (
            "holiday-dated verdict(s) already published; new "
            "verdict publication frozen until cleared"
            if frozen else None),
        "holiday_verdicts": frozen[:20],
    }
    note = (" Verdicts are dated by price date and publish once "
            "per price date, >=30 min after that market close; "
            "verdict_score is the score at publication.")
    if note.strip() not in (feed.get("methodology_note") or ""):
        feed["methodology_note"] = (feed.get("methodology_note")
                                    or "") + note
    return feed


def build_screen_drops(screener, all_scored):
    """screen_drops.json payload with funnel arithmetic that closes.

    Head QA sweep 2026-12-23: scored (247) exceeded universe (233)
    because lookup-only majors are scored for the public feed but
    were never in the pick universe, and bucket drops (129) were
    added to scored as if disjoint when most dropped names now
    carry a public score. Here `universe` is total attempted
    (pick universe + lookup-only attempted) — the population
    `scored` is drawn from, so scored <= universe always and
    unscored = universe - scored. Bucket drops stay as pick-funnel
    accounting beside it, with dropped_but_public_scored named.
    """
    screener = screener or {}
    funnel = screener.get("funnel") or {}
    dropped = screener.get("dropped", {}) or {}
    scored_tickers = set((all_scored or {}).keys())
    pick_universe = funnel.get("pick_universe",
                               screener.get("universe_size") or 0)
    lookup_attempted = funnel.get("lookup_only_attempted", 0)
    universe = funnel.get("total_attempted",
                          pick_universe + lookup_attempted)
    fetched = (funnel.get("pick_fetched", screener.get("screened") or 0)
               + funnel.get("lookup_only_fetched", 0))
    scored = len(scored_tickers)
    return {
        "generated_at": datetime.now().isoformat(),
        "universe": universe,
        "pick_universe": pick_universe,
        "lookup_only_attempted": lookup_attempted,
        "lookup_only_scored": funnel.get("lookup_only_scored", 0),
        "lookup_only_failed": funnel.get("lookup_only_failed", 0),
        "fetched": fetched,
        "scored": scored,
        "unscored": universe - scored,
        "bucket_scored": funnel.get("bucket_scored"),
        "dropped_but_public_scored": len(set(dropped) & scored_tickers),
        "funnel": funnel,
        "drop_counts": screener.get("drop_counts", {}),
        "dropped": dropped,
    }


def union_all_scores(bucket_entries, public_raw_scores):
    """Merge bucket scores + public lookup raw scores into all_scores.

    bucket_entries: iterable of (ticker, score, sector) from the
    ranked *_all buckets (post earnings-surprise re-score). Among
    buckets the highest score wins, as before. public_raw_scores:
    {ticker: {score, sector, caution}} from the screener — applied
    ONLY to names with no bucket score (feed fix 2, 2026-12-23).
    The old max-wins union let the pre-earnings raw score inflate
    names whose bucket score the earnings adjustment had lowered;
    a bucket score now always wins, up or down.
    """
    out = {}
    for ticker, score, sector in bucket_entries or []:
        if not ticker or score is None:
            continue
        score = round(float(score), 1)
        if ticker not in out or score > out[ticker]["score"]:
            out[ticker] = {"score": score, "tier": _na_tier(score),
                           "sector": sector or "Unknown",
                           "caution": None}
    for ticker, v in (public_raw_scores or {}).items():
        # Review 4: neutral-weight public_raw wins over the
        # regime-weighted bucket score. Final fix: public_raw
        # is earnings-free (surprise stripped at scoring), so
        # no regime-ranked selection can move it. Bucket =
        # fallback only.
        if not isinstance(v, dict) or v.get("score") is None:
            continue
        score = round(float(v["score"]), 1)
        out[ticker] = {"score": score, "tier": _na_tier(score),
                       "sector": v.get("sector") or "Unknown",
                       "caution": v.get("caution")}
    return out


def _sanitise_reason(text):
    """Strip every numeral from a drop-reason detail before it is
    published. The screener's reasons embed numbers — worst case the
    sub-floor score itself ("FHSA score 38 < 45"), which would leak a
    score onto a no-score card. Volumes, drawdowns and floors go too:
    the public reason carries words, the reason_code carries the kind.
    """
    if not text:
        return text
    t = str(text)
    t = re.sub(r"\d[\d,\.]*", "", t)            # every numeral out
    t = t.replace("%", "")
    t = re.sub(r"[<>]=?\s*(?=·|\||$)", "", t)   # dangling comparisons
    t = re.sub(r":\s*(?=·|\||$)", "", t)        # dangling label colons
    t = re.sub(r"\s+", " ", t)
    t = re.sub(r"\s+([·|])", r"\1", t)
    t = re.sub(r"([·|])\s*([·|])", r"\1", t)
    return t.strip(" ·|:,")


def _row(ticker, market, scored, score=None, band=None, sector=None,
         price=None, price_date=None, reason_code=None, reason_detail=None,
         tier=None, score_raw=None, score_public=None, layer_state=None,
         engine_source=None, caution=None, layer_deltas=None,
         news_context=None, rs_context=None, insider_context=None):
    row = {
        "ticker":        ticker,
        "market":        market,
        "scored_today":  bool(scored),
        "score":         score if scored else None,
        "band":          band if scored else None,
        "tier":          tier if scored else None,
        "sector":        sector,
        "price":         price,
        "price_date":    price_date,
        "reason_code":   None if scored else reason_code,
        "reason_detail": None if scored else reason_detail,
    }
    if engine_source is not None:
        # Hybrid Public Score v1 fields (NA rows only — the NGX export
        # carries none of these; see the build note). Unscored rows omit
        # the score keys entirely: no score field, key or value, ever
        # appears on a no-score row (spec fix, Dec 8 live verify).
        if scored:
            row["score_raw"]    = score_raw
            row["score_public"] = score_public
            row["layer_state"]  = layer_state
            # Review 3: per-layer deltas on the feed row — a swing
            # (MPWR 87.5->46 on an unchanged price) must be
            # explainable from published data, not traced in code.
            row["layer_deltas"] = layer_deltas or {}
            # News-out (2026-12-23): news beside the score, never in it.
            row["news_context"] = news_context
            # Locked shape: RS/insider beside the score ONLY when
            # computed for every scored stock; otherwise the keys
            # are absent entirely (off, not partial context).
            if rs_context is not None:
                row["rs_context"] = rs_context
            if insider_context is not None:
                row["insider_context"] = insider_context
        # Feed fix 2 (2026-12-23): a scored name that failed a hard
        # filter (drawdown / P/E / volume / price) keeps that reason
        # as a caution for the feed + lookup page. The frozen card
        # does not read it. None when no filter fired / unscored
        # (unscored rows carry reason_code/detail instead).
        row["caution"] = caution
        row["engine_source"] = engine_source
    return row


def build_universe_na(screener, scored_map=None, public_scores=None,
                      etf_scored=None, known_etf_tickers=None,
                      regime_context=None):
    """Full NA universe export from the run's own screener results.

    Scored set = all_scores.json's own map when the caller passes it
    (run_daily passes the exact dict it just wrote to all_scores.json —
    single source, no second scoring path); the bucket union is only a
    fallback for callers without it. Unscored set = the same dropped
    dict screen_drops.json serializes. Prices come from
    screener["universe_prices"] — the prices this run already fetched —
    never a second pull.
    """
    from pick_utils import get_pick_sector

    prices = screener.get("universe_prices", {}) or {}

    if scored_map is not None:
        scored = {t: {"score":  round(float(v["score"]), 1),
                      "sector": v.get("sector") or "Unknown",
                      "caution": v.get("caution"),
                      "tier":   v.get("tier") or _na_tier(float(v["score"]))}
                  for t, v in scored_map.items()
                  if isinstance(v, dict) and v.get("score") is not None}
    else:
        scored = {}
        for bucket in ("FHSA_all", "TFSA_core_all", "TFSA_income_all",
                       "TFSA_swing_all"):
            for pick in screener.get(bucket, []) or []:
                ticker = pick.get("ticker")
                if not ticker:
                    continue
                try:
                    score = float(pick.get("score", 0) or 0)
                except (TypeError, ValueError):
                    continue
                if ticker not in scored or score > scored[ticker]["score"]:
                    scored[ticker] = {
                        "score":  round(score, 1),
                        "sector": get_pick_sector(pick) or "Unknown",
                        "caution": None,
                        "tier":   _na_tier(score),
                    }

    dropped = screener.get("dropped", {}) or {}
    failed  = set(screener.get("failed_tickers", []) or [])

    tickers = set(scored) | set(dropped) | failed | set(prices)
    rows = []
    for ticker in sorted(tickers):
        # Vett is North America only — the NA screener holds no NGX
        # names by construction; this guard keeps it that way even if
        # the universe source ever changes.
        if ticker.upper().endswith(".LG"):
            continue
        market = "TSX" if ticker.upper().endswith(".TO") else "US"
        pdata  = prices.get(ticker, {}) or {}
        price  = pdata.get("price")
        pdate  = pdata.get("price_date")
        if ticker in scored:
            s = scored[ticker]
            ps = (public_scores or {}).get(ticker)
            if ps:
                # Hybrid Public Score v1: the headline score is the
                # public (layer-adjusted) number; band AND tier derive
                # from it (feed fix 2026-12-23 — one score source; the
                # old raw-score tier contradicted the headline, e.g.
                # GD public 97.1 carrying tier 75-89).
                rows.append(_row(
                    ticker, market, True, score=ps["score_public"],
                    band=na_band(ps["score_public"]), sector=s["sector"],
                    tier=_na_tier(ps["score_public"]),
                    price=price, price_date=pdate,
                    score_raw=ps["score_raw"],
                    score_public=ps["score_public"],
                    layer_state=ps["layer_state"],
                    caution=s.get("caution"),
                    layer_deltas=ps.get("layer_deltas"),
                    news_context=ps.get("news_context"),
                    rs_context=ps.get("rs_context"),
                    insider_context=ps.get("insider_context"),
                    engine_source=ps.get("engine_source", "screener")))
            else:
                rows.append(_row(
                    ticker, market, True, score=s["score"],
                    band=na_band(s["score"]), sector=s["sector"],
                    tier=_na_tier(s["score"]), price=price, price_date=pdate,
                    score_raw=s["score"], score_public=s["score"],
                    layer_state=None, caution=s.get("caution"),
                    engine_source="screener"))
        else:
            drop = dropped.get(ticker, {}) or {}
            stage = drop.get("stage") or ("fetch" if ticker in failed
                                          else "unclassified")
            rows.append(_row(
                ticker, market, False, price=price, price_date=pdate,
                reason_code=_NA_REASON_CODES.get(stage, "no_score_today"),
                reason_detail=_sanitise_reason(drop.get("reason")),
                engine_source="screener"))

    # Locked shape (2026-12-23): EVERY ETF is facts-only — price,
    # date, sector; no score, no verdict band, no tier, whether or
    # not the ETF engine scored it. A stock-model or fund-model
    # verdict on a fund is not published. ETF-engine entries still
    # contribute their facts (price/date/sector) for names the
    # screener did not carry. SIGNAL-category entries (XOM/CVX
    # energy-confirmation stocks) are not ETFs and never enter here.
    by_ticker = {r["ticker"]: r for r in rows}
    _etf_facts = {}
    for entry in etf_scored or []:
        ticker = entry.get("ticker")
        if not ticker or ticker.upper().endswith(".LG"):
            continue
        if entry.get("category") == "SIGNAL":
            continue
        _etf_facts[ticker] = entry
        if ticker not in by_ticker:
            market = "TSX" if ticker.upper().endswith(".TO") else "US"
            row = _row(
                ticker, market, False,
                sector=entry.get("sector_signal") or entry.get("sector"),
                price=entry.get("price"),
                price_date=entry.get("price_date"),
                engine_source="etf_engine")
            rows.append(row)
            by_ticker[ticker] = row
    _known_etf = set(known_etf_tickers or ()) | set(_etf_facts)
    for r in rows:
        sector = str(r.get("sector") or "")
        if r["ticker"] in _known_etf or sector.upper().startswith("ETF"):
            entry = _etf_facts.get(r["ticker"]) or {}
            r.update({
                "scored_today": False, "score": None, "band": None,
                "tier": None, "reason_code": "etf_facts_only",
                "reason_detail": ("ETF — facts only, no score and "
                                  "no verdict is shown"),
                "caution": "ETF: facts only — no score, no verdict",
                "engine_source": "etf_engine",
            })
            if r.get("price") is None and entry.get("price") is not None:
                r["price"] = entry.get("price")
                r["price_date"] = entry.get("price_date")
            for k in ("score_raw", "score_public", "layer_state",
                      "layer_deltas", "news_context", "rs_context",
                      "insider_context"):
                r.pop(k, None)

    rows.sort(key=lambda r: (not r["scored_today"],
                             -(r["score"] or 0), r["ticker"]))
    _scored_rows = [r for r in rows if r["scored_today"]]
    _band_counts = {b: sum(1 for r in _scored_rows if r["band"] == b)
                    for b in ("Investigate", "Watch", "Pass")}
    _n_scored = len(_scored_rows)
    return {
        "market":        "NA",
        "generated_at":  datetime.now().isoformat(),
        "methodology":   PUBLIC_SCORE_METHODOLOGY,
        "methodology_note": (
            "Verdict bands: Investigate >=85, Watch 60-84.9, "
            "Pass <60. The verdict is a " + RESEARCH_PRIORITY_NOTE
            + ". RS and insider adjustments are not in the score. "
            "Every ETF is facts-only, no verdict."),
        "verdict_bands": {
            "cutoffs": {"Investigate": ">=85", "Watch": "60-84.9",
                        "Pass": "<60"},
            "counts": _band_counts,
            "shares_of_scored_pct": {
                b: (round(c / _n_scored * 100, 1) if _n_scored else None)
                for b, c in _band_counts.items()},
            "scored_stocks": _n_scored,
            "note": RESEARCH_PRIORITY_NOTE,
        },
        "stability_bar": STABILITY_BAR,
        # Review 4: regime is context beside the score, never a
        # weight inside it.
        "regime_context": regime_context,
        "universe_size": len(rows),
        "scored_count":  sum(1 for r in rows if r["scored_today"]),
        "unscored_count": sum(1 for r in rows if not r["scored_today"]),
        "names":         rows,
    }


# ════════════════════════════════════════════════════════════════════
# Hybrid Public Score v1
#
# Tolulope's ruling (2026-12-07): one public number per ticker = the
# raw screener score (all_scores) adjusted by the SAME layer effects
# the brief pipeline applies to picks — news, insider, RS, velocity,
# decay — with all account/portfolio machinery excluded. Mechanism and
# per-layer feasibility: ~/workspace/investos/
# Hybrid_PublicScore_Build_2026-12-07.md.
#
# The chain reuses the pipeline's own functions (apply_rs_to_picks,
# apply_score_velocity_weight, apply_score_decay) on synthetic copies —
# nothing here mutates a live pick object, and nothing feeds back
# into scoring, the brief, or any gate. Cap fix (2026-12-23): RS is
# applied with apply_sizing_caps=False and velocity is skipped when
# score_history is all-50.0 placeholder records — account sizing
# guards and placeholder history are not public-score inputs.
# ════════════════════════════════════════════════════════════════════

# run_daily.apply_news_to_screener's yfinance-sector → macro-sector
# map. The sector-headwind penalty is the one layer effect the
# pipeline does not record as a numeric field (it goes straight into
# the pick's score), so the builder re-derives it from the same map,
# the same thresholds and the run's own sector_sentiment.
_NEWS_SECTOR_MAP = {
    "Communication Services": "TELECOM",
    "Industrials":            "AIRLINES",
    "Consumer Discretionary": "CONSUMER_DISCRETIONARY",
    "Consumer Cyclical":      "CONSUMER_DISCRETIONARY",
    "Materials":              "CANADIAN_MATERIALS",
    "Energy":                 "OIL",
    "Utilities":              "CANADIAN_UTILITIES",
    "Financials":             "CANADIAN_BANKS",
    "Real Estate":            "CANADIAN_REITS",
}


def _news_sector_penalty(yf_sector, sector_sentiment):
    macro = _NEWS_SECTOR_MAP.get(yf_sector or "")
    if not macro or not sector_sentiment:
        return 0
    net = (sector_sentiment.get(macro, {}) or {}).get("net_score", 0) or 0
    if net <= -300:
        return -12
    if net <= -200:
        return -8
    if net <= -100:
        return -5
    return 0


def _clamp100(x):
    return max(0.0, min(100.0, x))


def _is_placeholder_history(recs):
    """True when score_history is placeholder, not a real record.

    BBIO class (2026-12-23): >=3 records, every score exactly 50.0
    (cap/dedupe placeholder). Velocity off that anchor invents a
    "rising fast" boost, so the public path skips velocity for it.
    A genuine history that merely starts at 50.0 and then moves is
    not placeholder and still gets velocity.
    """
    if not recs or len(recs) < 3:
        return False
    try:
        return all(float(r.get("score")) == 50.0 for r in recs)
    except (TypeError, ValueError, AttributeError):
        return False


# Final fix: velocity needs ~10 days of CLEAN NEUTRAL history —
# records produced by the neutral public methodology itself
# (tagged finalfix onward), never the account score_history
# (regime-weighted bucket scores, placeholder 50.0 scars). Until
# a tagged history is fed in, velocity is off by construction.
VELOCITY_MIN_CLEAN_NEUTRAL_DAYS = 10
_NEUTRAL_METHODOLOGIES = {"finalfix-2026-12-23"}


def _clean_neutral_velocity_recs(recs):
    """Tagged-neutral, non-placeholder records, or [] until the
    ~10-day bar is met. Untagged/legacy records never count."""
    clean = [r for r in (recs or [])
             if isinstance(r, dict)
             and r.get("methodology") in _NEUTRAL_METHODOLOGIES
             and r.get("score") != 50.0
             and r.get("date")]
    if len({str(r["date"])[:10] for r in clean}) \
            < VELOCITY_MIN_CLEAN_NEUTRAL_DAYS:
        return []
    return clean


def compute_public_scores(scored_map, canonical_picks=None, *,
                          news_analysis=None, insider_scores=None,
                          rs_ratings=None, score_history=None,
                          exclude_tickers=None):
    """Public Score v1 for every scored NA name.

    scored_map: all_scores' own dict (ticker → {score, sector, tier});
    meta entries are skipped. canonical_picks: ticker → the name's
    pick object from the run's *_all buckets (sector, category and the
    recorded news_adjustment are read from it via pick_utils — never
    raw key access). Returns {ticker: {score_raw, score_public,
    layer_state, engine_source, layer_deltas}}.
    """
    from pick_utils import get_pick_sector, get_pick_category
    from risk_engine import apply_score_velocity_weight

    canonical_picks = canonical_picks or {}
    ticker_adj = (news_analysis or {}).get("ticker_adjustments", {}) or {}
    sector_sent = (news_analysis or {}).get("sector_sentiment", {}) or {}

    exclude = set(exclude_tickers or ())
    # Locked shape coverage gate: RS/insider may sit BESIDE the
    # score only if computed for every scored stock in this run.
    # Dec 23 feed: RS 85/204, insider 14/204 — neither qualifies,
    # so both are off entirely (no adjustment, no context keys).
    _eligible = {t for t, v in (scored_map or {}).items()
                 if t not in exclude and isinstance(v, dict)
                 and v.get("score") is not None}
    _rs_full = bool(_eligible) and rs_ratings is not None and \
        _eligible <= set(rs_ratings)
    _insider_full = bool(_eligible) and insider_scores is not None and \
        _eligible <= set(insider_scores)
    out = {}
    for ticker, v in (scored_map or {}).items():
        if ticker in exclude:
            continue  # ETFs: stock layers never applied (feed fix 2)
        if not isinstance(v, dict) or v.get("score") is None:
            continue  # all_scores meta entries (generated_at, ...)
        raw = round(float(v["score"]), 1)
        pick = canonical_picks.get(ticker) or {}
        yf_sector = get_pick_sector(pick) if pick else v.get("sector")
        category = get_pick_category(pick) if pick else ""

        deltas = {}
        had_data = {"insider": False, "rs": False,
                    "velocity": False, "decay": False}
        running = raw

        # ── News: CONTEXT ONLY (news-out, 2026-12-23) ──
        # Tolulope approved: news delta removed from the live public
        # score, shown beside it. The would-be adjustment + sector
        # headwind ride as news_context; running is untouched, so a
        # flipped news snapshot cannot flip a score or band.
        news_context = None
        if news_analysis is not None:
            adj = pick.get("news_adjustment")
            tadj = ticker_adj.get(ticker, {}) or {}
            if adj is None:
                adj = max(-15, min(15, tadj.get("adjustment", 0) or 0))
            headwind = _news_sector_penalty(yf_sector, sector_sent)
            sentiment = (pick.get("news_sentiment")
                         or tadj.get("news_sentiment"))
            reasons = (pick.get("news_reasons")
                       or tadj.get("reasons") or [])
            if adj or headwind or sentiment not in (None, "NEUTRAL") \
                    or reasons:
                news_context = {
                    "sentiment": sentiment or "NEUTRAL",
                    "news_pressure": adj + headwind,
                    "sector_headwind": headwind,
                    "reasons": list(reasons)[:2],
                    "note": "context only — not in score",
                }

        # ── Insider: OUT of the public score (locked shape) ──
        # Beside-score context only at full coverage (gate above).

        # ── Stages 3–5 on a synthetic copy (live objects untouched) ──
        # reasons / conviction_signals are copied from the real pick:
        # apply_score_decay picks its half-life from their text, so an
        # empty list would silently change the penalty.
        copy_pick = {
            "ticker": ticker,
            "score": running,
            "data": dict(pick.get("data") or {"sector": yf_sector}),
            "pick": dict(pick.get("pick") or
                         ({"category": category} if category else {})),
            "reasons": list(pick.get("reasons") or []),
            "flags": list(pick.get("flags") or []),
            "conviction_signals": list(pick.get("conviction_signals")
                                       or []),
        }

        # ── RS: OUT of the public score (locked shape) ──
        # Beside-score context only at full coverage (gate above).
        # Account picks keep RS + sizing caps untouched.

        # ── Stage 4: velocity OFF until clean neutral history ──
        # Final fix (2026-12-23): velocity off account
        # score_history moved 41/213 scores / 7 verdicts — that
        # history is regime-weighted and placeholder-scarred, not
        # a neutral record. Only >=10 distinct days tagged with
        # the neutral public methodology open the gate (see
        # _clean_neutral_velocity_recs); today's untagged history
        # never does. Decay/age penalty stays removed (review 4).
        # Account path keeps velocity + decay untouched.
        if score_history is not None:
            recs = _clean_neutral_velocity_recs(
                score_history.get(ticker, []) or [])
            if len(recs) >= 3:
                had_data["velocity"] = True
                before = copy_pick["score"]
                apply_score_velocity_weight(
                    [copy_pick], {ticker: recs})
                d = round(copy_pick["score"] - before, 1)
                if d:
                    deltas["velocity"] = d
                running = copy_pick["score"]

        public = round(_clamp100(running), 1)
        pos = any(d > 0 for d in deltas.values())
        neg = any(d < 0 for d in deltas.values())
        if not any(had_data.values()):
            state = "none_available"
        elif pos and neg:
            state = "boost+penalty"
        elif pos:
            state = "boost"
        elif neg:
            state = "penalty"
        else:
            state = "no_touch"

        out[ticker] = {
            "score_raw": raw,
            "score_public": public,
            "layer_state": state,
            "engine_source": "screener",
            "layer_deltas": deltas,
            "news_context": news_context,
            "rs_context": (
                {"rs_rating": (rs_ratings.get(ticker) or {}).get(
                    "rs_rating"),
                 "note": "context only — not in score"}
                if _rs_full else None),
            "insider_context": (
                {"adjustment": (insider_scores.get(ticker) or {}).get(
                    "adjustment"),
                 "note": "context only — not in score"}
                if _insider_full else None),
        }
    return out


def append_public_score_log(payload, path="public_score_log.json"):
    """Append one run's public scores to the durable grading log.

    One block per run ({date, generated_at, scores: [{ticker,
    score_raw, score_public, layer_state}]}), appended in run order;
    a re-save of the same run (same generated_at) is not double
    logged. Starts at go-live — no backfill. Graders resolve each
    date from its blocks the same way outcomes grade picks.
    """
    scores = [{
        "ticker":       r["ticker"],
        "score_raw":    r.get("score_raw"),
        "score_public": r.get("score_public"),
        "layer_state":  r.get("layer_state"),
        "layer_deltas": r.get("layer_deltas") or {},
    } for r in payload.get("names", []) if r.get("scored_today")]
    block = {
        "date":         (payload.get("generated_at") or "")[:10],
        "generated_at": payload.get("generated_at"),
        "scores":       scores,
        "methodology_note": payload.get("methodology_note"),
        "verdict_bands": payload.get("verdict_bands"),
    }
    # Tag from the producing code, unconditionally (review 3).
    block["methodology"] = PUBLIC_SCORE_METHODOLOGY
    try:
        with open(path) as f:
            log = json.load(f)
        if not isinstance(log, dict) or "entries" not in log:
            log = {"entries": []}
    except Exception:
        log = {"entries": []}
    # Change point (feed fix 2, 2026-12-23): recorded once, in the
    # log itself, so no grader can silently compare pre/post scores.
    change_points = log.setdefault("change_points", [])
    for cp_new in (PUBLIC_SCORE_CHANGE_POINT, REVIEW3_CHANGE_POINT,
                   CAPFIX_CHANGE_POINT, REVIEW4_CHANGE_POINT,
                   DIVFIX_CHANGE_POINT, NEWSOUT_CHANGE_POINT,
                   FINALFIX_CHANGE_POINT, LOCKED_CHANGE_POINT,
                   VERDICTDATE_CHANGE_POINT, CALENDAR_CHANGE_POINT,
                   SEP30_CHANGE_POINT):
        key = cp_new.get("methodology") or cp_new.get("date")
        # Legacy feedfix2 entry (Head QA 2026-12-23): the first
        # change point was logged with date+note but no methodology
        # tag, so key-matching appended a duplicate feedfix2 point
        # beside it. Upgrade that entry in place instead.
        legacy = next(
            (cp for cp in change_points if isinstance(cp, dict)
             and not cp.get("methodology")
             and cp.get("date") == cp_new.get("date")
             and str(cp.get("note", "")).startswith("Feed fix 2")),
            None)
        if legacy is not None and key == "feedfix2-2026-12-23":
            legacy["methodology"] = key
            continue
        if not any((cp.get("methodology") or cp.get("date")) == key
                   for cp in change_points if isinstance(cp, dict)):
            change_points.append(dict(cp_new))
    if any(e.get("generated_at") == block["generated_at"]
           for e in log["entries"]):
        with open(path, "w") as f:
            json.dump(log, f, indent=2)
        return path
    log["entries"].append(block)
    with open(path, "w") as f:
        json.dump(log, f, indent=2)
    return path


def build_demo_headlines(articles, scored_tickers, cap=25):
    """Headlines for the Vett landing's live-news demo: from the run's
    OWN fetched article set (news_articles.json, retained by
    news_analyzer), the headlines that mention at least one
    scored-universe ticker. Headlines only — title, source, date and
    the tickers mentioned; no article bodies, source-attributed.

    Mention rule (precision first — a wrong ticker on the demo is
    worse than a missed one):
      - $TICKER cashtags always count;
      - bare symbols count only for tickers of length >= 3, matched
        case-sensitively on word boundaries (headlines print tickers
        uppercase); a .TO name also matches its base symbol, and a
        base symbol shared by a US and a .TO listing attributes to
        both (same company, both scored); the full .TO form itself
        (SU.TO) always counts — the suffix makes it unambiguous;
      - 1–2 letter tickers count ONLY as $cashtags (O, V, C, MA…
        are ordinary words too often to match bare).
    Feed order is preserved (fetch order), titles deduped, capped.
    """
    scored = {t for t in (scored_tickers or []) if t}
    bare_ok = {}
    for t in scored:
        if t.upper().endswith(".TO"):
            bare_ok.setdefault(t, []).append(t)   # full form is unambiguous
            base = t[:-3]
        else:
            base = t
        if len(base) >= 3:
            bare_ok.setdefault(base, []).append(t)
    bare_re = None
    if bare_ok:
        bare_re = re.compile(
            r"\b(" + "|".join(sorted((re.escape(b) for b in bare_ok),
                                     key=len, reverse=True)) + r")\b")
    cash_re = re.compile(r"\$([A-Za-z]{1,5}(?:\.TO)?)\b")

    out, seen = [], set()
    for art in articles or []:
        title = (art.get("title") or "").strip()
        if not title or title in seen:
            continue
        found = set()
        for m in cash_re.finditer(title):
            sym = m.group(1).upper()
            if sym in scored:
                found.add(sym)
            elif sym + ".TO" in scored:
                found.add(sym + ".TO")
        if bare_re is not None:
            for m in bare_re.finditer(title):
                found.update(bare_ok[m.group(1)])
        if not found:
            continue
        seen.add(title)
        out.append({
            "title":   title,
            "source":  art.get("source", ""),
            "date":    art.get("date", ""),
            "tickers": sorted(found),
        })
        if len(out) >= cap:
            break
    return {
        "generated_at":      datetime.now().isoformat(),
        "articles_scanned":  len(articles or []),
        "count":             len(out),
        "headlines":         out,
    }


def build_universe_ngx(ngx_result, full_table=None, history=None):
    """Full NGX universe export from the run's own NGX pass + feed table.

    Scored set, in order of authority:
      1. The run's own all_scored list (brief.ngx) — verbatim scores,
         post price-blend and breadth dampening.
      2. Other names in the day's feed table with enough price history
         for the price blend (>= 50 closes, so the MA50 read exists):
         the read is computed with the engine's own score_ngx_macro +
         blend_price_with_macro, the same construction the Sabi board
         already renders lane-side. The day's breadth dampening is
         applied in the same order run_ngx_screen applies it.
    Everything else is unscored: price + date + plain reason, no score.
    """
    from ngx_screener import NGX_ALL, NGX_SECTOR_MAP, score_ngx_macro
    from ngx_price_engine import blend_price_with_macro
    from ngx_price_tradelines import _build_price_data

    if full_table is None:
        try:
            from ngx_price_tradelines import last_full_table
            full_table = last_full_table()
        except Exception:
            full_table = ({}, None)
    table_rows, table_date = full_table or ({}, None)

    if history is None:
        try:
            with open("ngx_history.json") as f:
                history = json.load(f)
        except Exception:
            history = {}
    history = history or {}

    # The day's market snapshot (the run's own cache) drives the same
    # breadth dampening run_ngx_screen applies to its scored list.
    dampen = False
    try:
        with open("ngx_price_cache.json") as f:
            market = json.load(f).get("prices", {}).get("__market__", {}) \
                .get("data", {})
        dampen = (market.get("adv_dec_ratio") or 0.5) < 0.30
    except Exception:
        market = {}

    regime      = ngx_result.get("macro_regime", "NORMAL")
    macro_score = ngx_result.get("macro_score", 0) or 0
    fx_stress   = ngx_result.get("fx_stress", 0) or 0
    price_mode  = ngx_result.get("data_mode") == "PRICE"

    scored = {}
    for entry in ngx_result.get("all_scored", []) or []:
        ticker = entry.get("ticker")
        if not ticker:
            continue
        pdata = entry.get("price_data") or {}
        price = pdata.get("close")
        pdate = table_date
        if price is None:
            series = history.get(ticker.replace(".LG", ""), [])
            if series:
                pdate, price = series[-1][0], series[-1][1]
        scored[ticker] = _row(
            ticker, "NGX", True, score=entry.get("score"),
            band=ngx_band(entry.get("score")),
            sector=entry.get("sector"), price=price, price_date=pdate)

    universe = set(scored) | set(NGX_ALL)
    for sym in table_rows:
        universe.add(sym.upper() + ".LG")

    rows = []
    for ticker in sorted(universe):
        if ticker in scored:
            rows.append(scored[ticker])
            continue
        sym    = ticker.replace(".LG", "")
        trow   = table_rows.get(sym)
        series = history.get(sym, [])
        price  = trow.get("close") if trow else None
        pdate  = table_date if trow else None
        if price is None and series:
            pdate, price = series[-1][0], series[-1][1]

        if price_mode and trow and len(series) >= 50:
            pdata = _build_price_data(trow, table_date, series)
            macro, _, _ = score_ngx_macro(ticker, 2, regime,
                                          macro_score, fx_stress)
            if dampen:
                macro = max(0, round(macro * 0.90, 1))
            blended, _ = blend_price_with_macro(macro, pdata, ticker)
            rows.append(_row(
                ticker, "NGX", True, score=blended,
                band=ngx_band(blended),
                sector=NGX_SECTOR_MAP.get(ticker, "unknown"),
                price=pdata.get("close"), price_date=table_date))
        elif not trow:
            rows.append(_row(ticker, "NGX", False, price=price,
                             price_date=pdate,
                             reason_code="no_price_today",
                             reason_detail="Not in today's NGX price list"))
        elif not price_mode:
            rows.append(_row(ticker, "NGX", False, price=price,
                             price_date=pdate,
                             reason_code="no_score_today",
                             reason_detail="Price feed inactive in this run"))
        else:
            rows.append(_row(ticker, "NGX", False, price=price,
                             price_date=pdate,
                             reason_code="insufficient_history",
                             reason_detail=f"Only {len(series)} sessions of "
                                           "price history so far — a scored "
                                           "read needs 50"))

    rows.sort(key=lambda r: (not r["scored_today"],
                             -(r["score"] or 0), r["ticker"]))
    return {
        "market":        "NGX",
        "generated_at":  datetime.now().isoformat(),
        "price_date":    table_date,
        "universe_size": len(rows),
        "scored_count":  sum(1 for r in rows if r["scored_today"]),
        "unscored_count": sum(1 for r in rows if not r["scored_today"]),
        "names":         rows,
    }


def write_universe_file(payload, path):
    with open(path, "w") as f:
        json.dump(payload, f, indent=2)
    return path


def split_by_methodology(log):
    """Split public-score log blocks by methodology TAG (review 3).

    Returns {methodology: [blocks]} in first-seen order. Untagged
    legacy blocks group under LEGACY_METHODOLOGY. Graders must never
    pool across tags; the calendar date is not a split key (a run can
    check out older code and produce a new-date/old-method block).
    """
    out = {}
    for block in (log or {}).get("entries", []) or []:
        if not isinstance(block, dict):
            continue
        out.setdefault(block.get("methodology") or LEGACY_METHODOLOGY,
                       []).append(block)
    return out
