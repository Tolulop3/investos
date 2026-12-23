"""
Regression tests — feed fix 2 (external review, 2026-12-23).

Covers the three defects in the Dec 23 feed fix (d16cf12/bedcb7d):
  1. Earnings adjustment must lower the public score: bucket score
     wins where present; public_raw only for names without a bucket
     score (old max-wins union inflated 35 names 1-2 pts).
  2. Hard-filter reason kept as `caution` on scored names
     (NVDA drawdown, TSLA/SHOP P/E) in the feed / lookup data.
  3. ETF-engine score wins; stock layers never applied to ETFs
     (VOO/QQQ/XEQT.TO/VFV.TO were exposed via public_raw).
Plus: Dec 23 change point in the public score log, lookup majors.

Run: python3 test_feedfix2.py
"""

import json
import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from universe_publish import (union_all_scores, build_universe_na,
                              compute_public_scores,
                              append_public_score_log)

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS {name}")
    else:
        FAIL += 1
        print(f"  FAIL {name} {detail}")


# ── 1. Bucket wins; earnings adjustment can lower ───────────────────
print("1. union_all_scores — bucket wins over public_raw")
merged = union_all_scores(
    bucket_entries=[("AAA", 70.0, "Tech"),      # earnings-lowered
                    ("AAA", 68.0, "Tech"),      # second bucket, lower
                    ("BBB", 82.0, "Energy")],
    public_raw_scores={
        "AAA": {"score": 72.0, "sector": "Tech", "caution": None},
        "NVDA": {"score": 61.5, "sector": "Tech",
                 "caution": "Drawdown 44.56% exceeds 40.0% limit"},
    })
check("earnings-lowered bucket score stands (70, not raw 72)",
      merged["AAA"]["score"] == 70.0, merged.get("AAA"))
check("raw-only name is scored", merged["NVDA"]["score"] == 61.5)
check("raw-only caution carried",
      "Drawdown" in (merged["NVDA"]["caution"] or ""))
check("bucket name caution is None", merged["BBB"]["caution"] is None)

# ── 2. Caution reaches the feed row ─────────────────────────────────
print("2. build_universe_na — caution on scored names")
screener = {"universe_prices": {"NVDA": {"price": 134.93,
                                         "price_date": "2026-12-22"}},
            "dropped": {"NVDA": {"stage": "hard_filter",
                                 "reason": "TFSA: Drawdown exceeds"}},
            "failed_tickers": []}
payload = build_universe_na(
    screener,
    scored_map={"NVDA": {"score": 61.5, "sector": "Tech",
                         "caution": "Drawdown 44.56% exceeds 40.0% limit"}},
    public_scores={"NVDA": {"score_raw": 61.5, "score_public": 59.0,
                            "layer_state": "penalty",
                            "engine_source": "screener"}})
row = payload["names"][0]
check("scored despite hard filter", row["scored_today"] is True)
check("caution present on feed row",
      row.get("caution") == "Drawdown 44.56% exceeds 40.0% limit", row)
check("reason fields stay None on scored row",
      row["reason_code"] is None and row["reason_detail"] is None)

# ── 3. ETF score wins; no stock layers ──────────────────────────────
print("3. ETF override + layer exclusion")
payload = build_universe_na(
    {"universe_prices": {}, "dropped": {}, "failed_tickers": []},
    scored_map={"VOO": {"score": 80.0, "sector": "ETF_US",
                        "caution": None},
                "XOM": {"score": 77.0, "sector": "Energy",
                        "caution": None}},
    public_scores={"VOO": {"score_raw": 80.0, "score_public": 85.0,
                           "layer_state": "boost",
                           "engine_source": "screener"}},
    etf_scored=[{"ticker": "VOO", "score": 24.0, "category": "CORE",
                 "sector_signal": None, "price": 669.57},
                {"ticker": "XOM", "score": 10.0, "category": "SIGNAL",
                 "sector_signal": "OIL_PRODUCERS", "price": 120.0}])
rows = {r["ticker"]: r for r in payload["names"]}
check("VOO carries ETF score, not stock score",
      rows["VOO"]["score"] == 24.0, rows.get("VOO"))
check("VOO engine_source etf_engine, no layers",
      rows["VOO"]["engine_source"] == "etf_engine"
      and rows["VOO"]["layer_state"] == "none_available"
      and rows["VOO"]["score_public"] == rows["VOO"]["score_raw"] == 24.0)
check("SIGNAL stock XOM not overridden",
      rows["XOM"]["score"] == 77.0
      and rows["XOM"]["engine_source"] == "screener", rows.get("XOM"))

pub = compute_public_scores(
    {"VOO": {"score": 80.0, "sector": "ETF_US"},
     "AAA": {"score": 70.0, "sector": "Tech"}},
    {}, news_analysis={"ticker_adjustments": {"VOO": {"adjustment": 10},
                                              "AAA": {"adjustment": 5}},
                       "sector_sentiment": {}},
    exclude_tickers={"VOO"})
check("compute_public_scores excludes ETFs entirely", "VOO" not in pub)
check("non-ETF still layer-adjusted", pub["AAA"]["score_public"] == 75.0)

# ── 6. Change point in public score log ─────────────────────────────
print("6. public score log change point")
with tempfile.TemporaryDirectory() as td:
    path = os.path.join(td, "public_score_log.json")
    with open(path, "w") as f:
        json.dump({"entries": [{"date": "2026-12-22",
                                "generated_at": "2026-12-22T21:10:18",
                                "scores": []}]}, f)
    block_payload = {"generated_at": "2026-12-23T21:10:18",
                     "names": [{"ticker": "NVDA", "scored_today": True,
                                "score_raw": 61.5, "score_public": 59.0,
                                "layer_state": "penalty"}]}
    append_public_score_log(block_payload, path=path)
    append_public_score_log(block_payload, path=path)  # idempotent
    log = json.load(open(path))
    cps = [c for c in log.get("change_points", [])
           if c.get("date") == "2026-12-23"]
    check("change point recorded exactly once", len(cps) == 1, log.keys())
    check("pre/post not comparable stated",
          "not comparable" in cps[0]["note"])
    check("no double-logged block", len(log["entries"]) == 2)
    check("post-change block carries methodology",
          log["entries"][-1].get("methodology") == "feedfix2-2026-12-23")

# ── Lookup majors ────────────────────────────────────────────────────
print("Lookup majors list")
from stock_screener import LOOKUP_ONLY_TICKERS
for t in ("AMD", "NFLX", "COIN", "GME", "GOOG", "DIS", "BA", "AMC"):
    check(f"{t} in lookup majors", t in LOOKUP_ONLY_TICKERS)

print(f"\n{PASS} passed, {FAIL} failed")
sys.exit(1 if FAIL else 0)
