"""
Regression tests — feed fix 2 + review 3 (external review, 2026-12-23).

Pytest functions (review 3 item 5: into CI, no sys.exit).

Feed fix 2:
  1. Earnings adjustment lowers via patched data; review 4:
     neutral public_raw wins, bucket is fallback.
  2. Hard-filter reason kept as `caution` on scored names.
  3. ETF-engine score wins; stock layers never applied to ETFs.
Review 3:
  3. ETF the ETF engine did not score = facts only, no verdict.
  4. Change-point split on methodology tag, not date.
  6. Price-date guard: info price dated by regularMarketTime,
     never paired with an older history bar's date.
  1. layer_deltas published on feed rows + log blocks.
Cap fix (2026-12-23, Tolulope "ok fix"):
  Public score applies no account SWING sizing cap and no velocity
  off all-50.0 placeholder score_history; account path unchanged.
"""

import datetime as _dt
import json
import os
import sys
from zoneinfo import ZoneInfo

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from universe_publish import (union_all_scores, build_universe_na,
                              compute_public_scores,
                              append_public_score_log,
                              split_by_methodology,
                              PUBLIC_SCORE_METHODOLOGY,
                              LEGACY_METHODOLOGY)


def test_neutral_public_wins_bucket_fallback():
    merged = union_all_scores(
        bucket_entries=[("AAA", 70.0, "Tech"), ("AAA", 68.0, "Tech"),
                        ("BBB", 82.0, "Energy")],
        public_raw_scores={
            "AAA": {"score": 72.0, "sector": "Tech", "caution": None},
            "NVDA": {"score": 61.5, "sector": "Tech",
                     "caution": "Drawdown 44.56% exceeds 40.0% limit"}})
    # Review 4: neutral-weight public_raw (72) wins over
    # regime-weighted bucket (70); earnings already in data.
    assert merged["AAA"]["score"] == 72.0
    assert merged["NVDA"]["score"] == 61.5
    assert "Drawdown" in merged["NVDA"]["caution"]
    assert merged["BBB"]["caution"] is None


def test_caution_on_scored_row():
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
                                "layer_deltas": {"news": -2.5},
                                "engine_source": "screener"}})
    row = payload["names"][0]
    assert row["scored_today"] is True
    assert row["caution"] == "Drawdown 44.56% exceeds 40.0% limit"
    assert row["reason_code"] is None and row["reason_detail"] is None
    assert row["layer_deltas"] == {"news": -2.5}


def test_etf_engine_score_wins_no_stock_layers():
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
    # Locked shape: every ETF facts-only, even ETF-engine scored.
    assert rows["VOO"]["score"] is None and rows["VOO"]["band"] is None
    assert rows["VOO"]["engine_source"] == "etf_engine"
    assert rows["VOO"]["reason_code"] == "etf_facts_only"
    assert "score_public" not in rows["VOO"]
    assert rows["XOM"]["score"] == 77.0
    assert rows["XOM"]["engine_source"] == "screener"

    pub = compute_public_scores(
        {"VOO": {"score": 80.0, "sector": "ETF_US"},
         "AAA": {"score": 70.0, "sector": "Tech"}},
        {}, news_analysis={"ticker_adjustments": {"VOO": {"adjustment": 10},
                                                  "AAA": {"adjustment": 5}},
                           "sector_sentiment": {}},
        exclude_tickers={"VOO"})
    assert "VOO" not in pub
    # News-out (2026-12-23): news no longer moves the public score;
    # the +5 adjustment ships as context beside it (QA sweep fix
    # of this stale pre-newsout assertion).
    assert pub["AAA"]["score_public"] == 70.0
    assert "news" not in pub["AAA"]["layer_deltas"]
    assert pub["AAA"]["news_context"]["news_pressure"] == 5


def test_etf_engine_unscored_facts_only_no_verdict():
    """Review 3 item 3: SPY-style gap — known ETF, ETF engine silent."""
    payload = build_universe_na(
        {"universe_prices": {"SPY": {"price": 728.7,
                                     "price_date": "2026-12-22"}},
         "dropped": {}, "failed_tickers": []},
        scored_map={"SPY": {"score": 42.1, "sector": "ETF",
                            "caution": None},
                    "AAA": {"score": 70.0, "sector": "Tech",
                            "caution": None}},
        public_scores={"SPY": {"score_raw": 42.1, "score_public": 42.1,
                               "layer_state": "no_touch",
                               "engine_source": "screener"}},
        etf_scored=[],
        known_etf_tickers={"SPY"})
    rows = {r["ticker"]: r for r in payload["names"]}
    spy = rows["SPY"]
    assert spy["scored_today"] is False
    assert spy["score"] is None and spy["band"] is None
    assert spy["tier"] is None
    assert "score_raw" not in spy and "score_public" not in spy
    assert spy["price"] == 728.7 and spy["price_date"] == "2026-12-22"
    assert spy["reason_code"] == "etf_facts_only"
    assert "no verdict" in spy["caution"]
    assert rows["AAA"]["scored_today"] is True
    assert payload["scored_count"] == 1
    assert payload["unscored_count"] == 1


def test_change_point_split_on_methodology_tag_not_date(tmp_path):
    """Review 3 item 4: tag from producing code, never the date."""
    path = str(tmp_path / "public_score_log.json")
    with open(path, "w") as f:
        json.dump({"entries": [
            {"date": "2026-12-22", "generated_at": "2026-12-22T21:10:18",
             "scores": []},
            # New date, old code (the Dec 23 01:09 UTC run): must NOT
            # group with the new methodology.
            {"date": "2026-12-23", "generated_at": "2026-12-23T01:09:50",
             "methodology": LEGACY_METHODOLOGY, "scores": []}]}, f)
    block_payload = {"generated_at": "2026-12-23T21:10:18",
                     "names": [{"ticker": "NVDA", "scored_today": True,
                                "score_raw": 61.5, "score_public": 59.0,
                                "layer_state": "penalty",
                                "layer_deltas": {"news": -2.5}}]}
    append_public_score_log(block_payload, path=path)
    append_public_score_log(block_payload, path=path)  # idempotent
    log = json.load(open(path))
    assert len(log["entries"]) == 3
    assert log["entries"][-1]["methodology"] == PUBLIC_SCORE_METHODOLOGY
    assert log["entries"][-1]["scores"][0]["layer_deltas"] == {"news": -2.5}
    groups = split_by_methodology(log)
    assert len(groups[LEGACY_METHODOLOGY]) == 2
    assert len(groups[PUBLIC_SCORE_METHODOLOGY]) == 1
    cps = {c.get("methodology") for c in log["change_points"]}
    assert PUBLIC_SCORE_METHODOLOGY in cps
    assert "capfix-2026-12-23" in cps
    assert "review3-2026-12-23" in cps
    assert "feedfix2-2026-12-23" in cps


def test_price_date_guard_no_session_slip():
    """Review 3 item 6: Dec 22 close must not carry a Dec 21 date."""
    from stock_screener import resolve_price_date
    ts = _dt.datetime(2026, 12, 22, 16, 0,
                      tzinfo=ZoneInfo("America/New_York")).timestamp()
    info = {"regularMarketPrice": 1418.26, "regularMarketTime": ts,
            "exchangeTimezoneName": "America/New_York"}
    assert resolve_price_date(info, "2026-12-21", 1418.26,
                              1532.54) == "2026-12-22"
    # Info price, no timestamp, differs from last close: unknown,
    # never the older bar's date.
    info2 = {"regularMarketPrice": 1418.26}
    assert resolve_price_date(info2, "2026-12-21", 1418.26,
                              1532.54) is None
    # Price IS the last close: history date stands.
    assert resolve_price_date({}, "2026-12-21", 1532.54,
                              1532.54) == "2026-12-21"


def test_lookup_majors_present():
    from stock_screener import LOOKUP_ONLY_TICKERS
    for t in ("AMD", "NFLX", "COIN", "GME", "GOOG", "DIS", "BA", "AMC"):
        assert t in LOOKUP_ONLY_TICKERS


def _swing_pick(ticker, score):
    return {"ticker": ticker, "score": score,
            "data": {"sector": "Technology"},
            "pick": {"category": "SWING"},
            "reasons": [], "flags": [], "conviction_signals": []}


def test_public_score_no_sizing_cap_account_unchanged():
    """MPWR class: SWING + RS 89 must not cap the public score at
    50 (or 85); the account function still caps by default."""
    from intelligence_layers import apply_rs_to_picks
    rs = {"MPWR": {"rs_rating": 89}, "AAA": {"rs_rating": 50}}
    pub = compute_public_scores(
        {"MPWR": {"score": 85.8, "sector": "Technology"},
         "AAA": {"score": 90.0, "sector": "Technology"}},
        {"MPWR": _swing_pick("MPWR", 62),
         "AAA": _swing_pick("AAA", 90)},
        rs_ratings=rs)
    # Locked shape: RS out of the public score entirely; full
    # coverage (2/2) puts it beside the score as context only.
    assert pub["MPWR"]["score_public"] == 85.8
    assert pub["MPWR"]["layer_deltas"] == {}
    assert pub["MPWR"]["rs_context"]["rs_rating"] == 89
    assert pub["AAA"]["score_public"] == 90.0
    # Account path unchanged: default still applies both caps.
    acct = apply_rs_to_picks([_swing_pick("MPWR", 85.8),
                              _swing_pick("AAA", 90.0)], rs)
    by_ticker = {p["ticker"]: p["score"] for p in acct}
    assert by_ticker == {"MPWR": 50, "AAA": 85}


def test_no_velocity_off_placeholder_history():
    """BBIO class: 3 records all 50.0 = placeholder, no boost.
    Final fix: genuine but UNTAGGED account history also gets no
    velocity -- only >=10 days clean neutral tagged history does."""
    today = _dt.date.today()
    def rec(days_ago, score):
        return {"date": (today - _dt.timedelta(days=days_ago))
                .isoformat(), "score": score, "price": 88.78}
    pub = compute_public_scores(
        {"BBIO": {"score": 80.3, "sector": "Healthcare"},
         "REAL": {"score": 80.0, "sector": "Healthcare"}},
        {},
        score_history={
            "BBIO": [rec(2, 50.0), rec(1, 50.0), rec(0, 50.0)],
            "REAL": [rec(3, 50.0), rec(2, 52.0), rec(1, 55.0),
                     rec(0, 60.0)]})  # review 4: 50.0 stripped,
    # velocity off the 3 real records only
    assert "velocity" not in pub["BBIO"]["layer_deltas"]
    assert pub["BBIO"]["score_public"] == 80.3
    assert "velocity" not in pub["REAL"]["layer_deltas"]
    assert pub["REAL"]["score_public"] == 80.0
