"""News-out regression tests (Tolulope approved, 2026-12-23).

News delta removed from live public score; news_context beside it.
Stability: a flipped news snapshot flips 0 scores/bands.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from universe_publish import (compute_public_scores, build_universe_na,
                              PUBLIC_SCORE_METHODOLOGY,
                              NEWSOUT_CHANGE_POINT, DIVFIX_CHANGE_POINT)

SCORED = {"AAA": {"score": 72.0, "sector": "Energy"},
          "BBB": {"score": 48.0, "sector": "Financials"}}
NEWS_A = {"ticker_adjustments": {
              "AAA": {"adjustment": -15, "news_sentiment": "BEARISH",
                      "reasons": ["oil shock"]},
              "BBB": {"adjustment": 15, "news_sentiment": "BULLISH",
                      "reasons": ["rate cut"]}},
          "sector_sentiment": {"OIL": {"net_score": -400}}}
NEWS_B = {"ticker_adjustments": {  # exact flip
              "AAA": {"adjustment": 15, "news_sentiment": "BULLISH",
                      "reasons": ["oil rally"]},
              "BBB": {"adjustment": -15, "news_sentiment": "BEARISH",
                      "reasons": ["bank stress"]}},
          "sector_sentiment": {"OIL": {"net_score": 400}}}

def test_news_flip_stability_zero():
    a = compute_public_scores(SCORED, {}, news_analysis=NEWS_A)
    b = compute_public_scores(SCORED, {}, news_analysis=NEWS_B)
    for t in SCORED:
        assert a[t]["score_public"] == b[t]["score_public"] == SCORED[t]["score"]
        assert "news" not in a[t]["layer_deltas"]
        assert "news" not in b[t]["layer_deltas"]

def test_news_context_beside_score():
    a = compute_public_scores(SCORED, {}, news_analysis=NEWS_A)
    ctx = a["AAA"]["news_context"]
    assert ctx["sentiment"] == "BEARISH"
    assert ctx["news_pressure"] == -27  # -15 ticker + -12 headwind, context only
    assert ctx["sector_headwind"] == -12
    assert "not in score" in ctx["note"]
    quiet = compute_public_scores(SCORED, {}, news_analysis={})
    assert quiet["AAA"]["news_context"] is None

def test_methodology_tag_and_change_point():
    assert PUBLIC_SCORE_METHODOLOGY == "finalfix-2026-12-23"
    # Literal: newsout tag must not follow the finalfix bump.
    assert NEWSOUT_CHANGE_POINT["methodology"] == "newsout-2026-12-23"
    assert DIVFIX_CHANGE_POINT["methodology"] == "divfix-2026-12-23"

def test_feed_row_carries_context_etf_facts_only_clean():
    pub = compute_public_scores(SCORED, {}, news_analysis=NEWS_A)
    screener = {"universe_prices": {}, "dropped": {}, "failed_tickers": []}
    out = build_universe_na(screener, scored_map=SCORED, public_scores=pub,
                            etf_scored=[], known_etf_tickers={"BBB"})
    rows = {r["ticker"]: r for r in out["names"]}
    assert rows["AAA"]["news_context"]["sentiment"] == "BEARISH"
    assert rows["AAA"]["score"] == 72.0
    assert "news_context" not in rows["BBB"]  # ETF facts-only: no score keys
    assert rows["BBB"]["score"] is None
