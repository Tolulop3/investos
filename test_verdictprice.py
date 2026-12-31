"""Verdict close price + grader (2026-12-31). No scoring change."""
import json, os, sys, tempfile
from datetime import datetime, timezone
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from universe_publish import apply_daily_verdict
from verdict_grader import grade, episodes, add_trading_days
from datetime import date

def _feed(names):
    return {"generated_at": "2026-12-30T21:00:00+00:00",
            "methodology": "locked-2026-12-23",
            "methodology_note": "note", "universe_size": len(names),
            "scored_count": len(names), "unscored_count": 0,
            "names": names}

def test_close_price_saved_with_verdict():
    with tempfile.TemporaryDirectory() as d:
        row = {"ticker": "AAA", "scored_today": True, "score": 90.0,
               "band": "Investigate", "tier": None,
               "price": 123.45, "price_date": "2026-12-30"}
        f = apply_daily_verdict(
            _feed([row]), os.path.join(d, "verdict_snapshot.json"),
            now=datetime(2026, 12, 30, 22, 0, tzinfo=timezone.utc),
            seed_path=None,
            log_path=os.path.join(d, "verdict_log.jsonl"),
            score_log_path=os.path.join(d, "public_score_log.json"))
        log = [json.loads(l) for l in
               open(os.path.join(d, "verdict_log.jsonl"))]
        assert log[0]["close_price"] == 123.45
        assert f["names"][0]["verdict_close_price"] == 123.45

ROWS = [
    {"date": "2026-12-23", "ticker": "AAA", "verdict": "Investigate",
     "verdict_score": 90, "close_price": 100.0},
    {"date": "2026-12-24", "ticker": "AAA", "verdict": "Investigate",
     "verdict_score": 91, "close_price": 101.0},   # repeat, not counted
    {"date": "2026-12-28", "ticker": "AAA", "verdict": "Watch",
     "verdict_score": 70, "close_price": 102.0},
    {"date": "2026-12-29", "ticker": "AAA", "verdict": "Pass",
     "verdict_score": 40, "close_price": 103.0},
]

def test_repeats_collapsed_watch_ungraded():
    eps = episodes(ROWS)
    assert [e["verdict"] for e in eps] == ["Investigate", "Watch", "Pass"]
    rep = grade(ROWS, {})
    assert rep["pending"] == 2 and rep["summary"]["all_graded"]["graded"] == 0

def test_grading_excess_vs_market():
    # AAA Investigate 2026-12-23 -> exit 20 trading days later
    exit_d = add_trading_days("US", date(2026, 12, 23), 20).isoformat()
    exit_p = add_trading_days("US", date(2026, 12, 29), 20).isoformat()
    prices = {"AAA": {"2026-12-23": 100.0, exit_d: 110.0,
                      "2026-12-29": 103.0, exit_p: 103.0},
              "SPY": {"2026-12-23": 100.0, exit_d: 105.0,
                      "2026-12-29": 100.0, exit_p: 110.0}}
    rep = grade(ROWS, prices)
    inv = rep["summary"]["Investigate"]
    pas = rep["summary"]["Pass"]
    assert inv["graded"] == 1 and inv["correct"] == 1  # +10 vs +5
    assert pas["graded"] == 1 and pas["correct"] == 1  # 0 vs +10
    assert rep["pending"] == 0


def test_split_adjusted_both_ends():
    # 2:1 split after verdict: raw saved close 100, adjusted
    # entry 50, adjusted exit 55 -> +10%, not a -45% "crash".
    exit_d = add_trading_days("US", date(2026, 12, 23), 20).isoformat()
    prices = {"AAA": {"2026-12-23": 50.0, exit_d: 55.0},
              "SPY": {"2026-12-23": 100.0, exit_d: 100.0}}
    rep = grade(ROWS[:1], prices)
    g = rep["graded_episodes"][0]
    assert g["entry_close"] == 100.0  # raw, audit only
    assert g["entry_close_adjusted"] == 50.0
    assert g["stock_return_pct"] == 10.0
    assert g["outcome"] == "correct"

def test_no_raw_entry_fallback():
    # Adjusted entry missing -> pending, never grade raw vs adjusted.
    exit_d = add_trading_days("US", date(2026, 12, 23), 20).isoformat()
    prices = {"AAA": {exit_d: 55.0},
              "SPY": {"2026-12-23": 100.0, exit_d: 100.0}}
    rep = grade(ROWS[:1], prices)
    assert rep["pending"] == 1
    assert rep["summary"]["all_graded"]["graded"] == 0
    assert "adjusted entry" in rep["pending_episodes"][0]["pending_reason"]
