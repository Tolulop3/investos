"""Verdict dated by price_date (2026-12-24 fix, freeze untouched)."""
import json, os, tempfile
from datetime import datetime, timezone
from universe_publish import apply_daily_verdict

def _feed(score, price_date, gen):
    band = "Investigate" if score >= 85 else "Watch" if score >= 60 else "Pass"
    return {"generated_at": gen, "methodology": "locked-2026-12-23",
            "methodology_note": "note", "names": [
                {"ticker": "AAA", "scored_today": True, "score": score,
                 "band": band, "tier": None, "price_date": price_date},
                {"ticker": "ETF1", "scored_today": False, "score": None,
                 "band": None, "tier": None, "price_date": price_date}]}

def _run(d, feed, now):
    return apply_daily_verdict(
        feed, os.path.join(d, "verdict_snapshot.json"), now=now,
        seed_path=None, log_path=os.path.join(d, "verdict_log.jsonl"),
        score_log_path=os.path.join(d, "public_score_log.json"))

def _log(d):
    p = os.path.join(d, "verdict_log.jsonl")
    return [json.loads(x) for x in open(p)] if os.path.exists(p) else []

# Dec 24 2026 is a 13:00 ET early close on both markets
# (exchange_calendar.py): 18:00 UTC is at the close, too early;
# 18:30 UTC is >=30 min after it, eligible. The old fixed
# 16:30 Toronto clock waited 3 hours past this close.
AT_CLOSE = datetime(2026, 12, 24, 18, 0, tzinfo=timezone.utc)
ELIGIBLE = datetime(2026, 12, 24, 18, 30, tzinfo=timezone.utc)

def test_not_before_30min_after_close_then_publishes():
    with tempfile.TemporaryDirectory() as d:
        f = _run(d, _feed(88.2, "2026-12-24", "2026-12-24T18:00:00+00:00"), AT_CLOSE)
        r = f["names"][0]
        assert r["verdict"] is None and r["pending"] is True
        assert _log(d) == []
        f = _run(d, _feed(88.2, "2026-12-24", "2026-12-24T18:30:00+00:00"), ELIGIBLE)
        r = f["names"][0]
        assert (r["verdict"], r["verdict_score"], r["verdict_date"], r["pending"]) == \
            ("Investigate", 88.2, "2026-12-24", False)
        assert f["names"][1]["verdict"] is None  # ETF facts-only
        rows = _log(d)
        # Fixture feed carries no price, so close_price is None
        # (2026-12-31 verdict-price field; never guessed).
        assert rows == [{"date": "2026-12-24", "ticker": "AAA",
                         "verdict": "Investigate", "verdict_score": 88.2,
                         "close_price": None,
                         "methodology": "locked-2026-12-23"}]

def test_holiday_dec25_no_false_verdict():
    with tempfile.TemporaryDirectory() as d:
        _run(d, _feed(88.2, "2026-12-24", "2026-12-24T18:30:00+00:00"), ELIGIBLE)
        # Simulated Dec 25 evening run: prices still Dec 24, live
        # score moved; verdict must hold Dec 24, never date Dec 25.
        f = _run(d, _feed(40.0, "2026-12-24", "2026-12-25T21:00:00+00:00"),
                 datetime(2026, 12, 25, 21, 0, tzinfo=timezone.utc))
        r = f["names"][0]
        assert (r["verdict"], r["verdict_score"], r["verdict_date"]) == \
            ("Investigate", 88.2, "2026-12-24")
        assert r["score"] == 40.0 and r["pending"] is False
        assert len(_log(d)) == 1  # once per price date

def test_holiday_run_publishes_prior_price_date_if_missed():
    with tempfile.TemporaryDirectory() as d:
        # Dec 24 evening run missed entirely; first eligible run is
        # Dec 25 morning. Verdict publishes dated Dec 24.
        f = _run(d, _feed(64.0, "2026-12-24", "2026-12-25T11:00:00+00:00"),
                 datetime(2026, 12, 25, 11, 0, tzinfo=timezone.utc))
        r = f["names"][0]
        assert (r["verdict"], r["verdict_date"]) == ("Watch", "2026-12-24")
        assert [x["date"] for x in _log(d)] == ["2026-12-24"]

def test_late_run_after_midnight_publishes_prior_price_date():
    with tempfile.TemporaryDirectory() as d:
        # Dec 29 05:30 UTC = Dec 29 00:30 Toronto; price_date Dec 28.
        f = _run(d, _feed(50.0, "2026-12-28", "2026-12-29T05:30:00+00:00"),
                 datetime(2026, 12, 29, 5, 30, tzinfo=timezone.utc))
        r = f["names"][0]
        assert (r["verdict"], r["verdict_date"], r["pending"]) == \
            ("Pass", "2026-12-28", False)

def test_intraday_holds_prior_verdict_pending_new():
    with tempfile.TemporaryDirectory() as d:
        _run(d, _feed(88.2, "2026-12-24", "2026-12-24T18:30:00+00:00"), ELIGIBLE)
        # Dec 28 intraday: new price date, live score crashed;
        # held verdict + verdict_score carried, pending False
        # (v1.0.3: pending only if never had a verdict),
        # next_verdict_pending True.
        f = _run(d, _feed(40.0, "2026-12-28", "2026-12-28T16:00:00+00:00"),
                 datetime(2026, 12, 28, 16, 0, tzinfo=timezone.utc))
        r = f["names"][0]
        assert (r["verdict"], r["verdict_score"], r["verdict_date"]) == \
            ("Investigate", 88.2, "2026-12-24")
        assert r["pending"] is False
        assert r["next_verdict_pending"] is True
        assert f["verdict_bands"]["verdict_pending"] == 0
        assert f["verdict_bands"]["next_verdict_pending"] == 1
        assert len(_log(d)) == 1

def test_old_snapshot_migrates_with_provable_score_and_backfills_log():
    with tempfile.TemporaryDirectory() as d:
        snap = os.path.join(d, "verdict_snapshot.json")
        json.dump({"verdict_date": "2026-12-23",
                   "verdict_as_of": "2026-12-24T01:16:25.320434",
                   "methodology": "locked-2026-12-23",
                   "bands": {"AAA": "Watch"}, "tiers": {"AAA": "60-84"}},
                  open(snap, "w"))
        json.dump({"entries": [{
            "generated_at": "2026-12-24T01:16:25.320434",
            "scores": [{"ticker": "AAA", "score_public": 79.0}]}]},
            open(os.path.join(d, "public_score_log.json"), "w"))
        f = _run(d, _feed(88.2, "2026-12-24", "2026-12-24T17:39:00+00:00"),
                 datetime(2026, 12, 24, 17, 39, tzinfo=timezone.utc))
        r = f["names"][0]
        assert (r["verdict"], r["verdict_score"], r["verdict_date"]) == \
            ("Watch", 79.0, "2026-12-23")
        assert r["pending"] is False
        assert r["next_verdict_pending"] is True
        assert _log(d) == [{"date": "2026-12-23", "ticker": "AAA",
                            "verdict": "Watch", "verdict_score": 79.0,
                            "close_price": None,
                            "methodology": "locked-2026-12-23"}]
