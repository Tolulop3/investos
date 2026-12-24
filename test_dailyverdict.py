"""Daily verdict hold + yield headline/cleaned (2026-12-23 evening)."""
import json, os, tempfile
from datetime import datetime, timezone
from universe_publish import apply_daily_verdict
from yield_audit import apply_corrected_yields

def _feed(band, gen, price_date="2026-12-23"):
    return {"generated_at": gen, "methodology": "locked-2026-12-23",
            "methodology_note": "note", "names": [
                {"ticker": "AAA", "scored_today": True, "score": 90.0,
                 "band": band, "tier": "85-100", "price_date": price_date},
                {"ticker": "ETF1", "scored_today": False, "score": None,
                 "band": None, "tier": None, "price_date": price_date}]}

def test_after_close_sets_then_intraday_holds():
    with tempfile.TemporaryDirectory() as d:
        snap = os.path.join(d, "verdict_snapshot.json")
        # 21:30 UTC Dec 23 = 16:30 Toronto, >=30 min after close
        f1 = apply_daily_verdict(_feed("Investigate", "2026-12-23T21:00:00+00:00"),
                                 snap, now=datetime(2026,12,23,21,30,tzinfo=timezone.utc),
                                 seed_path=None, log_path=os.path.join(d, "verdict_log.jsonl"), score_log_path=os.path.join(d, "public_score_log.json"))
        assert f1["names"][0]["band"] == "Investigate"
        # intraday next morning: score fell, band held, labelled
        f2 = _feed("Pass", "2026-12-24T16:00:00+00:00", "2026-12-24"); f2["names"][0]["score"] = 40.0
        f2 = apply_daily_verdict(f2, snap, now=datetime(2026,12,24,16,0,tzinfo=timezone.utc),
                                 seed_path=None, log_path=os.path.join(d, "verdict_log.jsonl"), score_log_path=os.path.join(d, "public_score_log.json"))
        r = f2["names"][0]
        assert r["band"] == "Investigate" and r["score"] == 40.0
        assert r["verdict_date"] == "2026-12-23"
        assert r["score_as_of"].startswith("2026-12-24")
        assert f2["verdict_bands"]["counts"]["Investigate"] == 1
        # second after-close same day does not overwrite (once daily)
        f3 = apply_daily_verdict(_feed("Pass", "2026-12-23T23:00:00+00:00"),
                                 snap, now=datetime(2026,12,23,23,0,tzinfo=timezone.utc),
                                 seed_path=None, log_path=os.path.join(d, "verdict_log.jsonl"), score_log_path=os.path.join(d, "public_score_log.json"))
        assert f3["names"][0]["band"] == "Investigate"

def test_new_name_intraday_pending_not_invented():
    with tempfile.TemporaryDirectory() as d:
        snap = os.path.join(d, "s.json")
        apply_daily_verdict(_feed("Watch", "2026-12-23T21:00:00+00:00"), snap,
                            now=datetime(2026,12,23,21,30,tzinfo=timezone.utc), seed_path=None, log_path=os.path.join(d, "verdict_log.jsonl"), score_log_path=os.path.join(d, "public_score_log.json"))
        f = _feed("Watch", "2026-12-24T16:00:00+00:00", "2026-12-24")
        f["names"][0]["ticker"] = "NEW"
        f = apply_daily_verdict(f, snap, now=datetime(2026,12,24,16,0,tzinfo=timezone.utc),
                                seed_path=None, log_path=os.path.join(d, "verdict_log.jsonl"), score_log_path=os.path.join(d, "public_score_log.json"))
        assert f["names"][0]["band"] is None
        assert f["verdict_bands"]["verdict_pending"] == 1

def test_corrected_yield_trains_recalculated():
    rows = [{"ticker": "MU", "signal_date": "2026-07-01", "div_yield": 5.0,
             "entry_price": 100.0}]
    # internal evidence: decimal yield same ticker
    rows.append({"ticker": "MU", "signal_date": "2026-07-02",
                 "div_yield": 0.05, "entry_price": 100.0})
    out, n = apply_corrected_yields(rows, dps_evidence={})
    assert n == 1 and out[0]["div_yield"] == 0.05
    assert out[0]["div_yield_logged"] == 5.0
    assert rows[0]["div_yield"] == 5.0  # original untouched
