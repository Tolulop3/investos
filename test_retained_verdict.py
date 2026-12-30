"""Retained verdict names (2026-12-30): a name with a published
verdict stays in the published universe, verdict held, until graded.
THC/GWO.TO/QCOM dropped by scout rotation after Dec 23/24 verdicts.
No scoring change; freeze untouched."""
import json, os, tempfile
from datetime import datetime, timezone
from universe_publish import apply_daily_verdict

def _feed(names, gen="2026-12-30T21:00:00+00:00"):
    return {"generated_at": gen, "methodology": "locked-2026-12-23",
            "methodology_note": "note", "universe_size": len(names),
            "scored_count": sum(1 for n in names if n["scored_today"]),
            "unscored_count": sum(1 for n in names if not n["scored_today"]),
            "names": names}

def _scored(t, score, pd="2026-12-30"):
    band = "Investigate" if score >= 85 else "Watch" if score >= 60 else "Pass"
    return {"ticker": t, "scored_today": True, "score": score,
            "band": band, "tier": None, "price_date": pd}

def _run(d, feed, now=datetime(2026, 12, 30, 21, 0, tzinfo=timezone.utc)):
    return apply_daily_verdict(
        feed, os.path.join(d, "verdict_snapshot.json"), now=now,
        seed_path=None, log_path=os.path.join(d, "verdict_log.jsonl"),
        score_log_path=os.path.join(d, "public_score_log.json"))

def _seed_log(d, rows):
    with open(os.path.join(d, "verdict_log.jsonl"), "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")

LOG = [
    {"date": "2026-12-23", "ticker": "THC", "verdict": "Investigate",
     "verdict_score": 85.4, "methodology": "locked-2026-12-23"},
    {"date": "2026-12-24", "ticker": "THC", "verdict": "Investigate",
     "verdict_score": 86.6, "methodology": "locked-2026-12-23"},
    {"date": "2026-12-24", "ticker": "GWO.TO", "verdict": "Watch",
     "verdict_score": 70.0, "methodology": "locked-2026-12-23"},
    {"date": "2026-12-24", "ticker": "QCOM", "verdict": "Pass",
     "verdict_score": 40.0, "methodology": "locked-2026-12-23"},
]

def test_dropped_verdict_names_retained_held():
    with tempfile.TemporaryDirectory() as d:
        _seed_log(d, LOG)
        f = _run(d, _feed([_scored("AAA", 90.0)]))
        by = {r["ticker"]: r for r in f["names"]}
        assert f["verdict_retained"]["count"] == 3
        assert f["verdict_retained"]["tickers"] == ["GWO.TO", "QCOM", "THC"]
        thc = by["THC"]
        assert thc["scored_today"] is False and thc["score"] is None
        assert (thc["verdict"], thc["verdict_score"], thc["verdict_date"]) == \
            ("Investigate", 86.6, "2026-12-24")  # latest log row held
        assert thc["pending"] is False
        assert thc["reason_code"] == "verdict_retained_until_graded"
        assert by["GWO.TO"]["market"] == "TSX"
        assert by["QCOM"]["verdict"] == "Pass"
        # counts: retained are unscored, band shares stay scored-only
        assert f["universe_size"] == 4 and f["unscored_count"] == 3
        assert f["verdict_bands"]["scored_stocks"] == 1
        # log untouched: no verdict republished for retained names
        rows = [json.loads(x) for x in open(os.path.join(d, "verdict_log.jsonl"))]
        assert len(rows) == 4

def test_name_back_in_universe_not_duplicated():
    with tempfile.TemporaryDirectory() as d:
        _seed_log(d, LOG)
        f = _run(d, _feed([_scored("THC", 88.0)]))
        assert [r["ticker"] for r in f["names"]].count("THC") == 1
        assert f["verdict_retained"]["tickers"] == ["GWO.TO", "QCOM"]

def test_graded_name_drops_out():
    with tempfile.TemporaryDirectory() as d:
        _seed_log(d, LOG)
        with open(os.path.join(d, "verdict_graded.jsonl"), "w") as fh:
            fh.write(json.dumps({"ticker": "THC", "graded": True}) + "\n")
        f = _run(d, _feed([_scored("AAA", 90.0)]))
        assert "THC" not in {r["ticker"] for r in f["names"]}
        assert f["verdict_retained"]["count"] == 2
