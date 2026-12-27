"""Exchange-calendar verdict timing (2026-12-25, freeze untouched).

Dec 25 / Jan 1 holidays, Dec 24 early close, US-vs-TSX divergence
(Boxing Day), and the holiday-verdict freeze guardrail.
"""
import json, os, tempfile
from datetime import date, datetime, timezone
from exchange_calendar import (close_time_et, early_close, holidays,
                               is_trading_day, market_for)
from universe_publish import _verdict_eligible, apply_daily_verdict


def test_market_for():
    assert market_for("RY.TO") == "TSX"
    assert market_for("NVDA") == "US"


def test_dec25_jan1_closed_both_markets():
    for m in ("US", "TSX"):
        assert not is_trading_day(m, date(2026, 12, 25))
        assert not is_trading_day(m, date(2027, 1, 1))
        assert close_time_et(m, date(2026, 12, 25)) is None


def test_dec24_early_close_both_markets():
    for m in ("US", "TSX"):
        assert is_trading_day(m, date(2026, 12, 24))
        assert early_close(m, date(2026, 12, 24))
        assert close_time_et(m, date(2026, 12, 24)) == (13, 0)
    # Dec 31 is a full session on both markets.
    for m in ("US", "TSX"):
        assert close_time_et(m, date(2026, 12, 31)) == (16, 0)


def test_sep30_tsx_open_banking_holiday_only():
    # TMX notice Sep 2026: TSX/TSXV open Sep 30, non-settlement only.
    assert is_trading_day("TSX", date(2026, 9, 30))
    assert close_time_et("TSX", date(2026, 9, 30)) == (16, 0)
    assert is_trading_day("TSX", date(2027, 9, 30))
    assert date(2026, 9, 30) not in holidays("TSX", 2026)
    # Remembrance Day likewise open.
    assert is_trading_day("TSX", date(2026, 11, 11))


def test_boxing_day_divergence():
    # Mon Dec 28 2026: TSX closed (Boxing Day in lieu), US open.
    assert not is_trading_day("TSX", date(2026, 12, 28))
    assert is_trading_day("US", date(2026, 12, 28))
    # Dec 24 2027: US closed (Christmas observed), TSX early close.
    assert not is_trading_day("US", date(2027, 12, 24))
    assert close_time_et("TSX", date(2027, 12, 24)) == (13, 0)
    assert not is_trading_day("TSX", date(2027, 12, 27))
    assert not is_trading_day("TSX", date(2027, 12, 28))


def test_2027_us_closures_match_nyse():
    # NYSE 2027: Jan 1, Jan 18, Feb 15, Mar 26, May 31, Jun 18,
    # Jul 5, Sep 6, Nov 25, Dec 24 -- ten closures, one early close.
    assert holidays("US", 2027) == {
        date(2027, 1, 1), date(2027, 1, 18), date(2027, 2, 15),
        date(2027, 3, 26), date(2027, 5, 31), date(2027, 6, 18),
        date(2027, 7, 5), date(2027, 9, 6), date(2027, 11, 25),
        date(2027, 12, 24)}
    assert early_close("US", date(2027, 11, 26))
    assert not early_close("US", date(2027, 7, 2))


def test_eligible_uses_calendar_not_clock():
    # Early close Dec 24: eligible 13:30 ET = 18:30 UTC, not 16:30 ET.
    assert not _verdict_eligible(
        "2026-12-24", datetime(2026, 12, 24, 18, 29,
                                tzinfo=timezone.utc), "NVDA")
    assert _verdict_eligible(
        "2026-12-24", datetime(2026, 12, 24, 18, 30,
                                tzinfo=timezone.utc), "NVDA")
    # Normal day Dec 23: 21:00 UTC is at the 16:00 ET close, held;
    # 21:30 UTC eligible. (Summer: 20:30 UTC, DST via ZoneInfo.)
    assert not _verdict_eligible(
        "2026-12-23", datetime(2026, 12, 23, 21, 0,
                                tzinfo=timezone.utc), "NVDA")
    assert _verdict_eligible(
        "2026-12-23", datetime(2026, 12, 23, 21, 30,
                                tzinfo=timezone.utc), "NVDA")
    assert _verdict_eligible(
        "2026-07-06", datetime(2026, 7, 6, 20, 30,
                                tzinfo=timezone.utc), "NVDA")
    # Holiday price dates are never eligible, any clock, either market.
    for t in ("NVDA", "RY.TO"):
        assert not _verdict_eligible(
            "2026-12-25", datetime(2026, 12, 28, 21, 0,
                                    tzinfo=timezone.utc), t)
        assert not _verdict_eligible(
            "2027-01-01", datetime(2027, 1, 4, 21, 0,
                                    tzinfo=timezone.utc), t)
    # Boxing Day: TSX name never eligible Dec 28, US name is.
    late = datetime(2026, 12, 28, 21, 30, tzinfo=timezone.utc)
    assert not _verdict_eligible("2026-12-28", late, "RY.TO")
    assert _verdict_eligible("2026-12-28", late, "NVDA")


def _feed(ticker, score, price_date, gen):
    return {"generated_at": gen, "methodology": "locked-2026-12-23",
            "methodology_note": "note", "names": [
                {"ticker": ticker, "scored_today": True, "score": score,
                 "band": None, "tier": None, "price_date": price_date}]}


def _run(d, feed, now):
    return apply_daily_verdict(
        feed, os.path.join(d, "verdict_snapshot.json"), now=now,
        seed_path=None, log_path=os.path.join(d, "verdict_log.jsonl"),
        score_log_path=os.path.join(d, "public_score_log.json"))


def test_holiday_price_date_publishes_nothing():
    with tempfile.TemporaryDirectory() as d:
        f = _run(d, _feed("NVDA", 90.0, "2026-12-25",
                          "2026-12-25T21:00:00+00:00"),
                 datetime(2026, 12, 25, 21, 0, tzinfo=timezone.utc))
        r = f["names"][0]
        assert r["verdict"] is None and r["pending"] is True
        assert not os.path.exists(os.path.join(d, "verdict_log.jsonl"))
        assert f["verdict_publication"]["frozen"] is False


def test_holiday_verdict_in_log_freezes_publishes():
    with tempfile.TemporaryDirectory() as d:
        with open(os.path.join(d, "verdict_log.jsonl"), "w") as fh:
            fh.write(json.dumps(
                {"date": "2026-12-25", "ticker": "NVDA",
                 "verdict": "Investigate", "verdict_score": 90.0,
                 "methodology": "locked-2026-12-23"}) + "\n")
        # A perfectly eligible Dec 29 verdict must NOT publish.
        f = _run(d, _feed("MSFT", 90.0, "2026-12-29",
                          "2026-12-29T21:30:00+00:00"),
                 datetime(2026, 12, 29, 21, 30, tzinfo=timezone.utc))
        assert f["names"][0]["verdict"] is None
        pub = f["verdict_publication"]
        assert pub["frozen"] is True
        assert pub["holiday_verdicts"] == [
            {"date": "2026-12-25", "ticker": "NVDA"}]
        rows = [json.loads(x) for x in
                open(os.path.join(d, "verdict_log.jsonl"))]
        assert len(rows) == 1  # nothing appended while frozen
