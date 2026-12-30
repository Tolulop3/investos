"""Head QA sweep 2026-12-23 regression tests.

1. Screen-funnel arithmetic: scored must never exceed universe.
   Dec 23 records: pick universe 233, lookup-only majors 14 scored
   for the public feed, scored 247, bucket drops 129 — the old
   payload read universe=233/scored=247 and scored+drops
   double-counted dropped-but-public-scored names.
2. Public-score-log change points: review3/capfix/review4/divfix/
   newsout logged beside feedfix2, legacy untagged feedfix2 entry
   upgraded in place (no duplicate), append idempotent.
"""
import json

from universe_publish import append_public_score_log, build_screen_drops

EXPECTED_METHODOLOGIES = [
    "feedfix2-2026-12-23", "review3-2026-12-23", "capfix-2026-12-23",
    "review4-2026-12-23", "divfix-2026-12-23", "newsout-2026-12-23",
    "finalfix-2026-12-23", "locked-2026-12-23",
    "verdictdate-2026-12-24", "calendar-2026-12-25",
    "sep30-2026-12-27",
]


def _dec23_screener():
    # Dec 23 01:07 records, reconstructed counts: 233 pick universe
    # all fetched, 14 lookup majors attempted+scored, 129 bucket
    # drops of which all 129 carry a public score.
    dropped = {f"DROP{i}": {"stage": "sector_cap", "reason": "cap"}
               for i in range(129)}
    return {
        "universe_size": 233,
        "screened": 233,
        "dropped": dropped,
        "drop_counts": {"hard_filter": 38, "below_floor": 17,
                        "sector_cap": 74},
        "funnel": {
            "pick_universe": 233, "pick_fetched": 233,
            "pick_fetch_failed": 0, "lookup_only_attempted": 14,
            "lookup_only_fetched": 14, "lookup_only_scored": 14,
            "lookup_only_failed": 0, "total_attempted": 247,
            "public_raw_scored": 247, "bucket_scored": 104,
            "no_bucket_pick": 129, "dropped_total": 129,
        },
    }


def test_funnel_scored_never_exceeds_universe():
    screener = _dec23_screener()
    all_scored = {f"T{i}": {"score": 50} for i in range(118)}
    all_scored.update({t: {"score": 50} for t in screener["dropped"]})
    assert len(all_scored) == 247
    out = build_screen_drops(screener, all_scored)
    assert out["universe"] == 247          # 233 pick + 14 lookup
    assert out["pick_universe"] == 233
    assert out["lookup_only_attempted"] == 14
    assert out["scored"] == 247
    assert out["scored"] <= out["universe"]
    assert out["unscored"] == 0
    assert out["fetched"] == 247
    # Bucket drops are pick-funnel accounting, not unscored names.
    assert out["dropped_but_public_scored"] == 129
    assert out["bucket_scored"] == 104


def test_funnel_unscored_is_universe_minus_scored():
    screener = _dec23_screener()
    screener["funnel"].update({
        "pick_fetched": 230, "pick_fetch_failed": 3,
        "lookup_only_fetched": 13, "lookup_only_scored": 13,
        "lookup_only_failed": 1, "public_raw_scored": 243})
    all_scored = {f"T{i}": {"score": 50} for i in range(243)}
    out = build_screen_drops(screener, all_scored)
    assert out["universe"] == 247
    assert out["scored"] == 243
    assert out["unscored"] == 4            # 3 pick fetch + 1 lookup
    assert out["fetched"] == 243


def test_change_points_complete_no_duplicate_idempotent(tmp_path):
    path = tmp_path / "public_score_log.json"
    legacy = {"change_points": [{
        "date": "2026-12-23",
        "note": "Feed fix 2: bucket score wins where present"}],
        "entries": [{"date": "2026-12-23",
                     "generated_at": "2026-12-23T01:09:50",
                     "scores": []}]}
    path.write_text(json.dumps(legacy))
    payload = {"generated_at": "2026-12-23T01:09:50", "names": []}
    append_public_score_log(payload, path=str(path))
    log = json.loads(path.read_text())
    assert [c.get("methodology") for c in log["change_points"]] == \
        EXPECTED_METHODOLOGIES
    assert len(log["entries"]) == 1        # same run not double-logged
    append_public_score_log(payload, path=str(path))
    log = json.loads(path.read_text())
    assert len(log["change_points"]) == 11  # idempotent, no duplicates
