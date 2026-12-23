"""
Public-score stability check — pre-set bar (locked shape, 2026-12-23).

Bar, set BEFORE the freeze runs: two same-code runs ~15 minutes
apart; PASS = at most 4 verdict changes out of 204 scored stocks.
FAIL = no score touch; verdict computed daily after-close only.

Usage:
    python3 stability_check.py run_a_universe_na.json run_b_universe_na.json

Compares verdict bands (Investigate/Watch/Pass) for scored stocks
present in both snapshots. ETFs are facts-only and carry no verdict,
so they never enter the count. Prints the change count, the
denominator, every flipped ticker, and PASS/FAIL; exit code 0 on
PASS, 1 on FAIL.
"""

import json
import sys

PASS_MAX_VERDICT_CHANGES = 4
EXPECTED_DENOMINATOR = 204


def _verdicts(payload):
    return {r["ticker"]: r.get("band")
            for r in payload.get("names", [])
            if r.get("scored_today") and r.get("band")}


def compare(payload_a, payload_b):
    a, b = _verdicts(payload_a), _verdicts(payload_b)
    common = sorted(set(a) & set(b))
    flips = [{"ticker": t, "run_a": a[t], "run_b": b[t]}
             for t in common if a[t] != b[t]]
    return {
        "denominator": len(common),
        "expected_denominator": EXPECTED_DENOMINATOR,
        "verdict_changes": len(flips),
        "pass_max_verdict_changes": PASS_MAX_VERDICT_CHANGES,
        "result": ("PASS" if len(flips) <= PASS_MAX_VERDICT_CHANGES
                   else "FAIL"),
        "fail_action": ("no score touch; verdict computed daily "
                        "after-close only"),
        "flips": flips,
        "only_in_a": sorted(set(a) - set(b)),
        "only_in_b": sorted(set(b) - set(a)),
    }


def main(argv):
    if len(argv) != 3:
        print(__doc__)
        return 2
    with open(argv[1]) as f:
        payload_a = json.load(f)
    with open(argv[2]) as f:
        payload_b = json.load(f)
    result = compare(payload_a, payload_b)
    print(json.dumps(result, indent=2))
    return 0 if result["result"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
