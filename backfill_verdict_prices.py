"""Backfill close_price into verdict_log.jsonl from git history.

Source of truth: universe_na.json as committed after each price
date's close (generated_at date > price_date, so the price is
the session close, never an intraday print). Every recovered
(date, ticker) price must be unique across all post-close
feeds; a conflict aborts the backfill untouched. Rows already
carrying close_price are left alone. Run from a full clone:

  python3 backfill_verdict_prices.py [--log verdict_log.jsonl]

Prints counts: rows, already priced, backfilled, unrecoverable.
"""
import argparse
import collections
import json
import subprocess


def post_close_prices(only_dates=None):
    commits = subprocess.check_output(
        ["git", "log", "--format=%H", "--", "universe_na.json"],
        text=True).split()
    vals = collections.defaultdict(set)
    for c in commits:
        try:
            d = json.loads(subprocess.check_output(
                ["git", "show", f"{c}:universe_na.json"], text=True))
        except Exception:
            continue
        gen = str(d.get("generated_at") or "")[:10]
        for r in d.get("names", []):
            pd = str(r.get("price_date") or "")[:10]
            if pd and r.get("price") is not None and gen > pd and (only_dates is None or pd in only_dates):
                vals[(pd, r["ticker"])].add(r["price"])
    conflicts = {k: v for k, v in vals.items() if len(v) > 1}
    if conflicts:
        raise SystemExit(f"ABORT: {len(conflicts)} conflicting "
                         f"post-close prices, e.g. "
                         f"{list(conflicts.items())[:3]}")
    return {k: next(iter(v)) for k, v in vals.items()}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--log", default="verdict_log.jsonl")
    args = ap.parse_args()
    rows = [json.loads(l) for l in open(args.log) if l.strip()]
    prices = post_close_prices({r["date"] for r in rows})
    already = backfilled = missing = 0
    for r in rows:
        if r.get("close_price") is not None:
            already += 1
            continue
        px = prices.get((r["date"], r["ticker"]))
        if px is None:
            missing += 1
            continue
        r["close_price"] = px
        r["close_price_backfilled"] = True
        r["close_price_source"] = (
            "universe_na.json post-close feed (git history)")
        backfilled += 1
    with open(args.log, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    print(f"rows {len(rows)} already_priced {already} "
          f"backfilled {backfilled} unrecoverable {missing}")


if __name__ == "__main__":
    main()
