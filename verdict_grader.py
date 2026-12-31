"""Grade published Vett verdicts (Tolulope order, 2026-12-31).

Frozen rule, stated before any grade exists:
- Horizon: 20 trading days after the verdict date, counted on the
  ticker's own exchange calendar (US / TSX).
- Repeats are not counted: consecutive verdicts of the same band
  for a ticker are ONE episode, entered on the first date of the
  run. A band change (Watch included) starts a new episode.
- Only Investigate and Pass episodes are graded. Watch is
  reported as a count, never graded.
- Returns use split-and-dividend adjusted closes at BOTH ends
  for stock and benchmark alike. Entry is the adjusted close on
  the verdict date, exit the adjusted close on the 20th trading
  day; benchmark SPY (US) / XIC.TO (TSX) over the same two
  dates. The raw close_price saved with the verdict is kept in
  the report for audit only and is never a return input --
  mixing a raw entry with an adjusted exit would book a split
  as a crash. If the adjusted entry close is unavailable the
  episode stays pending; there is no raw-price fallback.
- Investigate is correct when the stock beats the market
  (excess return > 0); Pass is correct when it trails the
  market (excess < 0). Excess == 0 is flat, neither.
- Returns are adjusted (total) returns. A net-of-cost sensitivity at
  0.20pp round trip is reported beside the gross figure;
  the headline verdict uses gross excess, as frozen here.

Prices come from --prices JSON ({ticker: {date: close}}) when
given (tests, audits); otherwise yfinance adjusted closes are
fetched for the episode tickers plus both benchmarks. An
episode whose exit date has not traded yet, or whose entry or
exit price is missing, is pending -- never graded on a guess.

Usage: python3 verdict_grader.py [--log verdict_log.jsonl]
       [--prices prices.json] [--out verdict_grades.json]
"""
import argparse
import collections
import json
from datetime import date, timedelta

from exchange_calendar import is_trading_day, market_for

HORIZON_TRADING_DAYS = 20
BENCHMARK = {"US": "SPY", "TSX": "XIC.TO"}
COST_PP = 0.20


def _d(s):
    y, m, dd = (int(x) for x in str(s)[:10].split("-"))
    return date(y, m, dd)


def add_trading_days(market, start, n):
    d, left = start, n
    while left:
        d += timedelta(days=1)
        if is_trading_day(market, d):
            left -= 1
    return d


def episodes(rows):
    """Collapse repeats: one episode per same-band run per ticker."""
    by = collections.defaultdict(list)
    for r in rows:
        by[r["ticker"]].append(r)
    out = []
    for ticker, rs in by.items():
        rs.sort(key=lambda r: r["date"])
        prev = None
        for r in rs:
            if r["verdict"] != prev:
                out.append(dict(r))
            prev = r["verdict"]
    return sorted(out, key=lambda r: (r["date"], r["ticker"]))


def grade(rows, prices, today=None):
    """prices: {ticker: {date_str: close}}. Returns report dict."""
    eps = episodes(rows)
    graded, pending = [], []
    for e in eps:
        if e["verdict"] not in ("Investigate", "Pass"):
            continue
        market = market_for(e["ticker"])
        entry_date = _d(e["date"])
        exit_date = add_trading_days(market, entry_date,
                                     HORIZON_TRADING_DAYS)
        bench = BENCHMARK[market]
        entry_raw = e.get("close_price")
        entry = (prices.get(e["ticker"]) or {}).get(e["date"])
        exit_px = (prices.get(e["ticker"]) or {}).get(
            exit_date.isoformat())
        bench_entry = (prices.get(bench) or {}).get(e["date"])
        bench_exit = (prices.get(bench) or {}).get(
            exit_date.isoformat())
        rec = {"ticker": e["ticker"], "verdict": e["verdict"],
               "verdict_date": e["date"],
               "verdict_score": e.get("verdict_score"),
               "entry_close": entry_raw,
               "entry_close_adjusted": entry,
               "exit_date": exit_date.isoformat(),
               "exit_close": exit_px, "benchmark": bench,
               "benchmark_entry_close": bench_entry,
               "benchmark_exit_close": bench_exit}
        if entry is None or exit_px is None or \
                bench_entry is None or bench_exit is None:
            rec["pending_reason"] = (
                "adjusted entry close missing" if entry is None else
                "exit/benchmark close not available yet")
            pending.append(rec)
            continue
        stock_ret = (exit_px / entry - 1) * 100
        bench_ret = (bench_exit / bench_entry - 1) * 100
        excess = stock_ret - bench_ret
        rec.update(
            stock_return_pct=round(stock_ret, 4),
            benchmark_return_pct=round(bench_ret, 4),
            excess_pct=round(excess, 4),
            excess_net_cost_pct=round(excess - COST_PP, 4),
            outcome=("flat" if excess == 0 else
                     "correct" if (excess > 0) == (
                         e["verdict"] == "Investigate")
                     else "wrong"))
        graded.append(rec)

    def summarise(recs):
        n = len(recs)
        correct = sum(r["outcome"] == "correct" for r in recs)
        return {
            "graded": n, "correct": correct,
            "wrong": sum(r["outcome"] == "wrong" for r in recs),
            "flat": sum(r["outcome"] == "flat" for r in recs),
            "correct_rate_pct": (round(correct / n * 100, 1)
                                 if n else None),
            "avg_excess_pct": (round(sum(r["excess_pct"]
                                         for r in recs) / n, 4)
                               if n else None),
            "avg_excess_net_cost_pct": (
                round(sum(r["excess_net_cost_pct"]
                          for r in recs) / n, 4) if n else None),
        }

    return {
        "rule": ("20 trading days, split-and-dividend adjusted "
                 "closes both ends (stock and benchmark), "
                 "excess vs SPY (US) / XIC.TO (TSX); Investigate "
                 "correct if excess > 0, Pass correct if excess "
                 "< 0; repeats collapsed to one episode; Watch "
                 "never graded"),
        "log_rows": len(rows),
        "episodes": len(eps),
        "episodes_by_verdict": dict(collections.Counter(
            e["verdict"] for e in eps)),
        "summary": {
            "Investigate": summarise(
                [r for r in graded if r["verdict"] == "Investigate"]),
            "Pass": summarise(
                [r for r in graded if r["verdict"] == "Pass"]),
            "all_graded": summarise(graded),
        },
        "pending": len(pending),
        "graded_episodes": graded,
        "pending_episodes": pending,
    }


def fetch_prices(tickers, start, end):
    """yfinance adjusted closes {ticker: {date: close}}."""
    import yfinance as yf
    out = {}
    for t in sorted(set(tickers)):
        hist = yf.Ticker(t).history(
            start=start.isoformat(),
            end=(end + timedelta(days=1)).isoformat(),
            auto_adjust=True)
        out[t] = {idx.date().isoformat(): float(row["Close"])
                  for idx, row in hist.iterrows()}
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--log", default="verdict_log.jsonl")
    ap.add_argument("--prices", default=None)
    ap.add_argument("--out", default="verdict_grades.json")
    args = ap.parse_args()
    rows = [json.loads(l) for l in open(args.log) if l.strip()]
    if args.prices:
        prices = json.load(open(args.prices))
    else:
        eps = [e for e in episodes(rows)
               if e["verdict"] in ("Investigate", "Pass")]
        tickers = [e["ticker"] for e in eps] + list(
            BENCHMARK.values())
        start = min(_d(e["date"]) for e in eps)
        end = max(add_trading_days(market_for(e["ticker"]),
                                   _d(e["date"]),
                                   HORIZON_TRADING_DAYS)
                  for e in eps)
        prices = fetch_prices(tickers, start, min(end, date.today()))
    report = grade(rows, prices)
    with open(args.out, "w") as f:
        json.dump(report, f, indent=2)
    print(json.dumps({k: report[k] for k in (
        "log_rows", "episodes", "episodes_by_verdict", "summary",
        "pending")}, indent=2))


if __name__ == "__main__":
    main()
