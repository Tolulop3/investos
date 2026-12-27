"""Exchange-calendar awareness for verdict publication (2026-12-25).

Strategist Dec 25: the >=30-min-after-close verdict rule cannot be
enforced by a fixed clock (21:00 UTC races the normal 16:00 ET
close, and early closes like Dec 24 13:00 ET are invisible to it).
This module computes, per market, whether a date is a trading day
and when that session closes, from the exchanges' standing rules --
no external dependency, $0. Regular close 16:00 ET both markets;
early close 13:00 ET.

Rules encoded (checked against NYSE/TMX published 2026-2027
calendars, Dec 25 2026):
- US (NYSE/Nasdaq): New Year, MLK, Presidents, Good Friday,
  Memorial, Juneteenth, Jul 4, Labor, Thanksgiving, Christmas.
  Fixed-date holidays on Saturday close the Friday before, on
  Sunday the Monday after -- except New Year on Saturday, which
  NYSE does not observe (Dec 31 stays a full session). Early
  close 13:00: Jul 3 and Dec 24 when both that day and the
  holiday are weekdays, and the day after Thanksgiving.
- TSX: New Year, Family Day, Good Friday, Victoria Day, Canada
  Day, Civic Holiday, Labour Day, Thanksgiving, Christmas,
  Boxing Day. Sep 30 (Truth & Reconciliation) and Nov 11 are
  banking holidays only -- TMX open for trading (TMX notice
  Sep 2026, tsx.com trading-notices id=1187). Fixed-date
  holidays on a weekend close the next Monday (Christmas/Boxing
  bump past each other: Dec 25/26 Sat/Sun -> Mon/Tue in lieu).
  Early close 13:00: Dec 24 when it is a trading day. Dec 31 is
  a full session on both markets.
Unscheduled closures (weather, mourning) are not knowable from
rules; the holiday-verdict guardrail in universe_publish freezes
publication if one ever slips through.
"""
from datetime import date, timedelta

MARKETS = ("US", "TSX")


def market_for(ticker):
    """TSX listings carry the .TO suffix in the feed; rest is US."""
    return "TSX" if str(ticker or "").upper().endswith(".TO") else "US"


def _nth_weekday(year, month, weekday, n):
    d = date(year, month, 1)
    d += timedelta(days=(weekday - d.weekday()) % 7 + 7 * (n - 1))
    return d


def _last_weekday(year, month, weekday):
    d = date(year + (month == 12), month % 12 + 1, 1) - timedelta(days=1)
    return d - timedelta(days=(d.weekday() - weekday) % 7)


def _good_friday(year):
    # Anonymous Gregorian computus for Easter Sunday, minus 2 days.
    a, b, c = year % 19, year // 100, year % 100
    d, e = b // 4, b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return date(year, month, day) - timedelta(days=2)


def _us_observed(d, new_year=False):
    if d.weekday() == 5:  # Saturday
        return None if new_year else d - timedelta(days=1)
    if d.weekday() == 6:  # Sunday
        return d + timedelta(days=1)
    return d


def _tsx_observed(d):
    if d.weekday() == 5:
        return d + timedelta(days=2)
    if d.weekday() == 6:
        return d + timedelta(days=1)
    return d


def holidays(market, year):
    """Set of full-closure dates whose observed date falls in year."""
    out = set()
    if market == "US":
        fixed = [_us_observed(date(year, 1, 1), new_year=True),
                 _us_observed(date(year, 6, 19)),
                 _us_observed(date(year, 7, 4)),
                 _us_observed(date(year, 12, 25))]
        floating = [_nth_weekday(year, 1, 0, 3),    # MLK
                    _nth_weekday(year, 2, 0, 3),    # Presidents
                    _good_friday(year),
                    _last_weekday(year, 5, 0),      # Memorial
                    _nth_weekday(year, 9, 0, 1),    # Labor
                    _nth_weekday(year, 11, 3, 4)]   # Thanksgiving
        out.update(d for d in fixed + floating if d)
    elif market == "TSX":
        fixed = [date(year, 1, 1), date(year, 7, 1),
                 date(year, 12, 25), date(year, 12, 26)]
        for d in fixed:
            obs = _tsx_observed(d)
            while obs in out or obs.weekday() >= 5:
                obs += timedelta(days=1)
            out.add(obs)
        victoria = date(year, 5, 24)
        victoria -= timedelta(days=victoria.weekday())  # Mon on/before May 24
        out.update([_nth_weekday(year, 2, 0, 3),    # Family Day
                    _good_friday(year),
                    victoria,
                    _nth_weekday(year, 8, 0, 1),    # Civic Holiday
                    _nth_weekday(year, 9, 0, 1),    # Labour Day
                    _nth_weekday(year, 10, 0, 2)])  # Thanksgiving
    else:
        raise ValueError(market)
    # Observed dates can spill into a neighbouring year (e.g. US
    # Jan 1 Sunday -> Jan 2 same year; TSX Dec 26 Sunday -> Dec 27).
    return {d for d in out if d.year == year}


def is_trading_day(market, d):
    return d.weekday() < 5 and d not in holidays(market, d.year)


def early_close(market, d):
    """True if d is a 13:00 ET early-close session."""
    if not is_trading_day(market, d):
        return False
    if market == "US":
        if d == _nth_weekday(d.year, 11, 3, 4) + timedelta(days=1):
            return True  # day after Thanksgiving
        # Jul 3 / Dec 24 only when the holiday itself is a weekday
        # (otherwise the observed closure eats the eve, e.g.
        # Dec 24 2027 is the observed Christmas closure).
        if (d.month, d.day) == (7, 3) and date(d.year, 7, 4).weekday() < 5:
            return True
        if (d.month, d.day) == (12, 24) and date(d.year, 12, 25).weekday() < 5:
            return True
        return False
    if market == "TSX":
        return (d.month, d.day) == (12, 24)
    raise ValueError(market)


def close_time_et(market, d):
    """(hour, minute) ET close, or None if not a trading day."""
    if not is_trading_day(market, d):
        return None
    return (13, 0) if early_close(market, d) else (16, 0)
