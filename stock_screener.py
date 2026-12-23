"""
InvestOS — Independent Stock Screener & Analyzer
================================================
Screens a North American equity universe across TSX + US markets entirely independently
of your X signal sources. Finds hidden gems matching your profile:
  - Age 33, growth + income + dividends
  - FHSA: single-stock picks (not ETF-only), 16% max drawdown
  - TFSA: growth + income core, swing opportunities
  
No paid APIs. Runs free on Yahoo Finance data.
"""

import json
import time
import math as _math
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
try:
    from strategy_engine import apply_strategy_weights
    _STRATEGY_ENGINE = True
except ImportError:
    _STRATEGY_ENGINE = False

# ── Pattern Signal Boosts (written by pattern_agent.py) ──────────────────────
# Loaded once at import. Tickers with 3+ day streaks get +3 pts.
# Tickers flagged AVOID get -5 pts. File written every 15 min after daily run.
_PATTERN_SIGNALS = {}
try:
    import pathlib as _pl
    _ps = _pl.Path("pattern_signals.json")
    if _ps.exists():
        _PATTERN_SIGNALS = json.loads(_ps.read_text())
except Exception:
    pass

# ============================================================
# SCREENING UNIVERSE
# Broad list of TSX + US stocks across all sectors
# System will whittle these down to YOUR best 5-10 daily
# ============================================================

UNIVERSE = {

    # ── CANADIAN STOCKS ──────────────────────────────────────
    "TSX_BLUE_CHIP": [
        # Banks
        "TD.TO", "RY.TO", "BNS.TO", "BMO.TO", "CM.TO", "NA.TO",
        # Insurance
        "MFC.TO", "SLF.TO", "IAG.TO",
        # Energy
        "ENB.TO", "TRP.TO", "CNQ.TO", "SU.TO", "CVE.TO", "PPL.TO",
        # Telecoms
        "BCE.TO", "T.TO", "RCI-B.TO",
        # Utilities
        "FTS.TO", "AQN.TO", "EMA.TO", "H.TO",
        # Industrials
        "CNR.TO", "CP.TO", "WSP.TO", "TIH.TO",
        # REITs
        "REI-UN.TO", "HR-UN.TO", "AP-UN.TO", "CAR-UN.TO", "GRT-UN.TO",
        # Consumer
        "ATD.TO", "DOL.TO", "MRU.TO", "L.TO",
        # Tech/Growth
        "SHOP.TO", "CSU.TO", "DSG.TO", "OTEX.TO", "BB.TO",
        # Materials/Gold
        "ABX.TO", "WPM.TO", "AEM.TO", "K.TO",
        # Financials/Alt
        "BN.TO", "BAM.TO", "FFH.TO", "POW.TO",
    ],

    "TSX_GROWTH": [
        "LSPD.TO", "NVEI.TO", "WELL.TO", "KXS.TO",
        "CLS.TO", "MG.TO", "STN.TO", "BYD.TO", "GFL.TO",
        "CCO.TO", "NTR.TO", "AGI.TO", "LUN.TO", "FM.TO",
    ],

    # ── US STOCKS ────────────────────────────────────────────
    "US_DIVIDEND_GROWTH": [
        # Dividend aristocrats
        "JNJ", "PG", "KO", "PEP", "MCD", "VZ", "IBM",
        "MMM", "ABT", "MDT", "TGT", "WMT", "HD", "LOW",
        "ABBV", "MRK", "AMGN", "BMY", "PFE",
        # REITs
        "O", "MAIN", "STAG", "VICI", "AMT", "PLD",
        # Utilities
        "NEE", "DUK", "SO", "AEP", "XEL",
        # Financials
        "JPM", "BAC", "WFC", "GS", "MS", "BLK", "BX",
    ],

    "US_GROWTH": [
        # Mega cap
        "AAPL", "MSFT", "NVDA", "GOOGL", "META", "AMZN",
        # High-growth
        "PLTR", "HOOD", "SOFI", "AFRM", "UPST", "NU",
        "CRWD", "PANW", "ZS", "DDOG", "SNOW", "MDB",
        "TSLA", "RIVN", "F", "GM",
        # Healthcare growth
        "ISRG", "DXCM", "VEEV", "HIMS",
        # Consumer growth
        "SBUX", "CMG", "LULU", "NKE",
    ],

    # ── US ETFs (BROAD MARKET) ────────────────────────────────
    "US_ETF_CORE": [
        "VOO", "VTI", "QQQ", "SPY", "IWM",
        "VYM", "SCHD", "DVY", "HDV", "DGRO",
        "XLF", "XLK", "XLE", "XLV", "XLU", "XLRE",
    ],

    # ── GLOBAL ETFs — World exposure via US-listed instruments ─
    # These give you Japan, Europe, EM, etc without foreign accounts
    "GLOBAL_ETF": [
        # Developed markets
        "VEA",   # All developed markets ex-US (Europe + Japan + Australia)
        "EFA",   # Same, iShares version
        "VGK",   # Europe only
        "EWG",   # Germany (was EWJ duplicate — fixed Jun 24 2026)
        "EWU",   # UK
        "EWJ",   # Japan
        "EWA",   # Australia
        "EWC",   # Canada (US-listed)
        # Emerging markets
        "VWO",   # All emerging markets (EEM removed — yfinance 404, VWO is liquid equivalent)
        "INDA",  # India
        "FXI",   # China large cap
        "KWEB",  # China internet
        "EWZ",   # Brazil
        # Thematic global
        "URTH",  # MSCI World (all countries)
        "ACWI",  # All country world
        "MCHI",  # China broad
        # Frontier markets
        # NGE removed: 3 consecutive yfinance fetch failures (July 4-7 2026)
    ],

    # ── CANADIAN ETFs ─────────────────────────────────────────
    "TSX_ETF_CORE": [
        "XGRO.TO", "XEQT.TO", "XBAL.TO", "XCNS.TO",
        "VFV.TO",  "XIU.TO",  "XIC.TO",
        "ZDV.TO",  "CDZ.TO",  "XDV.TO",
        "ZEB.TO",  "ZRE.TO",  "XRE.TO",
        "HXT.TO",  "HXS.TO",
    ],
}

# Flatten all tickers — deduplicated
ALL_TICKERS = list(set(
    t for group in UNIVERSE.values() for t in group
))

# ── EXCLUSION LIST — delisted, suspended, or structurally broken tickers ──
# These are removed at fetch time to prevent daily error noise.
# Add any ticker here that causes consistent errors across runs.
EXCLUDED_TICKERS = {
    "NVEI.TO",   # Delisted — removed from TSX, causes yfinance 404 every run
    "NGE",       # Global X MSCI Nigeria ETF — yfinance coverage unavailable (3 consecutive failures Jul 2026)
}
ALL_TICKERS = [t for t in ALL_TICKERS if t not in EXCLUDED_TICKERS]

# Lookup-only majors (feed fix 2026-12-23; GOOG/DIS/BA/AMC added in
# feed fix 2, external review 2026-12-23): top hovered names the pick
# universe never carried. Fetched + scored for the public feed ONLY —
# never buckets, never breadth, never picks.
LOOKUP_ONLY_TICKERS = [
    "AMD", "NFLX", "COIN", "GME", "UNH", "XOM", "ORCL", "CRM",
    "ADBE", "INTC", "MU", "ARM", "SMCI", "MSTR",
    "GOOG", "DIS", "BA", "AMC",
]

# ── Scout universe expansion (written weekly by scout_agent.py) ───────────
# universe_current.json = 175-name static base + momentum scouts from ETF holdings.
# Merges dynamic tickers into the daily screening universe automatically.
# Graceful fallback: if file missing, static universe runs as normal.
import json as _scout_json, os as _scout_os
_scout_path = "universe_current.json"
if _scout_os.path.exists(_scout_path):
    try:
        with open(_scout_path) as _sf:
            _scout_data = _scout_json.load(_sf)
        _dynamic = [
            t for t, meta in _scout_data.get("tickers", {}).items()
            if not meta.get("static", True)        # only add dynamic (non-static) names
            and t not in EXCLUDED_TICKERS
            and t not in set(ALL_TICKERS)           # no duplicates
        ]
        ALL_TICKERS = ALL_TICKERS + _dynamic
        if _dynamic:
            print(f"   Scout: +{len(_dynamic)} dynamic tickers → universe now {len(ALL_TICKERS)}")
    except Exception as _se:
        print(f"   ⚠️  Scout universe load failed: {_se} — using static universe")

# ── PERFORMANCE BLACKLIST — chronic losers in the 90-100 score tier ──────────
# These tickers score 90-100 repeatedly but resolve as losses (0-25% WR).
# Chronic losers in the 90-100 score tier — capped at 74.
# Evidence: factor_investigation.py section 5 — worst avg-return tickers.
# Cap not exclude — still eligible for 60-74 tier picks.
# Jun 22: F, DXCM, WPM.TO, FM.TO | Jun 24: ABX.TO, AEM.TO
# Jun 25: AGI.TO, MDB (surfaced when backlog resolved — true picture now visible)
SCORE_CAP_74 = {
    "F",        # 0% WR, 3 picks,  avg -10.25% — chronic 90-100 loser
    "DXCM",     # 0% WR, 7 picks,  avg  -5.94% — chronic 90-100 loser
    "WPM.TO",   # 0% WR, 15 picks, avg  -9.46% — chronic 90-100 loser (worsened)
    "FM.TO",    # 0% WR, scored 100, -14.3% single loss Jun 23 — worst loss
    "ABX.TO",   # 25% WR, 12 picks, avg -3.49%, PF=0.06
    "AEM.TO",   # 27% WR, 22 picks, avg -6.13%, PF=0.14 — worsened after backlog
    "AGI.TO",   # 33% WR, 18 picks, avg -8.77%, PF=0.10 — surfaced Jun 25
    "MDB",      #  0% WR,  7 picks, avg -7.89%, PF=0.00 — surfaced Jun 25
    "MSFT",     # 60% WR,  5 picks, avg -6.93%, PF=0.08 — asymmetric loss pattern
    "HOOD",     #  0% WR,  3 picks, avg -6.22%, PF=0.00 — added Jul 2 counterfactual
}

# Tag each ticker with its venue type for pick routing
VENUE_MAP = {}
for t in ALL_TICKERS:
    VENUE_MAP[t] = "STOCK_ACCOUNT"  # All screened tickers go via stock account

print(f"📊 Universe: {len(ALL_TICKERS)} tickers — TSX + US + Global ETFs")


# ============================================================
# INVESTOR PROFILE — YOUR SCORING WEIGHTS
# ============================================================

PROFILE = {
    "age": 33,
    "time_horizon_years": 25,   # Long runway for TFSA
    "income": 58000,
    "risk_tolerance": "high_calculated",

    # What matters to you — mirrors the real pillar caps in score_stock()
    # (v4.2, 2026-08-15). NOTE: this dict is currently unused by
    # score_stock() -- `w = PROFILE["weights"]` is assigned but never
    # referenced. Kept in sync anyway as the documented statement of
    # intent, in case that changes.
    "weights": {
        "momentum":         22,   # Price trending up
        "dividend_income":  15,   # Yield + consistency
        "growth":           20,   # Revenue/earnings growth
        "value":            16,   # Not overvalued
        "safety":           15,   # Low drawdown, stability
        "volume_liquidity": 10,   # Can actually trade it
    },

    # Hard filters — stock FAILS if any of these trigger
    "hard_filters": {
        "min_price":                 1.00,    # No penny stocks
        "max_drawdown_fhsa_pct":    16.0,    # FHSA rule
        "max_drawdown_tfsa_pct":    40.0,    # TFSA more lenient
        "min_volume":           50_000,      # Minimum daily volume
        "max_pe_ratio":           100.0,     # Not wildly overvalued
    },

    # Bonus signals — boost score if present
    "bonus_signals": {
        "dividend_yield_above_3pct":   +10,
        "dividend_yield_above_5pct":   +15,
        "perf_90d_above_10pct":        +10,
        "perf_30d_positive":            +5,
        "near_52w_low_recovery":       +8,   # Potential bounce
        "ex_dividend_within_30d":      +12,  # Collect dividend soon
        "canadian_reit":               +5,   # TFSA income bonus
    }
}


# ============================================================
# DATA FETCHER (yfinance — works on GitHub Actions cloud IPs)
# ============================================================

def _parse_next_earnings(cal):
    """
    Phase 0.1: normalise yfinance's calendar into "%b %d, %Y" or "N/A".

    yfinance >= ~0.2.66 returns Ticker.calendar as a DICT
    ({"Earnings Date": [date, ...], ...}), not the DataFrame this fetcher
    was written against. The old block called cal.empty / cal.columns,
    which raises AttributeError on a dict; the bare except swallowed it,
    so next_earnings was "N/A" for the whole universe and Phase 0 logged
    nulls on every entry. This helper accepts both shapes and never
    raises — any unparseable input returns "N/A".
    """
    try:
        if cal is None:
            return "N/A"
        ed = None
        if isinstance(cal, dict):
            ev = cal.get("Earnings Date")
            if isinstance(ev, (list, tuple)):
                ed = ev[0] if ev else None
            else:
                ed = ev
        else:
            # Legacy DataFrame form (yfinance < ~0.2.66).
            if not cal.empty:
                for col in cal.columns:
                    if "Earnings" in str(col):
                        if len(cal[col]) > 0:
                            ed = cal[col].iloc[0]
                        break
        if ed is None:
            return "N/A"
        if hasattr(ed, "strftime"):
            return ed.strftime("%b %d, %Y")
        if isinstance(ed, str) and ed.strip():
            return ed.strip()
        return "N/A"
    except Exception:
        return "N/A"


def _earnings_date_status(cal, next_earnings):
    """
    Certainty of the logged earnings date at fetch time.

    Yahoo's underlying calendarEvents payload carries
    isEarningsDateEstimate, but yfinance's Ticker.calendar dict does not
    expose it (keys are Earnings Date/Average/High/Low, Revenue ...,
    Dividend/Ex-Dividend Date). With no confirmation signal available,
    a Yahoo-sourced date must never log as "confirmed": it logs as
    "estimated" until corroborated (company announcement, or the EDGAR
    8-K Item 2.02 actual landing on/near the logged date, reconciled at
    grading time). A two-date list is the historical range shape and is
    estimated by construction. If a future yfinance surfaces the Yahoo
    flag in the calendar dict, honour it. No date -> None, never a
    guessed status.
    """
    try:
        if not next_earnings or next_earnings == "N/A":
            return None
        if isinstance(cal, dict):
            ev = cal.get("Earnings Date")
            if isinstance(ev, (list, tuple)) and len(ev) > 1:
                return "estimated"
            for key in ("isEarningsDateEstimate",
                        "Is Earnings Date Estimate",
                        "Earnings Date Estimate"):
                if key in cal:
                    return "estimated" if cal[key] else "confirmed"
        return "estimated"
    except Exception:
        return "estimated" if next_earnings and next_earnings != "N/A" else None



def resolve_price_date(info, hist_last_date, price, last_close):
    """Date the published price actually belongs to (review 3).

    Root cause of the Dec 22->21 slip (149 names): price came from
    info["regularMarketPrice"] (the Dec 22 close) while price_date
    came from the history frame's last bar, which Yahoo had not yet
    rolled for 149 names at the 01:09 UTC run — price and date
    described different sessions. Guard: when the info price is the
    one used, date it by info["regularMarketTime"] (exchange-local);
    fall back to the history bar only when the price IS the last
    close. Never pair a price with an older bar's date.
    """
    info_price = (info or {}).get("regularMarketPrice") or \
        (info or {}).get("currentPrice")
    if info_price and price is not None and \
            abs(float(price) - float(info_price)) < 0.005:
        ts = (info or {}).get("regularMarketTime")
        if ts:
            try:
                from zoneinfo import ZoneInfo
                tz_name = (info or {}).get("exchangeTimezoneName") or \
                    "America/New_York"
                return datetime.fromtimestamp(
                    float(ts), ZoneInfo(tz_name)).date().isoformat()
            except Exception:
                pass
        # Info price with no timestamp: if it differs from the last
        # history close it is a newer session than the frame shows —
        # date unknown beats a wrong older date.
        if last_close is not None and \
                abs(float(price) - float(last_close)) >= 0.005:
            return None
    return hist_last_date


def normalize_div_yield_pct(raw_dy, div_rate=None, price=None):
    """Dividend yield in PERCENT, unit-safe (divfix, 2026-12-23).

    Yahoo/yfinance dividendYield is percent-form (0.29 means 0.29%),
    verified on records: META logged 0.32 while raw was 0.32, then
    price rose, raw fell to <=0.30, and the old rule (<=0.30 -> x100,
    cap 30) logged 30.0 from 2026-12-18; HWM 0.23 -> 23.0, ENTG/HLT/
    DOL.TO same class. That false yield also fed the v4.2 score bonus
    (>3% +10, >5% +15), so low-yield names scored as high-yield.

    Ground truth first: dividendRate / price is unambiguous whenever
    both are present (META 2.10/723.15 = 0.29%; HWM 0.56/243.89 =
    0.23%). Fallback bands when no rate: >0.30 is percent as-is;
    (0.01, 0.30] is percent (current Yahoo form — the old x100 here
    was the bug); <=0.01 can only be fraction-form (0.01% is not a
    real yield) -> x100. Cap 30 stands as a sanity bound only.
    """
    try:
        rate = float(div_rate) if div_rate else 0.0
        px = float(price) if price else 0.0
    except (TypeError, ValueError):
        rate, px = 0.0, 0.0
    if rate > 0 and px > 0:
        return min(round(rate / px * 100, 2), 30.0)
    try:
        raw = float(raw_dy) if raw_dy else 0.0
    except (TypeError, ValueError):
        return 0.0
    if raw <= 0:
        return 0.0
    pct = raw * 100 if raw <= 0.01 else raw
    return min(round(pct, 2), 30.0)


def fetch_ticker_full(ticker, retries=2):
    """
    Pull everything needed to score a stock.
    Uses yfinance (handles Yahoo rate-limiting on cloud IPs far better
    than raw urllib — critical for GitHub Actions runners).
    """
    import yfinance as yf

    for attempt in range(retries):
        try:
            t = yf.Ticker(ticker)

            # --- Price history (12 months daily — needs 200+ days for 200MA breadth) ---
            hist = t.history(period="12mo", interval="1d", auto_adjust=True)
            if hist is None or len(hist) < 5:
                time.sleep(0.5 * (attempt + 1))
                continue

            closes  = hist["Close"].dropna().tolist()
            volumes = hist["Volume"].dropna().tolist()
            # Reporting only (universe publish): the date of the last bar
            # the price came from. No scoring input changes.
            try:
                price_date = str(hist["Close"].dropna().index[-1].date())
            except Exception:
                price_date = None

            if len(closes) < 5:
                time.sleep(0.5)
                continue

            # --- Fundamentals ---
            # ETFs lack quoteSummary fundamentals — catch cleanly, use defaults
            # yfinance 1.3.0 prints 404 errors to stderr before raising —
            # suppress stderr during this call to keep logs clean
            import sys, io
            _stderr = sys.stderr
            sys.stderr = io.StringIO()  # capture stderr
            try:
                info = t.info or {}
            except Exception:
                info = {}
            finally:
                sys.stderr = _stderr   # always restore
            # Detect ETF (no fundamentals available — skip PE, margins etc.)
            is_etf = info.get("quoteType", "").upper() in ("ETF", "MUTUALFUND") or \
                     any(ticker.upper().endswith(s) for s in ("XIU.TO","VFV.TO","XIC.TO","XEQT.TO",
                         "XGRO.TO","ZEB.TO","ZRE.TO","HXT.TO","HXS.TO","VEA","VWO",
                         "EFA","QQQ","SPY","VOO","VTI","IWM","VYM","SCHD")) or \
                     (info.get("fundFamily") is not None)

            price      = info.get("regularMarketPrice") or info.get("currentPrice") or closes[-1]
            price_date = resolve_price_date(info, price_date, price,
                                            closes[-1] if closes else None)
            prev_close = info.get("previousClose") or (closes[-2] if len(closes) >= 2 else price)
            w52_high   = info.get("fiftyTwoWeekHigh")  or max(closes)
            w52_low    = info.get("fiftyTwoWeekLow")   or min(closes)

            day_chg_pct   = ((price - prev_close) / prev_close * 100) if prev_close else 0
            perf_30d      = ((closes[-1] - closes[-22]) / closes[-22] * 100) if len(closes) >= 22 else 0
            perf_90d      = ((closes[-1] - closes[-65]) / closes[-65] * 100) if len(closes) >= 65 else 0
            drawdown_high = ((price - w52_high) / w52_high * 100) if w52_high else 0
            recovery_pct  = ((price - w52_low)  / w52_low  * 100) if w52_low else 0
            avg_volume    = sum(volumes[-20:]) / max(len(volumes[-20:]), 1)

            # ── Volume Accumulation (up-day vs down-day volume ratio) ──
            # Institutional accumulation signature: volume spikes on up days,
            # quiet on down days. Ratio > 1.4 = smart money accumulating.
            vol_accum_score = 0
            if len(closes) >= 20 and len(volumes) >= 20:
                up_vol = sum(volumes[i] for i in range(max(0,len(closes)-20), len(closes))
                             if closes[i] > closes[i-1])
                dn_vol = sum(volumes[i] for i in range(max(0,len(closes)-20), len(closes))
                             if closes[i] < closes[i-1])
                if dn_vol > 0:
                    ud_ratio = up_vol / dn_vol
                    if   ud_ratio >= 1.8: vol_accum_score = 10
                    elif ud_ratio >= 1.4: vol_accum_score = 6
                    elif ud_ratio >= 1.1: vol_accum_score = 3
                    elif ud_ratio < 0.9:  vol_accum_score = -6  # distribution signal

            # Volatility (std dev of daily returns, annualised-ish)
            if len(closes) >= 20:
                daily_rets = [(closes[i] - closes[i-1]) / closes[i-1] for i in range(1, min(21, len(closes)))]
                mean_ret   = sum(daily_rets) / len(daily_rets)
                variance   = sum((r - mean_ret) ** 2 for r in daily_rets) / len(daily_rets)
                volatility = variance ** 0.5 * 100
            else:
                volatility = 2.0

            # --- Dividend / calendar ---
            raw_dy = info.get("dividendYield") or 0
            div_rate   = info.get("dividendRate") or 0
            # Divfix 2026-12-23: raw is percent-form; <=0.30 must NOT
            # be x100 (META 0.29% logged 30.0). Rate/price is truth.
            div_yield  = normalize_div_yield_pct(raw_dy, div_rate, price)

            ex_div_date    = "N/A"
            days_to_ex_div = 999
            ex_div_ts = info.get("exDividendDate")
            if ex_div_ts and ex_div_ts > 0:
                ex_dt          = datetime.fromtimestamp(ex_div_ts)
                ex_div_date    = ex_dt.strftime("%b %d, %Y")
                days_to_ex_div = (ex_dt - datetime.now()).days

            # --- Earnings date ---
            # Phase 0.1: see _parse_next_earnings — t.calendar is a dict
            # in current yfinance, not a DataFrame.
            next_earnings = "N/A"
            earnings_date_status = None
            try:
                _cal = t.calendar
                next_earnings = _parse_next_earnings(_cal)
                earnings_date_status = _earnings_date_status(
                    _cal, next_earnings)
            except Exception:
                pass

            # earnings_surprise_pct populated post-sort for top-50 only (see run_full_screen)
            earnings_surprise_pct = None

            # --- Fundamentals ---
            pe_ratio      = info.get("trailingPE") or info.get("forwardPE")
            peg_ratio     = info.get("pegRatio")
            profit_margin = (info.get("profitMargins") or 0) * 100
            rev_growth    = (info.get("revenueGrowth") or 0) * 100
            earn_growth   = (info.get("earningsGrowth") or 0) * 100
            debt_equity   = info.get("debtToEquity")
            roe           = (info.get("returnOnEquity") or 0) * 100
            current_ratio = info.get("currentRatio")
            target_price  = info.get("targetMeanPrice")
            analyst_rec   = info.get("recommendationKey", "") or ""
            upside_to_target = ((target_price - price) / price * 100) if target_price and price else 0

            # --- RSI approximation (14-period) ---
            rsi_approx = 50.0  # default neutral
            if len(closes) >= 15:
                gains, losses = [], []
                for i in range(len(closes)-14, len(closes)):
                    chg = closes[i] - closes[i-1]
                    if chg > 0:
                        gains.append(chg)
                    else:
                        losses.append(abs(chg))
                avg_gain = sum(gains) / 14 if gains else 0.001
                avg_loss = sum(losses) / 14 if losses else 0.001
                rs = avg_gain / avg_loss
                rsi_approx = round(100 - (100 / (1 + rs)), 1)

            # Sector fill (audit held fix, 2026-12-11): yfinance omits
            # sector for funds and some names (47/226 blank in the Dec 10
            # bake), leaving breadth/headwind/ML sector paths blind.
            # Fill blanks from pipeline-held data only; a real yfinance
            # sector always wins. The old industryKey fallback emitted
            # slugs ("banks-diversified") no downstream map recognizes.
            try:
                from portfolio_engine import resolve_sector
                sector = resolve_sector(ticker, info.get("sector", "") or "",
                                        is_etf=is_etf)
            except Exception:
                sector = info.get("sector", "") or ""

            return {
                "ticker":           ticker,
                "price":            round(price, 2),
                "price_date":       price_date,
                "day_chg_pct":      round(day_chg_pct, 2),
                "perf_30d":         round(perf_30d, 2),
                "perf_90d":         round(perf_90d, 2),
                "w52_high":         round(w52_high, 2),
                "w52_low":          round(w52_low, 2),
                "drawdown_high":    round(drawdown_high, 2),
                "recovery_pct":     round(recovery_pct, 2),
                "avg_volume":       int(avg_volume),
                "volatility":       round(volatility, 2),
                "rsi_approx":       rsi_approx,
                "div_yield":        round(div_yield, 2),
                "div_rate":         round(div_rate, 2),
                "ex_div_date":      ex_div_date,
                "days_to_ex_div":   days_to_ex_div,
                "pe_ratio":         round(pe_ratio, 1) if pe_ratio else None,
                "peg_ratio":        round(peg_ratio, 2) if peg_ratio else None,
                "profit_margin":    round(profit_margin, 1),
                "rev_growth":       round(rev_growth, 1),
                "earn_growth":      round(earn_growth, 1),
                "debt_equity":      round(debt_equity, 1) if debt_equity else None,
                "roe":              round(roe, 1),
                "current_ratio":    round(current_ratio, 2) if current_ratio else None,
                "target_price":     round(target_price, 2) if target_price else None,
                "upside_target":    round(upside_to_target, 1),
                "analyst_rec":      analyst_rec if isinstance(analyst_rec, str) else "",
                "sector":           sector,
                "industry":         info.get("industry", "") or "",
                "next_earnings":    next_earnings,
                "earnings_date_status": earnings_date_status,
                "short_pct_float":      round((info.get("shortPercentOfFloat") or 0) * 100, 1),
                "vol_accum_score":      vol_accum_score,
                "earnings_surprise_pct": earnings_surprise_pct,
                "status":               "ok",
                "closes_30d":       [round(c, 4) for c in closes[-30:]] if len(closes) >= 30 else [],
                # Pullback feature: distance from recent 20d high
                # Negative = pulled back (potential early entry)
                # Near 0 = at high (potentially extended / crowded)
                "pct_from_20d_high": round(
                    (closes[-1] / max(closes[-20:]) - 1) * 100
                    if len(closes) >= 20 else 0, 2
                ),
                "above_ma50":  (closes[-1] > sum(closes[-50:])/50)   if len(closes) >= 50  else False,
                "above_ma200": (closes[-1] > sum(closes[-200:])/200)  if len(closes) >= 200 else False,
            }

        except Exception:
            time.sleep(1 * (attempt + 1))
            continue

    return {"ticker": ticker, "status": "error"}



# ============================================================
# SCORING ENGINE
# ============================================================

def score_stock(data, account_type="TFSA_core", strategy_profile=None):
    """
    Score 0–100 using weighted pillars tailored to your profile.
    Returns (total_score, pillar_scores, reasons, flags)
    """
    if data.get("status") != "ok":
        return 0, {}, [], []

    pillars = {}
    reasons = []
    flags   = []
    w       = PROFILE["weights"]

    # ── 1. MOMENTUM (22 pts) ─────────────────────────────
    # FIX (2026-08-15, v4.2): reverted most of the V2 (2026-05-03) change
    # that raised this cap 20->35 -- that revision's own comment cited
    # "momentum factor HEALTHY every run" as justification, but that check
    # (check_momentum_factor_health) only measures whether rising SCORES
    # correlate with rising PRICES, near-tautological since score already
    # includes momentum -- not whether momentum predicts FUTURE win/loss.
    # Measured directly against 1,103 resolved 90-100-tier picks: within
    # that tier, WINNERS averaged LOWER perf_90d (26.15 vs 29.87), lower
    # perf_30d (7.76 vs 10.00), and lower rs_rating (76.18 vs 81.60) than
    # LOSERS -- momentum is inversely predictive at the extreme end this
    # pillar was weighted to chase. 35pts let it dominate the composite
    # score (vs growth/value/safety capped at 15/12/13) and, combined with
    # uncapped bonus stacking below, put 56% of the entire 90-100 tier at
    # score=100 exactly -- a tier where score no longer differentiates
    # winners from losers at all (97.31 vs 97.89 average, on a 10-point
    # tier). Tiers/sub-values below rescaled proportionally (22/35), not
    # just the outer cap, so 30D confirmation still has real headroom to
    # matter rather than being swallowed by an already-maxed 90D score.
    # 90D momentum (primary — 14pts max)
    mom = 0
    if data["perf_90d"] > 20:    mom = 14; reasons.append(f"🚀 Strong 90d: +{data['perf_90d']}%")
    elif data["perf_90d"] > 10:  mom = 11; reasons.append(f"📈 Good 90d: +{data['perf_90d']}%")
    elif data["perf_90d"] > 5:   mom = 7;  reasons.append(f"📈 Positive 90d: +{data['perf_90d']}%")
    elif data["perf_90d"] > 0:   mom = 4
    elif data["perf_90d"] > -10: mom = 1
    else: mom = 0; flags.append(f"⚠️ Negative 90d trend: {data['perf_90d']}%")

    # 30D confirmation (8pts max)
    if data["perf_30d"] > 5:    mom = min(22, round(mom + 8, 1)); reasons.append(f"📈 30d momentum: +{data['perf_30d']}%")
    elif data["perf_30d"] > 2:  mom = min(22, round(mom + 5, 1))
    elif data["perf_30d"] > 0:  mom = min(22, round(mom + 3, 1))
    elif data["perf_30d"] < -5: mom = max(0,  round(mom - 3, 1));  flags.append(f"⚠️ 30d pullback: {data['perf_30d']}%")
    pillars["momentum"] = round(mom, 1)

    # ── PULLBACK BONUS: Strong trend + short-term pullback ───────
    # This is the real alpha zone (score 60-74 outperforms 90-100).
    # A stock in a strong trend that has pulled back slightly to MA support
    # = early entry, not crowded = higher forward return probability.
    # Doc 22/23: "strong_trend + pullback = actual edge"
    # Kept at the same absolute +6/-4 as before the momentum cap shrank --
    # unlike the cap itself, these were never shown to be miscalibrated,
    # and against a smaller 22pt base they now carry proportionally more
    # weight (27%/18% of the pillar vs 17%/11% before), which is the
    # right direction: strengthening the anti-chasing correction rather
    # than diluting it further.
    pct_from_high = data.get("pct_from_20d_high", 0)
    above_ma50    = data.get("above_ma50", True)
    above_ma200   = data.get("above_ma200", True)
    strong_trend  = above_ma50 and above_ma200
    pullback_zone = -8 <= pct_from_high <= -1  # pulled 1-8% from 20d high

    if strong_trend and pullback_zone:
        pullback_bonus = 6
        reasons.append(f"📉 Pullback entry: {pct_from_high:.1f}% from 20d high (trend intact)")
        pillars["momentum"] = min(22, mom + pullback_bonus)
    elif pct_from_high < -12:
        flags.append(f"⚠️ Deep pullback: {pct_from_high:.1f}% from 20d high")

    # Extension penalty: at/above 20d high = potentially crowded
    if pct_from_high >= 0 and data["perf_30d"] > 10:
        extension_penalty = 4
        flags.append(f"⚠️ Extended: at 20d high + strong 30d momentum")
        pillars["momentum"] = max(0, pillars.get("momentum", mom) - extension_penalty)

    # ── 2. DIVIDEND INCOME (15 pts) — V2: reduced from 20 ──
    # Dividend income matters for FHSA/TFSA income but should not
    # equal momentum weight. A 5% yield with no momentum trend
    # historically underperforms RS leaders.
    div = 0
    dy = data["div_yield"]
    dy_display = round(dy, 2)  # use capped value from fetch
    if dy > 6:    div = 20; reasons.append(f"💰 Exceptional yield: {dy_display}%")
    elif dy > 4:  div = 16; reasons.append(f"💰 Strong yield: {dy_display}%")
    elif dy > 2.5: div = 12; reasons.append(f"💰 Good yield: {dy_display}%")
    elif dy > 1:  div = 7;  reasons.append(f"💰 Dividend: {dy_display}%")
    elif dy > 0:  div = 3

    if 0 < data["days_to_ex_div"] <= 30:
        div = min(15, div + 5)
        reasons.append(f"📅 Ex-div in {data['days_to_ex_div']} days — collect soon!")
    pillars["dividend_income"] = min(15, div)  # V2: cap 15 (was 20)

    # ── 3. GROWTH (20 pts) ───────────────────────────────
    grow = 0
    rg = data["rev_growth"]
    eg = data["earn_growth"]

    if rg > 30:   grow += 10; reasons.append(f"📊 Revenue growth: +{rg}%")
    elif rg > 15: grow += 7;  reasons.append(f"📊 Revenue growth: +{rg}%")
    elif rg > 5:  grow += 4
    elif rg < -10: flags.append(f"⚠️ Declining revenue: {rg}%")

    if eg > 30:   grow += 10; reasons.append(f"📊 Earnings growth: +{eg}%")
    elif eg > 15: grow += 7;  reasons.append(f"📊 Earnings growth: +{eg}%")
    elif eg > 5:  grow += 4
    elif eg < -15: flags.append(f"⚠️ Earnings declining: {eg}%")

    if data["roe"] > 20:  grow = min(20, grow + 3); reasons.append(f"💪 Strong ROE: {data['roe']}%")
    elif data["roe"] > 12: grow = min(20, grow + 1)
    # FIX (2026-08-15, v4.2): restored to 20 (V2's cut to 15 reverted --
    # see MOMENTUM's FIX comment above). earn_growth showed a 97.45-point
    # winner/loser gap within the 90-100 tier (217.15 vs 119.71 avg) --
    # the strongest real differentiator measured, yet was capped below
    # momentum's inverted-predictive-power pillar. Internal buildup above
    # (rev_growth max 10 + earn_growth max 10 + ROE bonus, intermediate-
    # capped at 20) was already sized for this cap -- V2 only lowered the
    # final clamp, so no other rescaling needed here.
    pillars["growth"] = min(20, grow)

    # ── 4. VALUE (16 pts) ────────────────────────────────
    # FIX (2026-08-15, v4.2): raised to 16 -- above even the pre-V2 cap of
    # 15 (V2 had cut it to 12). pe_ratio showed the 2nd-strongest winner/
    # loser gap measured within the 90-100 tier (24.07 vs 31.55 avg, a
    # 7.48pt spread) after earn_growth, yet was the most-cut pillar in the
    # V2 revision that overweighted momentum. Also fixes a real bug found
    # while doing this: the PEG and upside bonuses below used their own
    # premature `min(12, ...)` clamps -- for a cheap stock already at
    # val=15 (pe<12), adding a PEG bonus computed `min(12, 15+3)=12`,
    # silently *reducing* its score for having an additional good signal.
    # Bonuses now accumulate freely; only the single final clamp applies.
    val = 8  # Start at mid — not all stocks have PE
    pe = data["pe_ratio"]
    peg = data["peg_ratio"]
    upside = data["upside_target"]

    if pe:
        if pe < 12:   val = 15; reasons.append(f"💎 Very cheap: P/E {pe}")
        elif pe < 18: val = 12; reasons.append(f"✅ Fair value: P/E {pe}")
        elif pe < 28: val = 8
        elif pe < 45: val = 4
        elif pe > 80: val = 1; flags.append(f"⚠️ Expensive: P/E {pe}")

    if peg and peg < 1.0: val = val + 3; reasons.append(f"💎 PEG < 1: {peg} (undervalued vs growth)")
    if upside > 20: val = val + 3; reasons.append(f"🎯 Analyst upside: +{upside}%")
    elif upside > 10: val = val + 1
    pillars["value"] = min(16, val)

    # ── 5. SAFETY (15 pts) ───────────────────────────────
    # FIX (2026-08-15, v4.2): restored to 15 (V2's cut to 13 reverted --
    # see MOMENTUM's FIX comment above).
    safe_score = 15
    dd = abs(data["drawdown_high"])
    vol = data["volatility"]
    de = data["debt_equity"]

    # Drawdown penalty
    if account_type == "FHSA":
        if dd > 16: return 0, pillars, [], [f"❌ FHSA FAIL: {dd}% drawdown exceeds 16% hard limit"]
        elif dd > 12: safe_score -= 8; flags.append(f"⚠️ Approaching FHSA limit: {dd}% drawdown")
        elif dd > 8:  safe_score -= 4
    else:
        if dd > 35: safe_score -= 10; flags.append(f"⚠️ High drawdown: {dd}%")
        elif dd > 20: safe_score -= 5

    # Volatility penalty
    if vol > 4:   safe_score -= 4; flags.append(f"⚠️ High volatility: {vol}%/day")
    elif vol > 2.5: safe_score -= 2

    # Debt check
    if de is not None:
        if de > 200:  safe_score -= 4; flags.append(f"⚠️ High debt/equity: {de}")
        elif de > 100: safe_score -= 2

    pillars["safety"] = max(0, safe_score)

    # ── 6. VOLUME / LIQUIDITY (10 pts) ───────────────────
    vol_score = 0
    av = data["avg_volume"]
    if av > 5_000_000:   vol_score = 10
    elif av > 1_000_000: vol_score = 8; reasons.append(f"📊 Good liquidity")
    elif av > 500_000:   vol_score = 6
    elif av > 100_000:   vol_score = 4
    elif av > 50_000:    vol_score = 2
    else: vol_score = 0; flags.append(f"⚠️ Low liquidity: {av:,} avg volume")

    # Volume accumulation bonus — institutional smart money signal
    va = data.get("vol_accum_score", 0)
    if va >= 6:
        reasons.append(f"📈 Volume accumulation — up-day volume dominates")
    elif va <= -6:
        flags.append(f"⚠️ Volume distribution — selling pressure on down days")
    vol_score = max(0, min(10, vol_score + va))
    pillars["volume_liquidity"] = vol_score

    # ── BONUS SIGNALS ────────────────────────────────────
    bonus = 0
    bs = PROFILE["bonus_signals"]

    if data["div_yield"] > 5:              bonus += bs["dividend_yield_above_5pct"]
    elif data["div_yield"] > 3:            bonus += bs["dividend_yield_above_3pct"]
    if data["perf_90d"] > 10:             bonus += bs["perf_90d_above_10pct"]
    if data["perf_30d"] > 0:              bonus += bs["perf_30d_positive"]
    if 0 < data["days_to_ex_div"] <= 30:  bonus += bs["ex_dividend_within_30d"]
    if -25 < data["drawdown_high"] < -15: bonus += bs["near_52w_low_recovery"]  # Bounce potential

    # Analyst recommendation bonus
    if data["analyst_rec"] in ("strongBuy", "buy"):
        bonus += 8; reasons.append(f"✅ Analyst consensus: {data['analyst_rec']}")
    elif data["analyst_rec"] == "hold":
        bonus += 2
    elif data["analyst_rec"] in ("sell", "strongSell"):
        bonus -= 5; flags.append(f"⚠️ Analyst: {data['analyst_rec']}")

    # ── SHORT INTEREST RISK ───────────────────────────────
    # High short float = smart money betting against OR squeeze risk
    # Either way: it's a warning flag, not a hard disqualifier
    si = data.get("short_pct_float", 0)
    if si >= 20:
        bonus -= 10
        flags.append(f"🩳 HIGH SHORT INTEREST: {si}% of float sold short — elevated risk")
    elif si >= 10:
        bonus -= 5
        flags.append(f"🩳 Elevated short interest: {si}% of float")
    elif si >= 5:
        bonus -= 2  # mild caution, no flag shown

    # ── EARNINGS SURPRISE BONUS ──────────────────────────────────────────────
    # Recent beat/miss vs consensus — captured at fetch time from earnings_dates.
    # Addresses 90-100 tier PF problem: high scorers with earnings misses get
    # penalised; beat stocks get a nudge toward the ML-gated conviction tier.
    # Cap ±6 pts so it never dominates the score.
    _surp = data.get("earnings_surprise_pct")
    if _surp is not None:
        if _surp > 15:
            _earn_adj = 6
            reasons.append(f"📈 Strong earnings beat: +{_surp:.1f}% vs est. (strong_beat)")
        elif _surp > 5:
            _earn_adj = 4
            reasons.append(f"📈 Earnings beat: +{_surp:.1f}% vs est. (earnings_beat)")
        elif _surp < -5:
            _earn_adj = -3
            flags.append(f"⚠️ Earnings miss: {_surp:.1f}% vs est. (earnings_miss)")
        else:
            _earn_adj = 0
        bonus += max(-6, min(6, _earn_adj))

    # FIX (2026-08-15, v4.2): bonus was previously unbounded upward --
    # stacked news/earnings/analyst/etc bonuses could push an already
    # near-maxed pillar sum straight through the 100 ceiling, which is
    # part of how 56% of the 90-100 tier ended up saturated at exactly
    # score=100 (see MOMENTUM's FIX comment above). Capped here, before
    # it feeds into total, so it constrains the actual lever rather than
    # just the symptom downstream.
    bonus = max(-15, min(15, bonus))

    # ── STRATEGY ENGINE: Dynamic factor weights ─────────────────────────────
    if strategy_profile and _STRATEGY_ENGINE:
        # Approximate momentum percentile from perf_90d
        # (RS Rating is computed post-screen; this uses a calibrated proxy)
        _mom_pct = strategy_profile.get("_momentum_percentile")
        if _mom_pct is None:
            _p90 = data.get("perf_90d", 0) or 0
            if _p90 > 50:   _mom_pct = 97.0   # extreme — BB.TO +183%, BX spike
            elif _p90 > 35: _mom_pct = 94.0   # top tier
            elif _p90 > 20: _mom_pct = 88.0   # strong
            elif _p90 > 12: _mom_pct = 78.0   # sweet spot
            elif _p90 > 5:  _mom_pct = 62.0   # moderate
            else:            _mom_pct = 40.0   # weak
        _wp = apply_strategy_weights(pillars, strategy_profile, _mom_pct)
        total = sum(_wp.values()) + bonus
        pillars = _wp
    else:
        total = sum(pillars.values()) + bonus
    total = round(max(0, min(100, total)), 1)  # always clean 1dp

    # ── ITEM 5: MOMENTUM SKIP PERIOD ─────────────────────────────────────────
    # Research: Moskowitz, Ooi, Pedersen — 12m return MINUS 1m return.
    # Removes month-end reversal noise from momentum signal.
    # When 30d momentum is negative but 90d is strong: skip-adjusted momentum
    # is weaker than raw 90d suggests. Apply a small penalty.
    perf_90d = data.get("perf_90d", 0) or 0
    perf_30d = data.get("perf_30d", 0) or 0
    skip_adj_momentum = perf_90d - perf_30d  # 90d minus 1m skip
    if skip_adj_momentum < 0 and perf_90d > 5:
        # Recent month reversed — penalise slightly
        skip_penalty = min(5, abs(skip_adj_momentum) * 0.3)
        total = max(0, total - skip_penalty)
        if skip_penalty >= 2:
            flags.append(f"⚠️ Momentum skip: 90d strong but 30d reversing ({perf_30d:+.1f}%)")

    # ── ITEM 6: GEOMETRIC MEAN FOR HIGH-SIGNAL STACKS ────────────────────────
    # When 3+ signals aligned, additive stacking inflates scores.
    # Research: geometric mean is more conservative and better calibrated.
    # Score 90-100 wins only 48% — this addresses the root cause.
    # FIX (2026-08-15, v4.2): "strong momentum" threshold rescaled 20->13.
    # It was calibrated as 20/35 (57%) of the pre-v4.2 momentum cap; left
    # at 20 against the new 22pt cap it would mean 91% of max, which would
    # have silently made this signal fire far less often -- neutering part
    # of this mechanism as an unreviewed side effect of MOMENTUM's cap cut
    # above. 13/22 preserves the original ~57% relative meaning.
    active_signals = sum([
        1 if pillars.get("momentum", 0) > 13       else 0,  # strong momentum
        1 if pillars.get("fundamentals", 0) > 20   else 0,  # strong fundamentals (note: "fundamentals" is not a pillar key set elsewhere -- pre-existing, always 0)
        1 if bonus > 8                              else 0,  # news/analyst boost
        1 if data.get("rs_rating", 0) > 80         else 0,  # strong RS
    ])
    if active_signals >= 3 and total > 70:
        # Geometric mean correction: compress top-heavy scores
        # Formula: GM = (score^0.85) adjusted back to same scale
        gm_score = (_math.pow(total / 100, 0.85)) * 100
        # Blend: 60% geometric mean + 40% original (not full replacement)
        total = round(0.60 * gm_score + 0.40 * total, 1)
        total = round(max(0, min(100, total)), 1)

    # ── V2: Diminishing returns above 85 ─────────────────
    # Prevents late-stage momentum from inflating scores to 95+.
    # Score 90-100 historically wins 39% — this caps crowded breakouts.
    # Above 85: each additional raw point = 0.4 calibrated points (v4.1 — Jun 26 2026).
    # Was 0.6 — too soft. Raw 100 landed at 94 (see BAC 94.2 on Jun 26).
    # At 0.4: raw 100 → 91, raw 94 → 88.6 (shifts bonus-stacked names to 75-89).
    # Preserves ordinal ordering and ML gate ≥90 diagnostic — unlike hard ceiling.
    if total > 85:
        excess   = total - 85
        adjusted = 85 + (excess * 0.4)
        total    = round(min(100, adjusted), 1)

    # ── PERFORMANCE BLACKLIST CAP ─────────────────────────────────────────────
    # Chronic 90-100 losers are capped at 74 — keeps them in universe for
    # lower-tier consideration but prevents basket pollution.
    ticker = data.get("ticker", "")
    if ticker in SCORE_CAP_74 and total > 74:
        flags.append(f"⚠️ Score capped at 74 (performance blacklist — chronic 90-100 loser)")
        total = 74.0

    # ── PATTERN SIGNAL BOOST (from pattern_agent.py) ──────────────────────────
    # Applied last — after all caps — so it nudges but never overrides safety rules.
    # CONSIDER: +3 pts (3+ day streak + rising velocity)
    # AVOID:    -5 pts (falling score + poor PF)
    # Cap boost at +5 / -5 to prevent pattern from dominating fundamentals.
    if ticker in _PATTERN_SIGNALS:
        _ps_data  = _PATTERN_SIGNALS[ticker]
        _ps_boost = float(_ps_data.get("boost", 0))
        _ps_act   = _ps_data.get("action", "")
        if _ps_boost != 0:
            _ps_boost = max(-5.0, min(5.0, _ps_boost))
            total     = round(max(0, min(100, total + _ps_boost)), 1)
            _icon     = "🔁" if _ps_boost > 0 else "⚠️"
            flags.append(f"{_icon} Pattern {_ps_act}: {_ps_boost:+.0f}pts — "
                         f"{_ps_data.get('reason', '')}")

    return total, pillars, reasons, flags


def classify_pick(data, score, account_type):
    """Generate pick type, action, hold period, and expected return"""

    dy   = data["div_yield"]
    p90  = data["perf_90d"]
    p30  = data["perf_30d"]
    dd   = abs(data["drawdown_high"])
    rec  = data["analyst_rec"]
    up   = data["upside_target"]
    next_earn = data["next_earnings"]
    ex_div = data["ex_div_date"]

    # Determine pick category
    if account_type == "FHSA":
        category = "FHSA Conservative Growth"
        hold_days = 180
        risk_label = "LOW"
    elif dy > 4 and p90 > 0:
        category = "INCOME + GROWTH"
        hold_days = 365
        risk_label = "MODERATE"
    elif dy > 2 and p90 > 5:
        category = "DIVIDEND GROWTH"
        hold_days = 365
        risk_label = "MODERATE"
    elif p90 > 20 and dd < 25:
        category = "SWING"
        hold_days = 30
        risk_label = "HIGH"
    elif p90 > 10:
        category = "GROWTH CORE"
        hold_days = 180
        risk_label = "MODERATE-HIGH"
    elif dy > 4:
        category = "INCOME"
        hold_days = 365
        risk_label = "MODERATE"
    else:
        category = "WATCH"
        hold_days = 90
        risk_label = "MODERATE"

    # Suggested position size based on account + risk
    if account_type == "FHSA":
        if score >= 75: amount = 50
        elif score >= 60: amount = 30
        else: amount = 20
    elif category == "SWING":
        amount = 100   # Your cap
    elif score >= 80:
        amount = 300
    elif score >= 65:
        amount = 200
    else:
        amount = 100

    # Expected return range (probability-weighted)
    daily_rate = p90 / 90 if p90 else p30 / 30 if p30 else 1
    base_return = daily_rate * hold_days

    # For income/dividend stocks, anchor expected return to yield — not momentum
    # Momentum-based return is unreliable for REITs and dividend stocks
    is_income = "INCOME" in category or "DIVIDEND" in category
    if is_income and dy > 0:
        annual_yield  = dy  # already in %
        hold_yield    = round(annual_yield * (hold_days / 365), 1)
        price_upside  = max(0.0, round(base_return * 0.3, 1))
        low  = max(round(hold_yield * 0.7, 1), round(annual_yield * 0.05, 1))
        high = max(round(hold_yield + price_upside, 1), round(annual_yield * 0.15, 1))
        prob = 72 if dy > 4 else 65
    elif account_type == "FHSA":
        low = round(base_return * 0.4, 1)
        high = round(base_return * 1.5, 1)
        prob = 68 if base_return > 0 else 35
    elif category == "SWING":
        low = round(base_return * 0.2, 1)
        high = round(base_return * 2.5, 1)
        prob = 52 if base_return > 0 else 45
    else:
        low = round(base_return * 0.45, 1)
        high = round(base_return * 1.9, 1)
        prob = 62 if base_return > 0 else 40

    # Build action statement
    action_parts = []

    if amount: action_parts.append(f"Suggested: ${amount}")

    if category == "SWING":
        action_parts.append(f"Swing trade — target exit in {hold_days} days")
        if next_earn != "N/A":
            action_parts.append(f"⚠️ EXIT BEFORE earnings on {next_earn}")
    elif "INCOME" in category or "DIVIDEND" in category:
        action_parts.append(f"Hold {hold_days} days for income cycle")
        if ex_div != "N/A" and 0 < data["days_to_ex_div"] <= 45:
            action_parts.append(f"Buy before {ex_div} to capture ${data['div_rate']:.2f}/share dividend")
    else:
        action_parts.append(f"Core hold — review in {hold_days} days")

    if up > 15 and rec in ("buy", "strongBuy"):
        action_parts.append(f"Analyst target: ${data['target_price']} (+{up}% upside)")

    # Exit trigger
    if category == "SWING":
        stop = round(data["price"] * 0.88, 2)   # 12% stop
        target = round(data["price"] * (1 + min(high/100, 0.25)), 2)
        exit_note = f"Stop loss: ${stop} | Target: ${target} | Hard exit before {next_earn}"
    elif account_type == "FHSA":
        stop = round(data["price"] * 0.84, 2)   # 16% stop
        exit_note = f"FHSA stop: ${stop} (16% rule). Review if drawdown hits 12%."
    else:
        exit_note = f"Monthly review. Reassess if fundamentals deteriorate or div cut."

    # Venue + account tag — broker-agnostic
    venue = "STOCK_ACCOUNT"
    if account_type == "FHSA":
        tag = "[FHSA]"
    else:
        tag = "[TFSA]"

    # ── OPTIONS ELIGIBILITY ──────────────────────────────
    # TFSA only: covered calls on floor/income picks, CSPs on growth dips
    # Rules: US equity, market cap implied >$5B (avg_volume proxy), earnings >21 days away
    options_eligible  = False
    suggested_play    = "none"
    est_premium_pct   = 0.0   # estimated monthly premium as % of stock price

    if account_type != "FHSA":  # No options in FHSA
        # Earnings safety buffer: options need > 21 days to earnings
        days_to_earn = 999
        if next_earn and next_earn != "N/A":
            try:
                from datetime import datetime as _dt
                earn_dt     = _dt.strptime(next_earn, "%b %d, %Y")
                days_to_earn = (earn_dt - _dt.now()).days
            except Exception:
                days_to_earn = 999

        # Liquidity proxy: avg_volume > 500k suggests enough options open interest
        liquid_enough = data.get("avg_volume", 0) > 500_000
        earnings_safe = days_to_earn > 21

        if liquid_enough and earnings_safe and regime_safe(account_type):
            options_eligible = True

            # ATR-based premium estimate (monthly, ~30 days)
            # Formula: ATR14 × multiplier × √(30/252)
            # multiplier: 0.7=stable, 1.0=normal growth, 1.3=high-vol
            atr = data.get("volatility", 2.0) / 100 * data.get("price", 1)  # approx ATR from daily vol%
            is_high_vol  = data.get("volatility", 0) > 3.0
            is_stable    = "INCOME" in category or "DIVIDEND" in category
            multiplier   = 1.3 if is_high_vol else (0.7 if is_stable else 1.0)
            import math
            raw_premium  = atr * multiplier * math.sqrt(30 / 252)
            est_premium_pct = round(raw_premium / max(data.get("price", 1), 0.01) * 100, 2)

            # Pick the right options strategy
            if is_stable or "FLOOR" in category.upper():
                suggested_play = "covered_call"   # Own the stock → sell calls above
            elif score >= 60 and data.get("perf_30d", 0) < 0 and data.get("rsi_approx", 50) < 60:
                suggested_play = "csp"            # Growth stock dipping → sell puts below
            elif category == "SWING":
                suggested_play = "covered_call"   # Swing positions → monetize with short-dated calls
            else:
                suggested_play = "covered_call"   # Default to covered call

    return {
        "category":         category,
        "venue":            venue,
        "tag":              tag,
        "hold_days":        hold_days,
        "risk_label":       risk_label,
        "amount":           amount,
        "action":           " | ".join(action_parts),
        "exit_note":        exit_note,
        "exp_low":          low,
        "exp_high":         high,
        "exp_prob":         prob,
        "options_eligible": options_eligible,
        "suggested_play":   suggested_play,
        "est_premium_pct":  est_premium_pct,
        "short_interest":   data.get("short_pct_float", 0),
        "next_earnings":    data.get("next_earnings", "N/A"),
        "earnings_date_status": data.get("earnings_date_status"),
    }


def regime_safe(account_type):
    """Options are disabled in BEAR regime — too much assignment risk"""
    # Pulled from portfolio_engine at runtime if available
    try:
        from portfolio_engine import CONFIG
        regime = CONFIG.get("current_regime", "NORMAL")
        return regime not in ("BEAR",)
    except Exception:
        return True  # default to allow if can't determine


# ============================================================
# HARD FILTER — INSTANT DISQUALIFICATION
# ============================================================

def passes_hard_filters(data, account_type):
    hf = PROFILE["hard_filters"]
    if data["price"] < hf["min_price"]:
        return False, "Price below minimum"
    if data["avg_volume"] < hf["min_volume"]:
        return False, f"Low volume: {data['avg_volume']:,}"
    if data["pe_ratio"] and data["pe_ratio"] > hf["max_pe_ratio"]:
        return False, f"P/E too high: {data['pe_ratio']}"

    max_dd = hf["max_drawdown_fhsa_pct"] if account_type == "FHSA" else hf["max_drawdown_tfsa_pct"]
    if abs(data["drawdown_high"]) > max_dd:
        return False, f"Drawdown {abs(data['drawdown_high'])}% exceeds {max_dd}% limit"

    return True, "OK"


# ============================================================
# MAIN SCREENER — THE BRAIN
# ============================================================

def run_full_screen(max_tickers=None, verbose=True, strategy_profile=None):
    """
    Screen the full universe. Returns ranked picks per account.
    max_tickers: limit for testing (None = full universe)
    """

    tickers = ALL_TICKERS[:max_tickers] if max_tickers else ALL_TICKERS
    if verbose: print(f"\n🔍 Screening {len(tickers)} tickers...")

    # --- Fetch all data in parallel (5 workers = polite to Yahoo) ---
    raw_data = []
    failed   = []

    with ThreadPoolExecutor(max_workers=5) as pool:
        futures = {pool.submit(fetch_ticker_full, t): t for t in tickers}
        done = 0
        for future in as_completed(futures):
            done += 1
            result = future.result()
            if result and result.get("status") == "ok":
                raw_data.append(result)
            else:
                failed.append(futures[future])

            if verbose and done % 20 == 0:
                print(f"  ↳ Fetched {done}/{len(tickers)} ({len(raw_data)} ok, {len(failed)} failed)")

    if verbose:
        print(f"\n✅ Data fetched: {len(raw_data)} stocks | ❌ Failed: {len(failed)}")
    if failed:
        print(f"   ⚠️  Unavailable tickers: {', '.join(sorted(failed)[:8])}")
        print(f"     → Check if delisted/renamed; swap out in UNIVERSE if persistent")

    # ── Drop tracking (2026-10-25) ──────────────────────────────────────
    # Every universe name that reaches NO bucket gets a recorded stage +
    # reason. Until now these vanished silently: the 2026-10-25 data
    # quality scan found 216 screened → 113 in all_scores with no
    # attributable cause. Events are recorded per ticker as the funnel
    # runs; the most-terminal stage wins (a name sector-capped out of its
    # last bucket outranks an earlier below-floor note).
    _events = {}   # ticker → (stage, reason)
    _PRIO = {"fetch": 0, "hard_filter": 1, "below_floor": 2,
             "earnings_cut": 3, "sector_cap": 4}
    def _note(ticker, stage, reason):
        cur = _events.get(ticker)
        if cur is None or _PRIO[stage] >= _PRIO[cur[0]]:
            _events[ticker] = (stage, reason)
    for _ft in failed:
        _note(_ft, "fetch", "yfinance returned no usable price history")
    _pass_info = {}   # ticker → (fhsa_ok, fhsa_reason, fhsa_score, tfsa_ok, tfsa_reason, tfsa_score)

    # --- Score everything for both accounts ---
    fhsa_candidates   = []
    tfsa_core_cands   = []
    tfsa_swing_cands  = []
    tfsa_income_cands = []

    for d in raw_data:

        # FHSA pass
        ok, reason = passes_hard_filters(d, "FHSA")
        _f_score = None
        if ok:
            score, pillars, reasons, flags = score_stock(d, "FHSA", strategy_profile=strategy_profile)
            _f_score = score
            if score >= 45:
                pick = classify_pick(d, score, "FHSA")
                fhsa_candidates.append({
                    "ticker": d["ticker"], "score": score,
                    "data": d, "pillars": pillars,
                    "reasons": reasons, "flags": flags, "pick": pick
                })

        # TFSA pass
        ok_tfsa, reason_tfsa = passes_hard_filters(d, "TFSA")
        _t_score = None
        if ok_tfsa:
            score_t, pillars_t, reasons_t, flags_t = score_stock(d, "TFSA_core", strategy_profile=strategy_profile)
            _t_score = score_t
            if score_t >= 40:
                pick_t = classify_pick(d, score_t, "TFSA_core")

                # Route to the right bucket
                if pick_t["category"] == "SWING":
                    tfsa_swing_cands.append({
                        "ticker": d["ticker"], "score": score_t,
                        "data": d, "pillars": pillars_t,
                        "reasons": reasons_t, "flags": flags_t, "pick": pick_t
                    })
                elif "INCOME" in pick_t["category"] or "DIVIDEND" in pick_t["category"]:
                    tfsa_income_cands.append({
                        "ticker": d["ticker"], "score": score_t,
                        "data": d, "pillars": pillars_t,
                        "reasons": reasons_t, "flags": flags_t, "pick": pick_t
                    })
                else:
                    tfsa_core_cands.append({
                        "ticker": d["ticker"], "score": score_t,
                        "data": d, "pillars": pillars_t,
                        "reasons": reasons_t, "flags": flags_t, "pick": pick_t
                    })

        _pass_info[d["ticker"]] = (ok, reason, _f_score, ok_tfsa, reason_tfsa, _t_score)

    # Classify fetched names that no bucket claimed (filter / floor) ──
    _claimed_now = {c["ticker"] for c in fhsa_candidates + tfsa_core_cands
                    + tfsa_swing_cands + tfsa_income_cands}
    for _t, (_ok, _rsn, _fs, _okt, _rsnt, _ts) in _pass_info.items():
        if _t in _claimed_now:
            continue
        if not _ok and not _okt:
            _note(_t, "hard_filter", f"FHSA: {_rsn} · TFSA: {_rsnt}")
        else:
            _bits = []
            if not _ok:
                _bits.append(f"FHSA filter: {_rsn}")
            elif _fs is not None:
                _bits.append(f"FHSA score {_fs:.0f} < 45")
            if not _okt:
                _bits.append(f"TFSA filter: {_rsnt}")
            elif _ts is not None:
                _bits.append(f"TFSA score {_ts:.0f} < 40")
            _note(_t, "below_floor", " · ".join(_bits) or "below score floors")

    # Sort by score descending
    fhsa_candidates.sort(  key=lambda x: x["score"], reverse=True)
    tfsa_core_cands.sort(  key=lambda x: x["score"], reverse=True)
    tfsa_swing_cands.sort( key=lambda x: x["score"], reverse=True)
    tfsa_income_cands.sort(key=lambda x: x["score"], reverse=True)

    # ── Earnings surprise enrichment — top-50 unique tickers only ────────────
    # Fetching earnings_dates on all 252 tickers adds ~95s to runtime.
    # Collect the top-15 per bucket (at most 50 unique), fetch surprise pct
    # for those only, patch data dicts, re-score, re-sort.
    try:
        import yfinance as _yfe
        _earn_seen  = {}   # ticker → surprise_pct
        _earn_picks = []   # list of pick dicts to enrich
        for _cands in [fhsa_candidates, tfsa_core_cands,
                        tfsa_income_cands, tfsa_swing_cands]:
            for _ep in _cands[:15]:
                if _ep["ticker"] not in _earn_seen:
                    _earn_seen[_ep["ticker"]] = None
                    _earn_picks.append(_ep)
                if len(_earn_seen) >= 50:
                    break
            if len(_earn_seen) >= 50:
                break

        for _ep in _earn_picks:
            try:
                _yt   = _yfe.Ticker(_ep["ticker"])
                _edf  = _yt.earnings_dates
                if (_edf is not None and not _edf.empty
                        and "Surprise(%)" in _edf.columns):
                    _ev = _edf["Surprise(%)"].dropna()
                    if not _ev.empty:
                        _earn_seen[_ep["ticker"]] = round(float(_ev.iloc[0]), 1)
            except Exception:
                pass

        # Patch data dicts and re-score only picks whose surprise was found
        def _repatch(candidates, acct):
            changed = False
            for _p in candidates:
                _surp = _earn_seen.get(_p["ticker"])
                if _surp is None:
                    continue
                _p["data"]["earnings_surprise_pct"] = _surp
                _ns, _npl, _nrs, _nfl = score_stock(
                    _p["data"], acct, strategy_profile=strategy_profile)
                _p["score"]   = _ns
                _p["pillars"] = _npl
                _p["reasons"] = _nrs
                _p["flags"]   = _nfl
                changed = True
            return changed

        if _repatch(fhsa_candidates,   "FHSA"):
            fhsa_candidates.sort(  key=lambda x: x["score"], reverse=True)
        if _repatch(tfsa_core_cands,   "TFSA_core"):
            tfsa_core_cands.sort(  key=lambda x: x["score"], reverse=True)
        if _repatch(tfsa_income_cands, "TFSA_core"):
            tfsa_income_cands.sort(key=lambda x: x["score"], reverse=True)
        if _repatch(tfsa_swing_cands,  "TFSA_core"):
            tfsa_swing_cands.sort( key=lambda x: x["score"], reverse=True)

        if verbose and any(v is not None for v in _earn_seen.values()):
            _n_found = sum(1 for v in _earn_seen.values() if v is not None)
            print(f"  📊 Earnings surprise: {_n_found}/{len(_earn_seen)} tickers enriched")
    except Exception as _earn_err:
        if verbose:
            print(f"  ⚠️  Earnings enrichment skipped: {_earn_err}")

    # ── Earnings filter on swings ───────────────────────────
    # Rule: no new swing entry within 14 days of earnings
    # This is the single highest-risk reduction change
    try:
        from risk_engine import filter_swing_earnings
        tfsa_swing_cands, blocked = filter_swing_earnings(tfsa_swing_cands, buffer_days=14)
        for _bp in blocked:
            _note(_bp["ticker"], "earnings_cut", "swing entry within 14 days of earnings")
        if blocked and verbose:
            print(f"   ⚠️  Earnings filter: blocked {len(blocked)} swing picks near earnings")
    except ImportError:
        # Inline fallback if risk_engine not yet imported
        safe_swings = []
        for pick in tfsa_swing_cands:
            ne = pick.get("data", {}).get("next_earnings", "N/A")
            days_to = 999
            if ne and ne != "N/A":
                try:
                    earn_dt  = datetime.strptime(ne, "%b %d, %Y")
                    days_to  = (earn_dt - datetime.now()).days
                except:
                    pass
            pick["days_to_earnings"] = days_to
            if days_to <= 14:
                _note(pick["ticker"], "earnings_cut", f"earnings in {days_to}d (swing block)")
                pick.setdefault("flags", []).append(f"🚨 EARNINGS in {days_to}d — blocked")
            else:
                safe_swings.append(pick)
        tfsa_swing_cands = safe_swings

    # ── Sector cap on all buckets ───────────────────────────
    try:
        from portfolio_engine import apply_sector_cap, CONFIG
        # Derive regime from breadth — more accurate than static CONFIG key
        _pct200 = sum(1 for d in raw_data if d.get("above_ma200", False)) / max(len(raw_data), 1)
        regime_now  = "BULL" if _pct200 >= 0.65 else ("BEAR" if _pct200 < 0.35 else "NORMAL")
        max_sect    = CONFIG.get("risk_rules", {}).get("max_picks_per_sector", 2)
        tfsa_core_cands,   _cap_rm_core = apply_sector_cap(tfsa_core_cands,   max_sect, regime=regime_now)
        tfsa_income_cands, _cap_rm_inc  = apply_sector_cap(tfsa_income_cands, max_sect, regime=regime_now)
        fhsa_candidates,   _cap_rm_fhsa = apply_sector_cap(fhsa_candidates,   max_sect, regime=regime_now)
        for _rm in _cap_rm_core + _cap_rm_inc + _cap_rm_fhsa:
            _note(_rm["ticker"], "sector_cap", _rm.get("reason", "sector cap"))
    except ImportError:
        pass

    # ── Final drop accounting ───────────────────────────────────────────
    _final_tickers = {p["ticker"] for p in fhsa_candidates + tfsa_core_cands
                      + tfsa_income_cands + tfsa_swing_cands}
    dropped = {t: {"stage": s, "reason": r}
               for t, (s, r) in _events.items() if t not in _final_tickers}
    for d in raw_data:
        if d["ticker"] not in _final_tickers and d["ticker"] not in dropped:
            dropped[d["ticker"]] = {"stage": "unclassified",
                                    "reason": "left the funnel without a recorded stage"}
    drop_counts = {}
    for _dv in dropped.values():
        drop_counts[_dv["stage"]] = drop_counts.get(_dv["stage"], 0) + 1
    if verbose and dropped:
        print(f"\n📉 Drop accounting: {len(dropped)} of {len(tickers)} universe names reached no bucket")
        for _st, _n in sorted(drop_counts.items(), key=lambda kv: -kv[1]):
            _names = sorted(t for t, v in dropped.items() if v["stage"] == _st)
            print(f"     {_st}: {_n} — {', '.join(_names[:6])}{' …' if len(_names) > 6 else ''}")

    # ── Public lookup scores (feed fix, Tolulope ruling 2026-12-23;
    #    feed fix 2, external review 2026-12-23) ─────────────────────
    # "Keep verdict, fix the feed": sector cap, account hard filters,
    # score floors and the earnings cut are PICK machinery — they must
    # never decide whether a name has a public score. A fetched name
    # with NO bucket score gets a raw public score (TFSA_core scoring,
    # no filter/floor/cap) so it stops reading as unscored. A name
    # WITH a bucket score gets no public_raw entry at all: bucket
    # scores are post earnings-surprise re-score, public_raw is not,
    # and the old max-wins union inflated 35 names 1-2 pts by letting
    # the pre-adjustment raw outrank an earnings-lowered bucket
    # score. The earnings adjustment must be able to LOWER the
    # public score. Buckets, picks and account rules are untouched.
    # A hard-filter failure (drawdown / P/E / volume / price) rides
    # along as "caution" so the feed + lookup page keep the reason
    # beside the score (NVDA drawdown, TSLA/SHOP P/E); the frozen
    # card does not read it.
    # Review 4 (2026-12-23): the public score uses FIXED NEUTRAL
    # weights for every name. Bucket scores carry the regime
    # strategy profile (run_daily checks FULL_EXPOSURE before
    # CAUTIOUS, so weights flipped DEFENSIVE->RISK_ON while the
    # public regime read NEUTRAL both days — verdicts moved on a
    # label nobody saw). strategy_profile=None = all pillar
    # weights 1.0, no momentum curve, every day. Regime ships as a
    # context field on the feed, never as a weight. Account
    # buckets/picks keep the regime profile untouched.
    # Final fix (2026-12-23): earnings surprise OUT of the public
    # score. Enrichment above patches surprise into only the
    # top-50 names ranked by REGIME-WEIGHTED bucket scores, so
    # which names carried the ±6 surprise bonus depended on the
    # regime label (16/251 public scores, 1 verdict) — a regime
    # leak into a neutral score. Score a copy with surprise
    # stripped; d itself (account path) keeps it untouched.
    public_raw = {}
    for d in raw_data:
        _t = d.get("ticker")
        if not _t:
            continue
        try:
            _pd = dict(d)
            _pd["earnings_surprise_pct"] = None
            _ts = score_stock(_pd, "TFSA_core",
                              strategy_profile=None)[0]
        except Exception:
            continue  # true no-data: stays unscored, reason stands
        _tfsa_ok, _tfsa_reason = _pass_info.get(
            _t, (None, None, None, None, None, None))[3:5]
        public_raw[_t] = {
            "score": round(float(_ts), 1),
            "sector": d.get("sector") or "Unknown",
            "caution": None if _tfsa_ok else _tfsa_reason}

    # Lookup-only majors are fetched below (LOOKUP_ONLY_TICKERS,
    # module level) for the public feed only.
    lookup_prices = {}
    _lookup_fetched = set()
    _lookup_scored = set()
    _lookup_want = [t for t in LOOKUP_ONLY_TICKERS
                    if t not in public_raw and t not in set(tickers)]
    if _lookup_want and not max_tickers:
        with ThreadPoolExecutor(max_workers=5) as pool:
            _lf = {pool.submit(fetch_ticker_full, t): t
                   for t in _lookup_want}
            for _fut in as_completed(_lf):
                _lt = _lf[_fut]
                try:
                    _ld = _fut.result()
                except Exception:
                    _ld = None
                if _ld and _ld.get("status") == "ok":
                    _lookup_fetched.add(_lt)
                    try:
                        _ls = score_stock(
                            _ld, "TFSA_core",
                            strategy_profile=None)[0]  # neutral, review 4
                    except Exception:
                        continue
                    _lok, _lreason = passes_hard_filters(_ld, "TFSA")
                    public_raw[_lt] = {
                        "score": round(float(_ls), 1),
                        "sector": _ld.get("sector") or "Unknown",
                        "caution": None if _lok else _lreason}
                    _lookup_scored.add(_lt)
                    lookup_prices[_lt] = {
                        "price": _ld.get("price"),
                        "price_date": _ld.get("price_date"),
                        "day_chg_pct": _ld.get("day_chg_pct")}
                else:
                    dropped[_lt] = {
                        "stage": "fetch",
                        "reason": "yfinance returned no usable price history"}
        if verbose:
            print(f"  🌐 Lookup-only majors: "
                  f"{len(lookup_prices)}/{len(_lookup_want)} scored "
                  f"for the public feed")

    # ── Screen funnel arithmetic (Head QA sweep 2026-12-23) ─────────
    # Three populations were conflated: the pick universe (233 on
    # Dec 23), lookup-only majors fetched for the public feed only
    # (14 then, 18 now), and bucket drops (names reaching no bucket,
    # most of which now carry a public score). scored (247) therefore
    # exceeded universe (233) and scored+drops double-counted. The
    # funnel below keeps every population separate and explicit:
    # total_attempted = pick_universe + lookup_only_attempted is the
    # denominator scored is drawn from; bucket drops are pick-funnel
    # accounting only, never a subtraction from scored.
    # drop_counts is recomputed here because lookup fetch failures
    # join `dropped` above, after the first drop_counts pass.
    drop_counts = {}
    for _dv in dropped.values():
        drop_counts[_dv["stage"]] = drop_counts.get(_dv["stage"], 0) + 1
    _lookup_attempted = len(_lookup_want) if not max_tickers else 0
    _funnel = {
        "pick_universe":          len(tickers),
        "pick_fetched":           len(raw_data),
        "pick_fetch_failed":      len(failed),
        "lookup_only_attempted":  _lookup_attempted,
        "lookup_only_fetched":    len(_lookup_fetched),
        "lookup_only_scored":     len(_lookup_scored),
        "lookup_only_failed":     _lookup_attempted - len(_lookup_scored),
        "total_attempted":        len(tickers) + _lookup_attempted,
        "public_raw_scored":      len(public_raw),
        "bucket_scored":          len(_final_tickers),
        "no_bucket_pick":         sum(1 for _t in dropped
                                      if _t in set(tickers)),
        "dropped_total":          len(dropped),
    }

    # Top picks
    results = {
        "generated_at":    datetime.now().isoformat(),
        "universe_size":   len(tickers),
        "screened":        len(raw_data),
        "failed_tickers":  failed,
        "dropped":         dropped,
        "drop_counts":     drop_counts,

        # Reporting only (universe publish): the run's own fetched price
        # for every name that returned data, scored or not — so the
        # universe export can show a price for unscored names without a
        # second data pull. No scoring input changes.
        "universe_prices": {**{d["ticker"]: {"price":      d.get("price"),
                                          "price_date": d.get("price_date"),
                                          "day_chg_pct": d.get("day_chg_pct")}
                            for d in raw_data if d.get("ticker")},
                            **lookup_prices},

        # Public lookup raw scores (feed fix 2026-12-23, fix 2 same
        # day): fetched names WITHOUT a bucket score + lookup-only
        # majors, filter/floor/cap-free, hard-filter reason kept as
        # caution. Publishing only — run_daily unions bucket-first.
        "public_raw_scores": public_raw,

        # Explicit screen funnel (Head QA 2026-12-23): pick universe
        # vs lookup-only majors vs bucket drops, never conflated.
        "funnel": _funnel,
        "lookup_only_failed": sorted(
            set(_lookup_want) - _lookup_scored) if not max_tickers else [],

        # TOP 5 per bucket — these are YOUR independent picks
        "FHSA_top5":         fhsa_candidates[:5],
        "TFSA_growth_top5":  tfsa_core_cands[:5],
        "TFSA_income_top5":  tfsa_income_cands[:5],
        "TFSA_swing_top3":   tfsa_swing_cands[:3],

        # Full ranked lists (for dashboard filtering)
        "FHSA_all":          fhsa_candidates,
        "TFSA_core_all":     tfsa_core_cands,
        "TFSA_income_all":   tfsa_income_cands,
        "TFSA_swing_all":    tfsa_swing_cands,

        "stats": {
            "fhsa_passed":   len(fhsa_candidates),
            "tfsa_growth":   len(tfsa_core_cands),
            "tfsa_income":   len(tfsa_income_cands),
            "tfsa_swing":    len(tfsa_swing_cands),
        }
    }

    # ── BREADTH ENGINE ───────────────────────────────────────────────
    # Reuses above_ma50 / above_ma200 already computed per stock
    # No extra API calls — zero cost
    try:
        total = len(raw_data)
        if total > 0:
            n50  = sum(1 for d in raw_data if d.get("above_ma50",  False))
            n200 = sum(1 for d in raw_data if d.get("above_ma200", False))
            p50  = round(n50  / total * 100, 1)
            p200 = round(n200 / total * 100, 1)

            if   p200 >= 70: sig, note = "BROAD_BULL",   "Rally is broad — most stocks above 200MA"
            elif p200 >= 50: sig, note = "MODERATE",     "Moderate breadth — majority above 200MA"
            elif p200 >= 35: sig, note = "NARROW",       "Narrow rally — leadership concentrated"
            else:            sig, note = "BEAR_BREADTH", "Bearish breadth — most stocks below 200MA"

            if   p50 >= 70: mom = "EXPANDING"
            elif p50 >= 50: mom = "NEUTRAL"
            else:           mom = "CONTRACTING"

            # Sector breadth breakdown
            sb = {}
            for d in raw_data:
                sec = d.get("sector", "Other")
                if sec not in sb: sb[sec] = {"t": 0, "a50": 0, "a200": 0}
                sb[sec]["t"]    += 1
                sb[sec]["a50"]  += 1 if d.get("above_ma50",  False) else 0
                sb[sec]["a200"] += 1 if d.get("above_ma200", False) else 0
            sector_breadth = {
                s: {"pct_above_50":  round(v["a50"]  / v["t"] * 100),
                    "pct_above_200": round(v["a200"] / v["t"] * 100),
                    "count": v["t"]}
                for s, v in sb.items() if v["t"] >= 3
            }

            results["breadth"] = {
                "total_stocks":     total,
                "above_ma50":       n50,
                "above_ma200":      n200,
                "pct_above_50":     p50,
                "pct_above_200":    p200,
                "signal":           sig,
                "note":             note,
                "momentum_breadth": mom,
                "sector_breadth":   sector_breadth,
            }
            print(f"\n📊 MARKET BREADTH: {p50}% above 50MA | {p200}% above 200MA | {sig}")
        else:
            results["breadth"] = None
    except Exception:
        results["breadth"] = None

    return results


# ============================================================
# BRIEF FORMATTER
# ============================================================

def format_pick_for_brief(pick):
    """Human-readable pick summary for the daily brief"""
    d   = pick["data"]
    p   = pick["pick"]
    s   = pick["score"]

    lines = [
        f"{'='*52}",
        f"  {d['ticker']:<12} SCORE: {s}/100  [{p['category']}]",
        f"{'='*52}",
        f"  Price:    ${d['price']}   Day: {'+' if d['day_chg_pct']>=0 else ''}{d['day_chg_pct']}%",
        f"  30D:      {'+' if d['perf_30d']>=0 else ''}{d['perf_30d']}%     90D: {'+' if d['perf_90d']>=0 else ''}{d['perf_90d']}%",
    ]

    if d["div_yield"] > 0:
        lines.append(f"  Dividend: {d['div_yield']}%/yr  Ex-div: {d['ex_div_date']}")
    if d["pe_ratio"]:
        lines.append(f"  P/E:      {d['pe_ratio']}         Debt/Eq: {d['debt_equity']}")
    if d["rev_growth"] != 0:
        lines.append(f"  Rev Grwth:{'+' if d['rev_growth']>=0 else ''}{d['rev_growth']}%  Earn: {'+' if d['earn_growth']>=0 else ''}{d['earn_growth']}%")
    if d["target_price"]:
        lines.append(f"  Analyst:  ${d['target_price']} target ({'+' if d['upside_target']>=0 else ''}{d['upside_target']}% upside) | {d['analyst_rec']}")

    lines.append(f"\n  ✅ WHY IT QUALIFIES:")
    for r in pick["reasons"][:4]:
        lines.append(f"     {r}")

    if pick["flags"]:
        lines.append(f"\n  ⚠️  WATCH OUT:")
        for f in pick["flags"][:2]:
            lines.append(f"     {f}")

    lines += [
        f"\n  📋 ACTION:   {p['action']}",
        f"  📅 EXIT:     {p['exit_note']}",
        f"  📈 EXPECTED: +{p['exp_low']}% to +{p['exp_high']}%  ({p['exp_prob']}% probability)",
        f"  ⏱  HOLD:     {p['hold_days']} days  |  RISK: {p['risk_label']}",
    ]
    return "\n".join(lines)


def print_brief(results):
    """Print the full formatted brief to console / email"""
    now = datetime.now().strftime("%B %d, %Y at %I:%M %p")
    print(f"""
╔══════════════════════════════════════════════════════╗
║         INVESTOS — DAILY BRIEF                       ║
║         {now:<42} ║
║         Universe: {results['screened']}/{results['universe_size']} stocks analyzed{' '*14}║
╚══════════════════════════════════════════════════════╝

SCREENING RESULTS
  FHSA candidates:    {results['stats']['fhsa_passed']}
  TFSA growth picks:  {results['stats']['tfsa_growth']}
  TFSA income picks:  {results['stats']['tfsa_income']}
  TFSA swing picks:   {results['stats']['tfsa_swing']}
""")

    print("\n" + "🏠 " + "─"*50)
    print("  FHSA TOP PICKS  (Conservative Growth, Max 16% DD)")
    print("─"*52)
    for pick in results["FHSA_top5"]:
        print(format_pick_for_brief(pick))
        print()

    print("\n" + "📈 " + "─"*50)
    print("  TFSA GROWTH CORE  (Long-term, Age 33 optimised)")
    print("─"*52)
    for pick in results["TFSA_growth_top5"]:
        print(format_pick_for_brief(pick))
        print()

    print("\n" + "💰 " + "─"*50)
    print("  TFSA INCOME + DIVIDENDS  (Cash flow + compounding)")
    print("─"*52)
    for pick in results["TFSA_income_top5"]:
        print(format_pick_for_brief(pick))
        print()

    print("\n" + "⚡ " + "─"*50)
    print("  TFSA SWING PICKS  (Max $100/trade, short-term)")
    print("─"*52)
    for pick in results["TFSA_swing_top3"]:
        print(format_pick_for_brief(pick))
        print()


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    import sys

    # Quick test mode (20 tickers) vs full screen (entire current universe)
    test_mode = "--test" in sys.argv
    limit     = 20 if test_mode else None

    if test_mode:
        print("🧪 TEST MODE — screening 20 tickers")

    results = run_full_screen(max_tickers=limit, verbose=True)
    print_brief(results)

    # Save for dashboard + engine consumption
    with open("screener_results.json", "w") as f:
        json.dump(results, f, indent=2, default=str)
    print(f"\n💾 Saved to screener_results.json")
    print(f"🎯 Top FHSA pick:  {results['FHSA_top5'][0]['ticker'] if results['FHSA_top5'] else 'None'}")
    print(f"🎯 Top TFSA pick:  {results['TFSA_growth_top5'][0]['ticker'] if results['TFSA_growth_top5'] else 'None'}")
    print(f"🎯 Top income:     {results['TFSA_income_top5'][0]['ticker'] if results['TFSA_income_top5'] else 'None'}")
    print(f"⚡ Top swing:      {results['TFSA_swing_top3'][0]['ticker'] if results['TFSA_swing_top3'] else 'None'}")
