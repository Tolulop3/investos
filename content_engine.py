"""
InvestOS — Social Content Engine
==================================
Generates daily X content for @adejuwon_t

Philosophy:
  - Short. Observational. One thing worth knowing.
  - Makes followers feel like insiders.
  - Never a data dump. Never hype.
  - Always: NFA | Educational content only.

Output:
  - TWEET: single post, punchy, under 240 chars
  - THREAD: 5-6 tweet thread expanding the brief
  - WEEKLY: recap post for Sunday

Voice: Direct. Calm. Confident. Data-backed. Not a guru.
       Someone who actually watches the market daily
       and shares what they notice.
"""

import json
import random
from datetime import datetime, timedelta
from pick_utils import get_pick_data


# ============================================================
# VOICE CONFIG
# ============================================================

VOICE = {
    "handle":     "@adejuwon_t",
    "brand":      "",           # Fill when ready
    "disclaimer": "NFA | Educational only 🇨🇦",
    "hashtags":   {
        "base":   ["#investing", "#TSX"],
        "fx":     ["#forex", "#gold", "#XAUUSD"],
        "canada": ["#TFSA", "#Canada", "#CanadianInvestor"],
        "macro":  ["#macro", "#markets"],
    },
    "style": {
        "max_tweet_chars": 260,
        "thread_tweets":   6,
        "tone":            "calm_observational",
    }
}


# ============================================================
# TWEET TEMPLATES
# Each template fits a different market situation
# ============================================================

TWEET_TEMPLATES = {

    "risk_off_macro": [
        "{macro_icon} {macro_signal} in the air today.\n\nWatching {ticker} — {one_line_reason}.\n\n{disclaimer}",
        "Market's pricing in {macro_signal}.\n\n{ticker} worth keeping an eye on this week.\n\n{one_line_reason}.\n\n{disclaimer}",
        "Something shifting in the macro today.\n\n{macro_signal} — affects {affected_sector}.\n\nKnow what you own.\n\n{disclaimer}",
    ],

    "strong_signal": [
        "{ticker} showing up in the data today.\n\n{one_line_reason}.\n\nWorth a look.\n\n{disclaimer}",
        "One thing catching my eye: {ticker}\n\n{one_line_reason}.\n\nNo rush. Just watching.\n\n{disclaimer}",
        "Signal count on {ticker}: {signal_count}/6\n\nWhen multiple things agree, I pay attention.\n\n{disclaimer}",
    ],

    "fx_gold": [
        "Gold moving today.\n\n{gold_reason}.\n\nSafe haven flows are real right now.\n\n{disclaimer}",
        "{fx_pair} — {fx_direction} bias based on today's data.\n\n{fx_reason}.\n\nWatch closely.\n\n{disclaimer}",
        "Macro shifting. FX is pricing it in.\n\n{fx_pair}: {fx_direction}\n\nKey driver: {fx_reason}\n\n{disclaimer}",
    ],

    "dividend_deadline": [
        "Dividend reminder 📅\n\n{ticker} goes ex-div {ex_div_date}.\n\nDeadline to buy: {buy_deadline}.\n\n${div_amount}/share.\n\n{disclaimer}",
        "Clock ticking on {ticker}.\n\nEx-div {ex_div_date} — buy by {buy_deadline} to collect ${div_amount}/share.\n\n{disclaimer}",
    ],

    "regime_change": [
        "Market regime shifted to {regime} today.\n\nSystem auto-adjusting. Watching how {affected} holds up.\n\n{disclaimer}",
        "{regime_icon} Regime: {regime}\n\nWhat this means: {regime_note}\n\n{disclaimer}",
    ],

    "calm_day": [
        "Quiet day in the data today.\n\nNo urgent signals. Sometimes that's the signal.\n\nStay patient.\n\n{disclaimer}",
        "Market doing its thing.\n\nNothing screaming buy or sell right now.\n\nBest days to do nothing are underrated.\n\n{disclaimer}",
        "Low signal day.\n\nWatching {ticker} for a setup that isn't quite there yet.\n\nPatience is a position.\n\n{disclaimer}",
    ],

    "earnings_watch": [
        "Heads up — {ticker} reports earnings {earnings_date}.\n\nIf you're holding, know your exit plan.\n\nEarnings = volatility.\n\n{disclaimer}",
    ],
}


# ============================================================
# CONTENT BUILDER
# ============================================================

def pick_best_tweet_situation(brief):
    """
    Decide what today's tweet is about based on the brief data.
    Priority: RISK_OFF/danger > strong conviction pick > FX signal > calm > dividend reminder

    Philosophy: A dividend reminder is the LEAST interesting tweet when there are
    macro signals firing. Lead with what's actually moving markets.

    FIX (2026-08-12): conviction_picks is built independently of ml_engine.py's
    sector-gate/ML-gate logic (raw screener scores + signal-counting only), so
    a pick could top conviction_picks while the gate has already excluded it
    from sized_positions -- confirmed live: ABBV was conviction_picks[0] and
    got tweeted as "the system's clearest setup" the same run the sector gate
    removed it ("Gate removed ['GD', 'RCL', 'ABBV'] (no replacements)") for
    exactly the reason the evidence engine flagged on that same pick (42.6%
    WR at that score band). Every selection below now only considers
    conviction picks that are also in sized_positions -- i.e. actually got
    real capital allocated -- falling through to the next priority (or the
    no-pick fallback) when none qualify, rather than presenting an idea the
    system itself declined to act on as if it were the day's actionable one.
    """
    macro    = brief.get("macro", {})
    regime   = macro.get("regime", "NORMAL")
    sigs     = macro.get("signals_detected", 0)
    cal      = brief.get("calendar", [])
    conv     = brief.get("conviction_picks", [])
    fx       = brief.get("fx_signals", {})

    sized_tickers = {p.get("ticker") for p in brief.get("sized_positions", []) if p.get("ticker")}
    sized_conv    = [p for p in conv if p.get("ticker") in sized_tickers]

    # Priority 1: Risk-off / danger macro (most important — what followers NEED to know)
    if regime in ("RISK_OFF", "BEAR") or sigs >= 4:
        # If we also have a strong conviction pick in this environment, lead with that
        # since it gives actionable context on top of the macro warning
        strong_picks = [p for p in sized_conv if p.get("conviction_count", 0) >= 2]
        if strong_picks:
            return "risk_off_with_pick", {"macro": macro, "pick": strong_picks[0]}
        return "risk_off_macro", macro

    # Priority 2: High conviction pick (3+ signals)
    strong_picks = [p for p in sized_conv if p.get("conviction_count", 0) >= 3]
    if strong_picks:
        return "strong_signal", strong_picks[0]

    # Priority 3: Strong FX/Gold signal (70%+ conviction)
    fx_pairs = fx.get("pairs", {}) if fx else {}
    strong_fx = [r for r in fx_pairs.values()
                 if r.get("conviction", 0) >= 70 and r.get("direction") != "NEUTRAL"]
    if strong_fx:
        top_fx = sorted(strong_fx, key=lambda x: x["conviction"], reverse=True)[0]
        return "fx_gold", top_fx

    # Priority 4: Cautious regime or moderate signals
    if regime in ("CAUTIOUS", "CAUTION") or sigs >= 2:
        return "risk_off_macro", macro

    # Priority 5: Any conviction pick
    if sized_conv:
        return "strong_signal", sized_conv[0]

    # Priority 6: Regime note
    if regime in ("RECOVERY",):
        return "regime_change", {"regime": regime, "regime_note": macro.get("regime_note", "")}

    # Priority 7: Dividend reminder (only on a truly quiet day with no signals)
    urgent = [c for c in cal if c.get("urgency") == "urgent"]
    if urgent:
        item = urgent[0]
        if "Ex-Dividend" in item.get("title", "") or "dividend" in item.get("title", "").lower():
            return "dividend_deadline", item
        if "EXIT" in item.get("action", ""):
            return "earnings_watch", item

    # Default: calm observational
    top_pick = sized_conv[0] if sized_conv else None
    return "calm_day", top_pick


def build_tweet(brief):
    """Build the daily tweet — short, punchy, one thing worth knowing"""

    situation, data = pick_best_tweet_situation(brief)
    macro    = brief.get("macro", {})
    regime   = macro.get("regime", "NORMAL")
    fx       = brief.get("fx_signals", {})
    conv     = brief.get("conviction_picks", [])
    cal      = brief.get("calendar", [])

    regime_icons = {
        "BULL": "🟢", "RECOVERY": "🟡", "CAUTION": "🟡",
        "CAUTIOUS": "⚠️", "RISK_OFF": "🚨", "BEAR": "🔴", "NORMAL": "📊"
    }
    regime_icon = regime_icons.get(regime, "📊")

    tweet = ""

    if situation == "risk_off_with_pick":
        # Best case: RISK_OFF + a strong pick — specific, actionable, context-rich
        mac     = data.get("macro", macro)
        pick    = data.get("pick", {})
        ticker  = pick.get("ticker", "")
        score   = pick.get("score", 0)
        active  = list(mac.get("active_signals", {}).keys())
        top_sig = active[0].replace("_", " ").title() if active else "Risk signals"
        sig2    = (" + " + active[1].replace("_", " ").title()) if len(active) > 1 else ""
        sigs_n  = mac.get("signals_detected", 0)

        options = [
            f"🚨 {sigs_n} risk signals today.\n\n{top_sig}{sig2} — all firing HIGH.\n\n{ticker} is the top name scoring {round(score)}/100 in this environment.\n\n{VOICE['disclaimer']}",
            f"Regime: RISK_OFF.\n\n{top_sig}{sig2}.\n\nIn this environment, I want defensives and energy. System's top pick: {ticker} (score {score}/100).\n\n{VOICE['disclaimer']}",
            f"🚨 Macro is loud today — {sigs_n} signals active.\n\n{top_sig} leading the risk read.\n\n{ticker} is the system's clearest setup right now.\n\n{VOICE['disclaimer']}",
        ]
        tweet = random.choice(options)

    elif situation == "dividend_deadline":
        ticker   = data.get("ticker", "")
        title    = data.get("title", "").replace("💰 ", "").replace("📅 ", "").strip()
        desc     = data.get("desc", "")
        options = [
            f"📅 Dividend deadline.\n\n{title}\n\n{desc[:90]}\n\nMiss the date — miss the income.\n\n{VOICE['disclaimer']}",
            f"Clock ticking on {ticker}.\n\n{desc[:100]}\n\nCalendar drives short-term price action. Know the dates.\n\n{VOICE['disclaimer']}",
        ]
        tweet = random.choice(options)

    elif situation == "strong_signal":
        ticker  = data.get("ticker", "")
        sigs    = data.get("conviction_count", 0)
        score   = data.get("score", 0)
        reasons = data.get("reasons", [])
        ml_prob = data.get("ml_probability", 0)
        reason  = reasons[0] if reasons else ""
        for prefix in ["📰 ", "💰 ", "🚀 ", "✅ ", "📈 ", "🔥 "]:
            reason = reason.replace(prefix, "")
        reason = reason[:80]
        ml_line = f" | ML: {ml_prob:.0f}%" if ml_prob > 0 else ""

        options = [
            f"One name catching my eye: ${ticker}\n\nScore: {score}/100{ml_line}\n{sigs} signals aligned.\n\n{reason}.\n\n{VOICE['disclaimer']}",
            f"${ticker} — {sigs} independent signals aligned.\n\nScore: {score}/100{ml_line}\n\n{reason}.\n\nNot a prediction. What the data says.\n\n{VOICE['disclaimer']}",
            f"Data says: ${ticker} ({score}/100).\n\n{reason}.\n\n{sigs} signals aligned — that's when I pay attention.\n\n{VOICE['disclaimer']}",
        ]
        tweet = random.choice(options)

    elif situation == "fx_gold":
        pair      = data.get("pair", "Gold")
        direction = data.get("direction", "")
        driver    = data.get("key_driver", "")[:70]
        conviction= data.get("conviction", 0)
        icon      = "🟢" if direction == "LONG" else "🔴"
        if "Gold" in pair or "XAU" in pair:
            options = [
                f"Gold {icon} {direction} — {conviction}% conviction.\n\nDriver: {driver}.\n\nWhen macro stress is high, gold usually knows first.\n\n{VOICE['disclaimer']}",
                f"🥇 XAU/USD: {direction} ({conviction}%)\n\n{driver}.\n\nGold is the canary. It's singing.\n\n{VOICE['disclaimer']}",
            ]
        else:
            options = [
                f"{pair} — {icon} {direction} ({conviction}% conviction).\n\n{driver}.\n\nWatch the level.\n\n{VOICE['disclaimer']}",
                f"FX signal: {pair} {direction}.\n\n{driver}.\n\nConviction: {conviction}%.\n\n{VOICE['disclaimer']}",
            ]
        tweet = random.choice(options)

    elif situation == "risk_off_macro":
        sigs   = macro.get("signals_detected", 0)
        active = list(macro.get("active_signals", {}).keys())
        top_sig = active[0].replace("_", " ").title() if active else "Macro uncertainty"
        sig2    = (" + " + active[1].replace("_", " ").title()) if len(active) > 1 else ""
        sector_sent = macro.get("sector_sentiment", {})
        bullish = [s for s, d in sector_sent.items() if isinstance(d, dict) and d.get("sentiment") == "BULLISH"]
        bearish = [s for s, d in sector_sent.items() if isinstance(d, dict) and d.get("sentiment") == "BEARISH"]
        bull_str = bullish[0].replace("_", " ").title() if bullish else ""
        bear_str = bearish[0].replace("_", " ").title() if bearish else ""
        context = f"\n\n{bull_str} benefiting. {bear_str} taking heat." if bull_str and bear_str else ""

        options = [
            f"{regime_icon} {sigs} risk signals active.\n\n{top_sig}{sig2} — flagged HIGH.{context}\n\nKnow what you own.\n\n{VOICE['disclaimer']}",
            f"Macro is loud — {sigs} signals firing.\n\n{top_sig}{sig2}.\n\nDefensive positioning preferred here.\n\n{VOICE['disclaimer']}",
        ]
        tweet = random.choice(options)

    elif situation == "regime_change":
        regime_name = data.get("regime", regime)
        note        = data.get("regime_note", "")[:80]
        options = [
            f"{regime_icon} Regime: {regime_name}\n\n{note}\n\nSystem adjusted.\n\n{VOICE['disclaimer']}",
            f"Regime shift → {regime_name}.\n\n{note}\n\nThis changes how I'm sizing.\n\n{VOICE['disclaimer']}",
        ]
        tweet = random.choice(options)

    elif situation == "earnings_watch":
        ticker = data.get("ticker", "")
        date   = data.get("date", "soon")
        options = [
            f"⚠️ {ticker} earnings {date}.\n\nIf you're holding, have your exit plan ready before the print.\n\nEarnings = vol spike. Always.\n\n{VOICE['disclaimer']}",
            f"Mark the calendar — {ticker} reports {date}.\n\nEarnings without a plan = gambling.\n\nKnow your level. Stick to it.\n\n{VOICE['disclaimer']}",
        ]
        tweet = random.choice(options)

    else:  # calm_day
        if data:
            ticker  = data.get("ticker", "")
            reasons = data.get("reasons", [])
            score   = data.get("score", 0)
            note    = reasons[0][:70] if reasons else "building a setup"
            for prefix in ["📰 ", "💰 ", "🚀 ", "✅ ", "📈 "]:
                note = note.replace(prefix, "")
            options = [
                f"Quiet signal day.\n\n${ticker} is the top-scored name right now ({score}/100).\n\n{note}.\n\nNo urgency. Just watching.\n\n{VOICE['disclaimer']}",
                f"Low signal day — not a bad thing.\n\nBest days to do nothing are underrated.\n\n${ticker} on my watch list for a better entry.\n\n{VOICE['disclaimer']}",
            ]
            tweet = random.choice(options)
        else:
            tweet = f"Low signal day today.\n\nSometimes the best trade is no trade.\n\nCash is a position too.\n\n{VOICE['disclaimer']}"

    # Clean up and trim
    tweet = tweet.strip()
    if len(tweet) > 270:
        tweet = tweet[:267] + "..."

    return {
        "tweet":     tweet,
        "situation": situation,
        "chars":     len(tweet),
        "hashtags":  _pick_hashtags(situation, brief),
    }


def _pick_hashtags(situation, brief):
    """Pick 2-3 relevant hashtags based on situation"""
    tags = list(VOICE["hashtags"]["base"])  # Always include base

    if situation in ("fx_gold",):
        tags += random.sample(VOICE["hashtags"]["fx"], 1)
    elif situation in ("dividend_deadline", "strong_signal"):
        tags += random.sample(VOICE["hashtags"]["canada"], 1)
    elif situation in ("risk_off_macro", "regime_change", "risk_off_with_pick"):
        tags += random.sample(VOICE["hashtags"]["macro"], 1)

    return " ".join(tags[:3])


# ============================================================
# THREAD BUILDER
# ============================================================

def build_thread(brief):
    """
    Build a 5-6 tweet thread expanding the daily brief.
    Format: Hook → Macro → Top Pick → FX/Gold → Watch List → Close
    """
    macro    = brief.get("macro", {})
    regime   = macro.get("regime", "NORMAL")
    conv     = brief.get("conviction_picks", [])
    fx       = brief.get("fx_signals", {})
    cal      = brief.get("calendar", [])
    screen   = brief.get("screen_stats", {})
    date     = brief.get("date", datetime.now().strftime("%B %d, %Y"))

    regime_icons = {
        "BULL": "🟢", "RECOVERY": "🟡", "CAUTIOUS": "⚠️",
        "RISK_OFF": "🚨", "BEAR": "🔴", "NORMAL": "📡", "CAUTION": "🟡"
    }
    icon = regime_icons.get(regime, "📡")

    threads = []

    # ── Tweet 1: Hook — lead with the most interesting thing, not a data summary ─
    sigs     = macro.get("signals_detected", 0)
    arts     = macro.get("articles_read", 0)
    screened = screen.get("screened", 0)
    top_conv = conv[0] if conv else None
    top_ticker = top_conv.get("ticker", "") if top_conv else ""

    if regime in ("RISK_OFF", "BEAR") or sigs >= 4:
        active_sigs_all = list(macro.get("active_signals", {}).keys())
        sig_preview = active_sigs_all[0].replace("_", " ").title() if active_sigs_all else "Risk signals"
        hook_options = [
            f"1/ 🚨 {sigs} risk signals firing today.\n\nI read {arts} articles and screened {screened} stocks this morning.\n\nHere's what you actually need to know. 🧵",
            f"1/ Macro is loud this morning.\n\n{sig_preview} — and {sigs - 1} other signals.\n\n{screened} stocks screened. Here's what stood out. 🧵",
            f"1/ {'⚠️ CAUTIOUS' if regime == 'CAUTIOUS' else '🔴 RISK-OFF' if regime in ('RISK_OFF', 'BEAR') else '📊 NEUTRAL'} market today.\n\nBefore you do anything — read this. 🧵\n\n{arts} articles. {screened} stocks. {sigs} signals.",
        ]
    elif top_ticker:
        hook_options = [
            f"1/ {date} brief 🧵\n\nOne name clearing every filter today: ${top_ticker}\n\n{screened} stocks screened. Here's the full picture.",
            f"1/ Morning analysis — {date} 🧵\n\n{arts} articles read. {screened} stocks ranked.\n\nHere's what matters today.",
            f"1/ Daily brief — {date} 🧵\n\n{sigs} signals detected. {screened} stocks screened.\n\nLet's get into it.",
        ]
    else:
        hook_options = [
            f"1/ {date} brief 🧵\n\n{arts} news articles read.\n{screened} stocks screened.\nHere's what matters today.",
            f"1/ Daily analysis — {date} 🧵\n\n{sigs} signals detected. {screened} stocks screened.\nThread 👇",
        ]
    threads.append(random.choice(hook_options))

    # ── Tweet 2: Macro regime ──────────────────────────────
    regime_note   = macro.get("regime_note", "")
    active_sigs   = list(macro.get("active_signals", {}).keys())[:2]
    sig_names     = " + ".join([s.replace("_", " ").title()[:25] for s in active_sigs]) if active_sigs else "No major signals"

    threads.append(
        f"2/ {icon} MACRO REGIME: {regime}\n\n"
        f"{regime_note[:100]}\n\n"
        f"Key signals: {sig_names}"
    )

    # ── Tweet 3: Top conviction pick ───────────────────────
    if conv:
        top = conv[0]
        ticker   = top.get("ticker", "")
        score    = top.get("score", 0)
        sigs_hit = top.get("conviction_signals", [])
        reasons  = top.get("reasons", [])
        pick_d   = top.get("data", {})
        pick_p   = get_pick_data(top)

        reason_line = reasons[0][:60] if reasons else "multiple factors aligned"
        sig_count   = len(sigs_hit)
        exp_low     = pick_p.get("exp_low", 0)
        exp_high    = pick_p.get("exp_high", 0)
        amount      = pick_p.get("amount", 0)
        category    = pick_p.get("category", "")

        # Use actual 90d return as evidence — more credible than speculative range
        ret_90 = pick_d.get("momentum_90d", 0) or pick_d.get("return_90d", 0) or 0
        ret_30 = pick_d.get("momentum_30d", 0) or pick_d.get("return_30d", 0) or 0
        if ret_90 > 0:
            perf_line = f"📈 Strong 90d: +{ret_90:.1f}%"
        elif ret_90 < 0:
            perf_line = f"📉 90d: {ret_90:.1f}% (contrarian setup)"
        elif ret_30 > 0:
            perf_line = f"📈 30d: +{ret_30:.1f}%"
        else:
            perf_line = reason_line

        threads.append(
            f"3/ TOP SIGNAL: ${ticker}\n\n"
            f"Score: {score}/100 | {sig_count} signals aligned\n"
            f"{perf_line}\n\n"
            f"Category: {category}\n\n"
            f"NFA — do your own research."
        )
    else:
        threads.append(
            f"3/ No high-conviction picks today.\n\n"
            f"Screened {screen.get('screened',0)} stocks.\n"
            f"Nothing clearing all filters.\n\n"
            f"Staying patient. That's a valid position."
        )

    # ── Tweet 4: FX / Gold ─────────────────────────────────
    fx_pairs = fx.get("pairs", {}) if fx else {}
    active_fx = sorted(
        [r for r in fx_pairs.values() if r.get("conviction", 0) >= 50 and r.get("direction") != "NEUTRAL"],
        key=lambda x: x["conviction"], reverse=True
    )

    if active_fx:
        top_fx   = active_fx[0]
        fx_icon  = "🟢" if top_fx["direction"] == "LONG" else "🔴"
        pair_name = top_fx.get("pair", "")
        direction = top_fx.get("direction", "")
        conviction= top_fx.get("conviction", 0)
        driver    = top_fx.get("key_driver", "")[:50]
        alignment = top_fx.get("alignment", "")

        second_line = ""
        if len(active_fx) >= 2:
            fx2    = active_fx[1]
            icon2  = "🟢" if fx2["direction"] == "LONG" else "🔴"
            second_line = f"\n{icon2} {fx2['pair']}: {fx2['direction']} ({fx2['conviction']}%)"

        threads.append(
            f"4/ FX & GOLD\n\n"
            f"{fx_icon} {pair_name}: {direction} ({conviction}% conviction)\n"
            f"Driver: {driver}"
            f"{second_line}\n\n"
            f"Signals {alignment}\n"
            f"NFA — manual execution only."
        )
    else:
        threads.append(
            f"4/ FX & GOLD\n\n"
            f"No strong directional signals today.\n\n"
            f"Watching price action but nothing with conviction.\n"
            f"Sometimes the right call is no call."
        )

    # ── Tweet 5: Watch list / Calendar ─────────────────────
    urgent_items = [c for c in cal if c.get("urgency") == "urgent"][:2]
    soon_items   = [c for c in cal if c.get("urgency") == "soon"][:2]
    watch_items  = urgent_items + soon_items

    if watch_items:
        watch_lines = "\n".join([f"• {item['title'][:55]}" for item in watch_items[:3]])
        threads.append(
            f"5/ WATCH THIS WEEK\n\n"
            f"{watch_lines}\n\n"
            f"Calendar drives prices.\n"
            f"Know the dates before they happen."
        )
    else:
        threads.append(
            f"5/ WATCH THIS WEEK\n\n"
            f"No major deadlines or earnings this week.\n\n"
            f"Good time to review positions and make sure\n"
            f"you're comfortable with what you hold."
        )

    # ── Tweet 6: Close ─────────────────────────────────────
    close_lines = [
        f"6/ That's the brief.\n\nBuilt on real data. {screened} stocks screened in the latest run.\nNot predictions — signal analysis.\n\n{VOICE['disclaimer']}\n\nFollow for daily analysis 👊",
        f"6/ System runs daily.\n\nNews feeds, price data, macro signals — all automated.\nI share what's worth knowing.\n\n{VOICE['disclaimer']}\n\nFollow for more 📊",
        f"6/ Daily analysis done.\n\nNot financial advice — sharing the process.\nBuild your own view from the data.\n\n{VOICE['disclaimer']}",
    ]
    threads.append(random.choice(close_lines))

    return {
        "tweets":  threads,
        "count":   len(threads),
        "date":    date,
    }


# ============================================================
# WEEKLY RECAP BUILDER
# ============================================================

def build_weekly_recap(brief_history):
    """
    Build Sunday weekly recap post.
    brief_history: list of last 5 daily briefs
    """
    if not brief_history:
        return {"post": "Weekly recap — no history yet. System just launched.", "type": "weekly"}

    # Summarize the week
    regimes   = [b.get("macro", {}).get("regime", "NORMAL") for b in brief_history]
    top_picks = []
    for b in brief_history:
        for p in b.get("conviction_picks", [])[:1]:
            top_picks.append(p.get("ticker", ""))

    dominant_regime = max(set(regimes), key=regimes.count)
    unique_picks    = list(dict.fromkeys(top_picks))[:3]  # deduplicated

    post = (
        f"Week in review 📊\n\n"
        f"Dominant regime: {dominant_regime}\n"
        f"Top signals this week: {', '.join(['$'+t for t in unique_picks]) if unique_picks else 'None flagged'}\n\n"
        f"What worked: Staying in line with the regime.\n"
        f"What to watch next week: Follow the macro.\n\n"
        f"Full analysis runs every morning.\n"
        f"{VOICE['disclaimer']}"
    )

    return {"post": post, "type": "weekly", "date": datetime.now().strftime("%B %d, %Y")}


# ============================================================
# MAIN CONTENT ENGINE
# ============================================================

def run_content_engine(brief, brief_history=None, verbose=True):
    """
    Generate all social content for the day.
    Returns tweet, thread, and optional weekly recap.
    """
    now = datetime.now()

    if verbose:
        print(f"\n{'='*55}")
        print(f"  CONTENT ENGINE — @adejuwon_t")
        print(f"{'='*55}")

    # Inject FX signals into brief if not there
    fx_file = "fx_signals.json"
    if "fx_signals" not in brief:
        try:
            import os
            if os.path.exists(fx_file):
                with open(fx_file) as f:
                    brief["fx_signals"] = json.load(f)
        except:
            pass

    # Build tweet
    tweet_data = build_tweet(brief)
    if verbose:
        print(f"\n📝 TWEET ({tweet_data['chars']} chars):")
        print(f"{'─'*50}")
        print(tweet_data["tweet"])
        if tweet_data["hashtags"]:
            print(f"\n{tweet_data['hashtags']}")
        print(f"{'─'*50}")

    # Build thread
    thread_data = build_thread(brief)
    if verbose:
        print(f"\n🧵 THREAD ({thread_data['count']} tweets):")
        print(f"{'─'*50}")
        for i, t in enumerate(thread_data["tweets"]):
            print(f"\n{t}")
        print(f"{'─'*50}")

    # Weekly recap (Sundays only)
    weekly = None
    if now.weekday() == 6 and brief_history:
        weekly = build_weekly_recap(brief_history)
        if verbose:
            print(f"\n📅 WEEKLY RECAP:")
            print(weekly["post"])

    result = {
        "date":         now.strftime("%B %d, %Y"),
        "generated_at": now.isoformat(),
        "handle":       VOICE["handle"],
        "tweet":        tweet_data["tweet"],
        "tweet_hashtags": tweet_data["hashtags"],
        "tweet_chars":  tweet_data["chars"],
        "tweet_situation": tweet_data["situation"],
        "thread":       thread_data["tweets"],
        "thread_count": thread_data["count"],
        "weekly_recap": weekly,
        "copy_paste": {
            "tweet_full": tweet_data["tweet"] + "\n\n" + tweet_data["hashtags"],
            "thread_1":   thread_data["tweets"][0] if thread_data["tweets"] else "",
        }
    }

    return result


if __name__ == "__main__":
    # Test with sample brief
    sample = {
        "date": datetime.now().strftime("%B %d, %Y"),
        "macro": {
            "regime": "CAUTIOUS",
            "regime_note": "Tariff signals detected — slight defensive tilt",
            "signals_detected": 4,
            "articles_read": 187,
            "active_signals": {
                "trump_tariff_canada_specific": {"confidence": 85, "note": "Canada tariff risk"},
                "oil_price_spike": {"confidence": 62, "note": "Oil up — energy stocks benefit"}
            },
            "sector_sentiment": {
                "CANADIAN_ENERGY": {"sentiment": "BULLISH", "net_score": 120},
                "TSX_EXPORTERS":   {"sentiment": "BEARISH", "net_score": -90}
            }
        },
        "conviction_picks": [{
            "ticker": "ENB.TO", "score": 91, "conviction_count": 5,
            "conviction_signals": ["📡 X Signal","💰 7.2% yield","📈 Trending up"],
            "reasons": ["Exceptional yield: 7.2%", "Oil price tailwind", "Ex-div in 14 days"],
            "data": {"price": 56.88, "day_chg_pct": 1.42, "div_yield": 7.2},
            "pick": {"category": "INCOME+GROWTH", "amount": 200, "exp_low": 9.2,
                     "exp_high": 18.4, "hold_days": 365, "exit_note": "Buy before Mar 10"}
        }],
        "calendar": [
            {"title": "💰 ENB.TO Ex-Dividend", "date": "Mar 14", "urgency": "urgent",
             "ticker": "ENB.TO", "desc": "Buy before Mar 10 for $4.10/share"},
        ],
        "screen_stats": {"screened": 412, "universe": 518}
    }

    result = run_content_engine(sample, verbose=True)
    with open("content_output.json", "w") as f:
        json.dump(result, f, indent=2)
    print(f"\n💾 Saved to content_output.json")
