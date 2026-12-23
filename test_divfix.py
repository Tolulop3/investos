"""Divfix regression tests (2026-12-23).

Bug: dividendYield is percent-form (0.29 = 0.29%); the screener's
<=0.30 -> x100 rule logged META 30.0 / HWM 23.0 from Dec 18 and fed
the v4.2 >3%/>5% score bonus. Yield must read rate/price, with a
percent-form fallback. Standalone pytest file (CI list in tests.yml).
"""
import importlib.util
import pathlib

_spec = importlib.util.spec_from_file_location(
    "stock_screener", pathlib.Path(__file__).with_name("stock_screener.py"))
_ss = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_ss)
norm = _ss.normalize_div_yield_pct


def test_meta_percent_form_not_times_100():
    # Records: META div_yield 30.0 Dec 18-22 at ~$723; true ~0.29%.
    assert norm(0.29, 2.10, 723.15) == 0.29
    assert norm(0.29) == 0.29          # fallback: percent as-is
    assert norm(0.30) == 0.30          # old threshold boundary


def test_hwm_percent_form():
    # Records: HWM div_yield 23.0 Dec 21-23 at ~$244; true ~0.23%.
    assert norm(0.23, 0.56, 243.89) == 0.23
    assert norm(0.23) == 0.23


def test_rate_price_is_ground_truth_over_raw():
    # Even if raw arrives fraction-form, rate/price wins.
    assert norm(0.0029, 2.10, 723.15) == 0.29
    assert norm(2.89, 2.89, 100.0) == 2.89


def test_normal_percent_yields_unchanged():
    assert norm(2.89) == 2.89
    assert norm(6.31) == 6.31          # PEY.TO class, was correct
    assert norm(0.32) == 0.32          # META pre-Dec-18, was correct


def test_fraction_form_fallback():
    assert norm(0.005) == 0.5          # <=0.01 can only be fraction
    assert norm(0) == 0.0
    assert norm(None) == 0.0


def test_no_false_bonus_band():
    # Fixed yields must not enter the v4.2 >3% / >5% bonus bands.
    assert norm(0.29, 2.10, 723.15) <= 3
    assert norm(0.23, 0.56, 243.89) <= 3


def test_change_point_logged():
    spec = importlib.util.spec_from_file_location(
        "universe_publish",
        pathlib.Path(__file__).with_name("universe_publish.py"))
    up = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(up)
    # Literal tags only: PUBLIC_SCORE_METHODOLOGY has since bumped
    # to newsout-2026-12-23 (QA sweep 2026-12-23 stale-assert fix).
    assert up.DIVFIX_CHANGE_POINT["methodology"] == "divfix-2026-12-23"
    # Review4 split point must not relabel on methodology bumps.
    assert up.REVIEW4_CHANGE_POINT["methodology"] == "review4-2026-12-23"
