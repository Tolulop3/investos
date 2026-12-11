# INVESTOS

Automated daily investment-intelligence research system. A GitHub Actions
pipeline screens a North American equity universe, scores names with
rules-based fundamentals/momentum layers, applies news/macro and other
signal adjustments, routes picks through category-specific probability
models or rules-based probability estimates, sizes a paper basket, and
bakes the result into a dashboard.

**Live dashboard:** [tolulop3.github.io/investos](https://tolulop3.github.io/investos)

## What it does

- **Screens** a dynamic North American universe built from a 175-name static
  base plus scout-added names. The live universe, screened, and scored counts
  for each run are published in `latest_brief.json` under `screen_stats`;
  they should be read from there rather than assumed from older text.
- **Scores** names on momentum, growth, value, safety, liquidity, relative
  strength, news, insider activity, and regime context. Different displayed
  scores can come from different layers (raw/public score, account-processed
  score, and sizing snapshot); the dashboard labels the layer where they
  appear together.
- **Probability routing is category-specific.** Some categories use trained
  models when available; long-horizon categories currently use rules-based
  probability estimates until enough true-horizon outcomes exist to validate
  a model. The brief publishes `ml_trained`, `picks_scored`, and
  `ml_prob_source_counts` so “model trained” is not confused with “today's
  picks were model-scored.”
- **Regime formula:** unified regime is `0.65 × market + 0.35 × macro`.
  Rolling Sharpe/health is not weighted into the regime label; it scales
  deployable capital in sizing (0.75× below 0, 0.90× from 0 to 0.3, 1.0× at
  0.3 or above).
- **News adjustment:** the ticker-level news adjustment is capped at ±15
  points. A separate sector-headwind penalty can apply on top.
- **FHSA picks are single-stock names**, not an ETF-only bucket. The internal
  category name is retained for routing/history continuity; dashboard labels
  describe the actual holdings type.
- **Account balances are not configured in the public pipeline.** Deployment
  and sizing dollar figures that use illustrative defaults are labelled as
  illustrative in the brief/dashboard; they are not claimed account balances.
- **Tracks outcomes** against resolved picks, including out-of-sample windows
  and score-tier breakdowns. Static factor-assumption panels, where shown,
  are labelled hypothetical and are not live performance.

## Status

Personal research project, not a public product and not investment advice.
The live rule set is frozen at v4.2 with a shadow v4.3 paper test running;
presentation, logging, and data-integrity fixes do not change ENTER, tier,
category, gate, or sizing rules.

## Stack

Python, XGBoost / scikit-learn, GitHub Actions (scheduling + CI), and a
vanilla-JS dashboard baked to static HTML and served via GitHub Pages.

---

*NFA · Educational only. Not affiliated with any brokerage or exchange.*
