# Patient Risk Score Model — V2 (Real Data)

## Purpose
Stratify Medicare beneficiaries by likely future cost and complexity,
using observable features available at point-of-care.

## Methodology — 5 Factors

| Factor | Weight | Rationale |
|---|---|---|
| Age | 35% | Judgement call: older patients are assumed to need more care |
| Chronic Condition Count | 25% | Judgement call: more conditions mean more care |
| Claim Frequency (annual) | 20% | High utilizers consume disproportionate resources |
| Total Annual Claim Amount | 15% | Past spend predicts future spend (regression to mean considered but persistent) |
| Renal Disease Indicator | 5% | Specific high-cost driver; CMS has separate ESRD-related coverage |

**The weights are judgement calls. No source is cited for them.** Moving any one weight by 10% of its value changes the tier of at most 4,512 of 138,556 patients (3.3%). See [the sensitivity analysis](../analysis/07_risk_score_sensitivity.ipynb).

## Score Range
0.0 (lowest risk) to 1.0 (highest risk), each factor normalized to [0,1] before weighting.

## Risk Tiers
- **Low**: 0.00 - 0.33 — routine monitoring
- **Medium**: 0.34 - 0.66 — quarterly review
- **High**: 0.67 - 1.00 — case management, care coordination

## V1 → V2 Differences
- V1 used synthetic data with arbitrary chronic condition flags
- V2 uses the Kaggle Medicare-style data with 11 clinically meaningful chronic conditions
- V2 will be VALIDATED against actual claim costs (V1 was not)
