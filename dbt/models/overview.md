{% docs __overview__ %}
# healthcare_fraud

dbt project for the Kaggle "Healthcare Provider Fraud Detection Analysis" dataset
(Medicare-style claims, 2008-11-27 to 2009-12-31). It turns the raw CSVs into a star
schema that Power BI and the analysis notebooks read.

## Layers

| Layer | Schema | Materialization | What it does |
|---|---|---|---|
| sources | `raw` | tables loaded by `etl/load_raw.py` | CSVs as-is, every column text |
| staging `stg_kaggle__*` | `staging` | views | rename, cast, null-clean; 1:1 with a source entity, both splits |
| intermediate `int_*` | `intermediate` | views | one union of claim types, unpivots, per-patient and per-provider inputs |
| marts `dim_*`, `fct_*`, `bridge_*`, `mart_*` | `marts` | tables, contracts enforced | what Power BI and notebooks read |

## Scope of the marts

The marts hold the **train split only**: the 5,410 providers that carry the dataset's
PotentialFraud label, with their claims and beneficiaries. The exception is
`mart_provider_scoring_features`, which also holds the unlabelled Test providers. "Flagged" always means the dataset label, not a model
prediction.

## Where the headline numbers come from

`mart_portfolio_kpis` holds one row per headline metric with its definition. The tests in
`tests/reconciliation/` pin those figures and recompute each one from `fct_claims` and
`dim_provider`; if any of them changes, the build fails.
{% enddocs %}
