# CLAUDE.md — Healthcare Provider Fraud Analytics (v3 upgrade)

Claude Code reads this file at the start of every session. Keep it short and true.

## Goal of this upgrade

Take this repo to a level where a senior reviewer in each of three roles finds nothing to fix:

- **Data Analyst (DA):** rigorous, honest findings with money impact and a one-page recommendation.
- **Power BI (PBI):** zero wrong numbers, clean star-schema model, measures reviewable as TMDL in git.
- **Analytics Engineer (AE):** dbt project with layered models, tests, contracts, docs, CI.

Work happens on branch `v3-portfolio` (cut from `v2-real-data`). One pull request per phase. The full phase plan is in `docs/upgrade/CLAUDE_CODE_PLAN.md`. Only work on the phase the user names.

## Hard rules

1. **No hand-typed numbers.** Every figure in README, docs or the memo must come from a file that code in this repo generates (`reports/metrics.json`, dbt test results, notebook outputs). If a number can't be traced to a generated file, don't write it.
2. **Never invent results.** If a query, test or script hasn't been run, say so. Don't describe output you haven't seen.
3. **Accuracy beats impressiveness.** No "production-grade", "enterprise", "state-of-the-art". Describe what exists.
4. **No scripted-interview text.** No headings like "Interview defense" or "interview-grade summary" in any file.
5. **No secrets in git.** Credentials come from `.env` (gitignored) or GitHub Actions secrets. `profiles.yml` uses `env_var()` only.
6. **Don't touch the Power BI report visuals** (`*.Report/` folder). Semantic-model edits in `*.SemanticModel/definition/*.tmdl` are allowed. The user does all visual work in Power BI Desktop. Exception (Phase 2, approved): field names in the report may be updated when the model renames a table, column or measure.
7. **Small commits.** One logical change per commit, conventional prefixes (`feat:`, `fix:`, `docs:`, `test:`, `chore:`, `ci:`).
8. **Stop and ask** before deleting anything outside the scope of the current phase, or if a reconciliation number changes.

## Environment

- OS: Windows 11 (PowerShell). Python venv in `.venv`. Activate with `.venv\Scripts\Activate.ps1`.
- Database: local PostgreSQL. Connection settings in `.env`: `DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD`.
- Raw data: Kaggle "Healthcare Provider Fraud Detection" CSVs in `data/raw/` (gitignored, never commit). Files have timestamped names like `Train-1542865627584.csv`.
- dbt project lives in `dbt/`. Run dbt from that folder: `dbt build`, `dbt docs generate`.

## Target architecture (ELT)

```
data/raw/*.csv  --(etl/load_raw.py, Postgres COPY)-->  schema raw   (tables as-is, all text)
raw  --(dbt)-->  staging   stg_*        rename + cast only, 1:1 with sources
     --(dbt)-->  intermediate int_*     unions, unpivots, per-patient / per-provider aggregates
     --(dbt)-->  marts      fct_*, dim_*, bridge_*, mart_*   what Power BI and notebooks read
```

Power BI reads only from the `marts` schema. Notebooks read only from `marts`.

## Reconciliation figures (must not change)

Training labels: 5,410 providers, 506 flagged (9.35%). Claims: 40,474 inpatient + 517,737 outpatient = 558,211. Total reimbursed $556,543,140. Reimbursed at flagged providers $295,681,120 (53.13%). These are enforced as dbt singular tests. If any of them moves, **stop and report** — never edit the test to make it pass.

## Naming

- dbt models: `stg_<source>__<entity>`, `int_<verb/entity>`, `fct_<event>`, `dim_<entity>`, `mart_<purpose>`.
- Columns: snake_case, booleans start with `is_` / `has_`, money columns end with `_usd`, dates end with `_date`.
- Power BI: tables named like the mart without prefix noise (`Claims`, `Provider`, `Beneficiary`, `Date`, `Diagnosis`), measures in a table named `_Measures`, grouped in display folders.

## Definition of done for any task

- Code runs from a clean clone following the README steps.
- `dbt build` passes (all models + tests) when the phase touches dbt.
- README and docs updated in the same PR if behaviour or numbers changed.
- A short summary of what changed and what the user must check is posted at the end of the session.
