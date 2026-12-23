# Claude Code Upgrade Plan — DA, PBI and AE to 10/10

Put this file at `docs/upgrade/CLAUDE_CODE_PLAN.md` and `CLAUDE.md` at the repo root. Each phase = one fresh Claude Code session = one branch-off commit series = one pull request.

## How to run each phase

1. `git checkout v3-portfolio && git pull` (Phase 0 creates this branch).
2. Start Claude Code in the repo root. Switch to Plan Mode first.
3. Paste the phase prompt below. Read the plan Claude Code proposes. Push back on anything you don't understand before approving.
4. Let it work. When it finishes, run the acceptance checks yourself (don't trust "done").
5. Do your own tasks for that phase (see `YOUR_CHECKLIST.md`).
6. Open the PR, read the diff file by file, merge into `v3-portfolio`.
7. Clear the session before the next phase.

| Phase | What | Claude Code | You | Days |
|---|---|---|---|---|
| 0 | Setup + make everything accurate | README, cleanup, loader | Kaggle data, Postgres, verify | 1–2 |
| 1 | Analytics Engineering (dbt) | Most of the work | Review, learn, run CI | 5–7 |
| 2 | Power BI model + report | Semantic model (TMDL) | All visual work in Desktop | 4–5 |
| 3 | Data Analyst story | Stats, analyses, memo draft | Choose angle, rewrite memo in your words | 3–4 |
| 4 | Final polish + review | README "Start here", consistency pass | Screenshots, video, mock interview | 1–2 |

---

## Phase 0 — Setup and accuracy

**Before you start:** finish Phase 0 in `YOUR_CHECKLIST.md` (Kaggle CSVs in `data/raw/`, `.env` filled, Postgres running).

### Prompt

```
Read CLAUDE.md. We are doing Phase 0 of docs/upgrade/CLAUDE_CODE_PLAN.md.

1. Create branch v3-portfolio from v2-real-data.
2. Remove the old synthetic V1 files from git: data/raw/dim_patients.csv, dim_policies.csv,
   dim_providers.csv, dim_date.csv, fact_claims.csv, diagnosis_reference.csv, and the unused
   V1 dashboard images (Executive Dashboard 1.png, Operartion Dashboard.png, Risk dasboard.png).
   Rename "Fraud Dectection.png" to "fraud_detection.png" and give the other screenshots
   snake_case names; update every link.
3. Replace the nine etl/0X_*.py scripts with ONE loader, etl/load_raw.py, that:
   - finds the Kaggle CSVs (timestamped names) for both Train and Test files,
   - creates schema raw and loads each CSV as-is (all columns TEXT, original column names
     lower-cased) using Postgres COPY via psycopg, not pandas to_sql,
   - is idempotent (drop + recreate each raw table in a transaction),
   - logs row counts per table and fails loudly if a file is missing.
   Keep the old scripts out of the tree (git history has them).
4. Fix requirements.txt: add every package actually imported anywhere (tqdm, psycopg, dbt-postgres,
   sqlfluff, scipy, statsmodels, networkx), remove ones nothing uses. Add .env.example.
5. Remove the headings "Interview defense" and "Honest interview-grade summary" and any similar
   scripted text from docs/. Keep the technical content.
6. Do NOT rewrite the README yet. Instead, create docs/upgrade/README_AUDIT.md listing every claim in
   the current README that is false or unverifiable (folder paths, row counts, feature counts,
   tool names, "production-grade", the ADF claim, the run steps). For each, give the true value and
   where you verified it.
7. Run etl/load_raw.py against my local Postgres and report the row count of every raw table.

Commit after each numbered step. Stop at the end and summarise what I must check.
```

### Acceptance checks (you run these)

- `python etl/load_raw.py` loads raw tables; counts: Train 5,410; inpatient 40,474; outpatient 517,737; beneficiary 138,556; plus the Test files.
- `git ls-files data/raw` shows only `.gitkeep`.
- `README_AUDIT.md` exists and you agree with every line.

---

## Phase 1 — Analytics Engineering (dbt) → AE 10

### Prompt

```
Read CLAUDE.md. We are doing Phase 1 (Analytics Engineering) of docs/upgrade/CLAUDE_CODE_PLAN.md.
Start in plan mode and show me the model list and test list before writing code.

Build a dbt-postgres project in dbt/ named healthcare_fraud:

SOURCES
- sources.yml for every raw table (train, test, inpatient, outpatient, beneficiary for both splits),
  with column descriptions and a note that data is static (2008-11-27 to 2009-12-31).

STAGING (views, schema staging) — rename to snake_case, cast types, nothing else:
- stg_kaggle__providers (label: PotentialFraud Yes/No -> is_flagged boolean; test providers have no label,
  add column dataset_split = 'train'|'test')
- stg_kaggle__beneficiaries (chronic flags 1=Yes, 2=No -> booleans; RenalDiseaseIndicator 'Y'/'0' -> boolean)
- stg_kaggle__inpatient_claims, stg_kaggle__outpatient_claims (money -> numeric, dates -> date,
  procedure codes normalised to strip trailing '.0')

INTERMEDIATE (schema intermediate):
- int_claims_unioned — ONE union of inpatient + outpatient with claim_type. This replaces every
  copy-pasted UNION ALL in the old SQL.
- int_claim_diagnoses_unpivoted, int_claim_procedures_unpivoted (position preserved)
- int_patient_risk_inputs, int_provider_daily_volume

MARTS (tables, schema marts):
- dim_date (generated, covers 2008-01-01..2010-12-31), dim_provider, dim_beneficiary,
  dim_diagnosis (with descriptions from the ICD-9 seed), dim_procedure
- fct_claims — incremental model, unique_key claim_id, grain one row per claim, claim_type column
- bridge_claim_diagnosis, bridge_claim_procedure
- mart_patient_risk — port of sql/analysis/05_risk_scoring; weights in dbt vars, not hard-coded
- mart_provider_features — port of ml/features/01_provider_features.sql, identical column names
  and rounding so the saved models still score it
- mart_portfolio_kpis — ONE row per metric (metric_name, metric_value, definition). This is the single
  definition of: total claims, total reimbursed, flagged providers, flagged rate, flagged reimbursed,
  flagged share. Power BI and the README take these numbers from here.

SEEDS
- icd9_diagnosis_descriptions.csv built from the official CMS ICD-9-CM long-description file
  (download it, keep code format without dots, cite the source URL in the seed's yml).

TESTS
- Generic: unique + not_null on every primary key; relationships from every fact/bridge FK;
  accepted_values on claim_type, dataset_split, risk_tier.
- Singular reconciliation tests (tests/): flagged providers = 506; train providers = 5,410;
  total claims = 558,211; total reimbursed = 556,543,140; flagged reimbursed = 295,681,120.
- Data-quality tests: claim_end_date >= claim_start_date; amounts >= 0; every claim's provider exists;
  report (warn severity) claims dated after the patient's date of death.
- dbt unit test for mart_patient_risk scoring on a 5-row fixture.

CONTRACTS + DOCS
- Enforced model contracts on all marts.
- Descriptions on every model and every mart column. Add a docs/overview.md block.
- exposures.yml declaring the Power BI report as an exposure that depends on the marts it uses.

QUALITY + CI
- .sqlfluff config (postgres dialect, dbt templater) and fix all lint errors.
- pre-commit config running sqlfluff + basic hygiene hooks.
- .github/workflows/dbt_ci.yml: on pull_request and push to v3-portfolio, start a postgres service
  container, download the Kaggle dataset using secrets KAGGLE_USERNAME and KAGGLE_KEY, run
  etl/load_raw.py, then `dbt deps && dbt build`, then `sqlfluff lint`. Fail the job on any error.

MIGRATE OLD SQL
- Move every query in sql/analysis/ into dbt/analyses/, repointed at the marts, and regenerate each
  output file with `dbt compile` + psql. Delete sql/schema/ (dbt now owns the schema) and the old
  materialized-view files.

Finish with: dbt build green locally, `dbt docs generate` done, and a lineage screenshot instruction for me.
```

### Acceptance checks

- `cd dbt && dbt build` → 0 errors, 0 failed tests (warnings only on the post-death check, if any).
- Break a number on purpose (e.g. change a filter) → a reconciliation test fails. Revert.
- `dbt docs serve` → open the lineage graph; every mart traces back to a source.
- GitHub Actions run is green on the PR.

---

## Phase 2 — Power BI → PBI 10

**Before you start:** do Phase 2A in `YOUR_CHECKLIST.md` (save the report as PBIP with TMDL, commit it).

### Prompt

```
Read CLAUDE.md. We are doing Phase 2 (Power BI semantic model) of docs/upgrade/CLAUDE_CODE_PLAN.md.
Only edit files under dashboard/*.SemanticModel/. Never edit *.Report/.

1. Inventory: list every table, column, relationship, measure and calculated column in the TMDL.
   Write it to docs/upgrade/PBI_MODEL_AUDIT.md with a verdict per item (keep / rename / delete / fix).
2. Repoint every table's partition (Power Query M) to the dbt marts schema: fct_claims, dim_provider,
   dim_beneficiary, dim_date, dim_diagnosis, bridge_claim_diagnosis, mart_provider_features,
   mart_patient_risk, mart_portfolio_kpis. Remove 'public v_provider_features' style names;
   rename tables to Claims, Provider, Beneficiary, Date, Diagnosis, Claim Diagnosis, Provider Features,
   Patient Risk, KPIs.
3. Relationships: star schema, single direction, Date marked as date table, bridge handled with
   a many-to-many via Claim Diagnosis only where needed. Hide all key columns and raw ID columns.
4. Create table _Measures. Move every measure there, in display folders (Volume, Money, Fraud,
   Risk, Model, Provider Detail). Replace calculated columns with measures wherever possible.
   Format strings on every measure. Descriptions on every measure.
5. Fix the known bugs in the measures:
   - Fraud Provider Count must count distinct flagged providers across ALL claims.
   - "High Risk Providers" currently counts patients — split into High Risk Patients and High Risk Providers.
   - The Provider Detail comparison table: build it from a field parameter (Metric) with matching
     "Provider value" and "Portfolio value" measures so each row shows its own metric.
   - Peak Daily Claims and the velocity signal must use the same measure.
   - Risk Flag must NOT use the fraud label. Base it on the logistic-regression score
     (add the out-of-fold score column to mart_provider_features in dbt if needed) plus billing
     quartile and velocity. Keep the label as a separate "Known outcome" column.
6. Add one calculation group for time intelligence (Current, MoM %, Rolling 3M).
7. Add a Region-level RLS role example (role per state group) with a short README note on how to test it.
8. Run a best-practice review of the model (unused columns, missing formats, bidirectional filters,
   etc.) and fix everything you can in TMDL. Record anything that needs Desktop in PBI_MODEL_AUDIT.md.

Finish with a list of every visual on every page that I must re-bind or fix in Power BI Desktop,
because measure or table names changed.
```

### Acceptance checks

- The PBIP opens in Power BI Desktop with no errors and refreshes from local Postgres.
- Every KPI card matches `mart_portfolio_kpis` exactly (506, 9.35%, $295.68M, 53.1%).
- The TMDL diff on GitHub is readable: you can find any measure and read its DAX.

---

## Phase 3 — Data Analyst story → DA 9.5–10

**Before you start:** pick your original angle (Phase 3A in `YOUR_CHECKLIST.md`). Recommended: physician network.

### Prompt

```
Read CLAUDE.md. We are doing Phase 3 (Data Analyst story) of docs/upgrade/CLAUDE_CODE_PLAN.md.
All analysis reads from the dbt marts. All numbers are written to reports/metrics.json by code.

Create analysis/ with numbered notebooks (and a matching .py script for each so CI can run it):

01_headline_and_uncertainty
- Fraud rate by billing quartile with Wilson 95% intervals and n per group; chi-square test.
- Show why the old "226x" headline is unstable (Q1 has 2 flagged providers; show the ratio with 1 and 3).
- New headline: share of flagged providers in the top billing quartile (460 of 506) with its interval.
- Bootstrap 95% CI for the diagnosis-stuffing gap (share of claims with 9+ codes, flagged vs not).

02_original_angle — physician network
- Build a bipartite graph provider <-> attending physician from fct_claims.
- For each provider: number of physicians shared with flagged providers, share of claims through
  "shared" physicians. Compare flagged vs non-flagged with intervals.
- Find the largest connected clusters of flagged providers. Export the top clusters as a table.
- State limits clearly (physician IDs are anonymised; sharing is not proof of collusion).

03_post_death_and_data_quality
- Count claims dated after the beneficiary's date of death, by provider label. Report n, not just %.

04_time_ordered_validation
- Train the existing LR pipeline on providers' Jan–Jun 2009 features, test on Jul–Dec 2009 features.
  Report AUC/recall vs the random split. Be honest if it drops.

05_unseen_provider_queue
- Score the 1,353 unlabelled Test providers with the saved LR model (features built by the same dbt
  logic). Produce reports/investigation_queue_test_providers.csv: top 50 by expected exposure
  (score x total reimbursed). This is the real business deliverable: providers nobody has labelled yet.

06_audit_roi
- Audit ROI sensitivity table: queue size (25/50/100/200) x recovery rate (5/10/20%) x cost per audit
  (parameter, default stated as an assumption). Flag every assumption explicitly.

07_risk_score_sensitivity
- Move each risk weight +/-10%; report how many patients change tier. Add a sentence that the weights
  are judgement calls unless a source is cited.

Then draft reports/EXECUTIVE_MEMO.md (max one page): 3 findings, 3 actions, money impact range,
limitations. Mark it clearly DRAFT — the user will rewrite it in their own words.
Every number in the memo must exist in reports/metrics.json.
```

### Acceptance checks

- Every notebook runs top-to-bottom from a fresh kernel.
- Every number in `EXECUTIVE_MEMO.md` can be found in `reports/metrics.json`.
- You can explain each statistical method in one sentence without notes.

---

## Phase 4 — Final polish

### Prompt

```
Read CLAUDE.md. We are doing Phase 4 (final polish) of docs/upgrade/CLAUDE_CODE_PLAN.md.

1. Rewrite README.md from scratch using docs/upgrade/README_AUDIT.md and reports/metrics.json:
   - First screen: one-sentence summary, the new headline, 3 findings, the audit queue result.
   - "Start here" table with three rows (Data Analyst / Power BI / Analytics Engineer), each linking
     the 3 files that role should open first.
   - Architecture diagram (Mermaid) of the real ELT flow. Mention the ADF Copy activity only as a
     one-file cloud proof of concept.
   - Honest limitations section (label provenance, static data, provider-level only).
   - One-command quick start that actually works from a clean clone. Verify it by following it.
   - CI badge, dbt docs link (publish dbt docs to GitHub Pages via a workflow), video link placeholder.
2. Consistency pass: grep every number in README, docs/, reports/ and compare against metrics.json
   and mart_portfolio_kpis. Report mismatches; fix them.
3. Move the ML material under an "Extension: ML screening" section; trim the model card to what is still true.
4. Delete docs/upgrade/README_AUDIT.md and PBI_MODEL_AUDIT.md once everything in them is resolved
   (keep CLAUDE.md and this plan).
```

## Phase 5 — Microsoft Fabric (after Phases 0–4 are merged)

Run the same dbt project on a Fabric Warehouse, as a second target. PostgreSQL stays the main version,
so anyone can still run the project for free. Databricks and Snowflake are out of scope.

### Before the session (only the user can do this)

- Start this only when ready to use it: the Fabric trial lasts 60 days.
- Get a Fabric sign-in. With a work or school account, use that. With a personal email, follow
  https://learn.microsoft.com/en-us/fabric/fundamentals/free-trial-account-personal-email
  (Azure free account, then a user in Entra ID, then the Fabric trial). Azure may ask for a phone number
  and a payment method to verify identity. Some community posts report that new accounts are refused a
  trial, so confirm the trial starts before any code is written.
- Create a workspace on the trial capacity and an empty Warehouse in it.
- Put the connection settings in `.env`. Never commit them.

### Work

1. **Check first.** Connect with `dbt-fabric`, build one staging model, and stop if it fails.
   Confirm which functions and data types the Warehouse supports before rewriting anything.
2. **Load.** Load the raw CSVs into a `raw` schema in the Warehouse. `etl/load_raw.py` uses Postgres COPY,
   so Fabric needs its own loader. The Postgres loader does not change.
3. **Port.** Add a `fabric` target to `profiles.yml` with `env_var()` only. Move the PostgreSQL-only SQL into
   macros with one version per database, so there is one set of models. Known places:
   - `count(*) filter (where ...)`: provider features, portfolio KPIs, scoring sample test
   - `distinct on`: beneficiary staging
   - `lateral`: diagnosis and procedure unpivots, portfolio KPIs
   - `generate_series` and date functions: `dim_date`
   - `age()`: patient risk inputs
   - `percentile_cont`: provider features
   - booleans: `true` / `false`, `boolean` casts and contract types
4. **Prove it matches.** All dbt tests pass on Fabric, including the reconciliation figures, and a script
   compares each mart between PostgreSQL and Fabric. If a figure differs, stop and report it.
5. **Power BI.** Add a separate copy of the semantic model that reads the Warehouse through Direct Lake.
   The PostgreSQL model stays as it is. Check first how Direct Lake handles the calculated tables
   (`Metric`, `Provider Signal`, `Reimbursement Split`, `_Measures`).
6. **Keep the evidence.** Save the dbt results, the comparison output and screenshots (workspace, Warehouse,
   lineage, report) before the trial ends. The README says it ran on a trial and gives the date.

### Done when

- `dbt build` passes on both targets from the same models.
- The comparison shows no differences, or each one is explained.
- CI still runs on PostgreSQL only, because the trial ends.
