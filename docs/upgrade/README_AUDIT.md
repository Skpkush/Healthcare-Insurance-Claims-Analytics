# README audit (Phase 0)

Every claim in `README.md` (branch `v3-portfolio`, after the Phase 0 screenshot renames) checked against files in this repo. Phase 4 rewrites the README from this list; delete this file once every row is resolved.

**Status key:** **FALSE**: contradicted by a file in the repo. **UNVERIFIABLE**: no generated file in the repo backs it. **STALE**: was true for an earlier layout, no longer true after Phase 0. **OK**: matches a generated file (listed so Phase 4 knows what it can keep).

**Evidence files used:** `docs/day3_validation.txt`, `docs/day4_validation.txt` (psql output of row counts), `ml/reports/metrics.json` and `ml/reports/threshold_analysis.csv` (written by `ml/scripts/audit_targeting.py`), `sql/analysis/**/0X_output.txt` (psql output), the saved outputs of `ml/notebooks/01_fraud_detection_models.ipynb`, and the repo tree itself.

Caveat: none of these were re-run in Phase 0. The raw data isn't loaded yet, and the old tables these outputs came from are being replaced by dbt in Phase 1. Phase 1's reconciliation tests re-derive the core figures.

## 1. Header and summary (lines 1–40)

| # | README claim (line) | Status | True value / problem | Verified in |
|---|---|---|---|---|
| 1.1 | "production-grade fraud detection pipeline" (L23) | FALSE | Breaks CLAUDE.md rule 3. What exists: Python loader, Postgres tables and materialized views, one notebook, a Power BI file. No scheduling, monitoring or tests yet. | repo tree |
| 1.2 | "real Medicare claims data" (L12, L23, footer) | UNVERIFIABLE | The data is a Kaggle dataset described by its uploader as Medicare claims. The provenance of the claims and of the `PotentialFraud` label isn't documented. Say "Kaggle dataset of Medicare-style claims; label origin unknown". | `data/download_data.py` (dataset id only) |
| 1.3 | 558,211 claims, 5,410 providers, Nov 2008 – Dec 2009 (L14, L23) | OK | 40,474 inpatient + 517,737 outpatient; 5,410 providers; claims 2008-11-27 to 2009-12-31. | `docs/day4_validation.txt`, `ml/reports/metrics.json` → `reconciliation` |
| 1.4 | "226× Fraud Concentration" headline (L14, L27, findings table, page 3 title, DAX comment, footer) | UNSTABLE (true arithmetic, weak claim) | Q4 34.02% vs Q1 0.15% (ratio ≈ 226.8). But Q1 has only **2** flagged providers out of 1,353, so the ratio moves a lot with ±1 provider. Replaced in Phase 3 (Wilson intervals; Q4 holds 460 of 506 flagged). | `sql/analysis/02_ctes/03_output.txt` |
| 1.5 | Velocity: "96.08% precision, 96% of high-velocity providers (>10 claims/day) are fraud-flagged" (findings table) | UNVERIFIABLE | Derived as 49 flagged of 51 providers above 10/day, but that count only appears in a hand-written doc. The committed query output lists the top 25 only. "Precision" is the wrong word for a descriptive share. | `docs/exposure_reconciliation.md` L42 (hand-written), `sql/analysis/04_fraud_detection/01_output.txt` (top 25 only) |
| 1.6 | Diagnosis stuffing: 9.92% vs 5.99% of claims with 9+ codes, 1.66× (findings table) | FALSE as written | The committed output gives **10.11% vs 6.11%** (21,117 of 208,961 flagged-provider claims vs 20,698 of 338,797), ratio ≈ 1.65. Its denominator excludes the 10,453 claims with no diagnosis code. 9.92/5.99 may use a denominator that includes them, but no file shows it. | `sql/analysis/04_fraud_detection/03_output.txt` |
| 1.7 | Audit list: top 50 = 0.9% of providers, $104.31M, 35.3% of flagged $, all 50 flagged | OK | `list_size 50`: 0.0092, $104,310,630, 0.3528, 50 flagged. | `ml/reports/metrics.json` → `coverage_curve` |
| 1.8 | ML recall 90.1%, 91 of 101 | OK | LR balanced at 0.5: 91 TP of 101, recall 0.901, on the 1,082-provider test split only. | `ml/reports/threshold_analysis.csv` |
| 1.9 | Cohort cost gradient 18.8×: Very High $12,306 vs Healthy $690 | FALSE (dollar values) | Committed output: Very High **$12,501.50**, Healthy **$665.93** per patient (ratio ≈ 18.77). The ratio rounds to 18.8, but neither dollar figure appears in any generated file. | `sql/analysis/02_ctes/02_output.txt` |
| 1.10 | Flagged exposure $295.68M, 506 flagged (9.35%), 53.1% of $556.54M; "gross exposure, not proven loss" | OK | 295,681,120 / 556,543,140 = 0.5313; 506 of 5,410. | `ml/reports/metrics.json` → `reconciliation`; `docs/day3_validation.txt` |

## 2. Architecture (lines 41–58)

| # | README claim | Status | True value / problem | Verified in |
|---|---|---|---|---|
| 2.1 | Flow "Kaggle CSV → Azure Blob → Azure ADF → PostgreSQL → Views" as *the* pipeline | FALSE | The full load was done locally by nine Python scripts (now replaced by `etl/load_raw.py`) into local Postgres. ADF ran **one Copy activity** (`CopyTrainToStaging`) that loaded **one file**, `Train.csv` (5,410 rows), into `stg_train` on an Azure Postgres server. The Azure resources were then deleted. It's a cloud proof of concept, not the pipeline. | `azure/adf/pipelines/pl_load_stg_train.json`, `azure/cost_log.md` |
| 2.2 | "(558K rows)" flowing through Blob/ADF | FALSE | ADF moved 5,410 rows. | `azure/cost_log.md` |
| 2.3 | "PostgreSQL (9 tables)" | OK (count) | 9 tables in `docs/day4_validation.txt`. The table list in section 4 is still wrong (see 4.2–4.4). | `docs/day4_validation.txt` |
| 2.4 | "Views (ML feats)" | STALE | These are materialized views (`mv_provider_features`, `mv_patient_risk_score`), not views. Phase 1 replaces them with dbt marts. | `ml/features/01_provider_features.sql` |
| 2.5 | "LR + XGBoost + RF, AUC 0.9573, Recall 90.1%" | OK | Matches notebook output and `metrics.json` `lr_auc_test`. | notebook outputs, `ml/reports/metrics.json` |
| 2.6 | Target architecture from CLAUDE.md (raw → staging → intermediate → marts) | Not yet in README | Phase 1 builds it; Phase 4 diagram. | `CLAUDE.md` |

## 3. Dashboard (lines 59–92)

| # | README claim | Status | True value / problem | Verified in |
|---|---|---|---|---|
| 3.1 | "4-page interactive dashboard with drill-through"; visuals listed per page (decomposition tree, key influencers, gauge, US map, waterfall…) | UNVERIFIABLE from the repo | The `.pbix` is binary (Git LFS). Visual inventory can only be checked in Power BI Desktop. Phase 2 converts it to PBIP so the definition is reviewable. | `dashboard/Healthcare_Claim_Analytics.pbix` |
| 3.2 | Screenshot note: screenshots show 440 / 8.13%, `.pbix` returns 506 / 9.35% | OK (honest note) | 440 = flagged providers counted on inpatient claims only; 506 = across all claims. Screenshots must be retaken in Phase 4. | `ml/reports/metrics.json` → `flagged_providers_inpatient` = 440, `flagged_providers_all_claims` = 506 |
| 3.3 | Screenshot links | Fixed in Phase 0 | Renamed to snake_case: `executive_command_center.png`, `operations.png`, `fraud_detection.png`, `provider_id_details.png`. Three unused V1 images removed. | `dashboard/` |
| 3.4 | Investigation queue = 225 | OK, with caveat already in README | 225 is the 1,082-provider test split only. Out-of-fold across 5,410 providers: queue 1,060, 434 TP, recall 0.8577. | `ml/reports/metrics.json` → `full_portfolio_queue` |

## 4. Azure ADF section and database schema (lines 95–149)

| # | README claim | Status | True value / problem | Verified in |
|---|---|---|---|---|
| 4.1 | "Full cloud pipeline built on Azure — Blob Storage → Azure Data Factory → PostgreSQL (Aiven)" | FALSE | One Copy activity, one file. The sink was **Azure Database for PostgreSQL Flexible Server** (linked service host `*.postgres.database.azure.com`, B1ms per cost log), **not Aiven**. Resource group deleted after the run. | `azure/adf/linked_services/ls_psql_v2.json`, `azure/cost_log.md` |
| 4.2 | Table list: `dim_diagnosis_code (2,213 rows)` | FALSE | **11,040** rows. | `docs/day4_validation.txt` |
| 4.3 | `bridge_claim_diagnosis (1,710,000 rows)` | FALSE | **1,680,716** rows. | `docs/day4_validation.txt` |
| 4.4 | The 9 listed objects include `v_provider_features` and `v_patient_risk_score` | FALSE | The 9 tables are `dim_date`, `dim_provider`, `dim_beneficiary`, `dim_diagnosis_code`, `dim_procedure_code` (1,324), `fact_inpatient_claims`, `fact_outpatient_claims`, `bridge_claim_diagnosis`, `bridge_claim_procedure` (29,896). The two feature/risk objects are materialized views named `mv_*`, not tables. | `docs/day4_validation.txt`, `sql/schema/` |
| 4.5 | "2.43M total rows" | OK | Sum of the 9 tables = 2,426,249. | `docs/day4_validation.txt` |
| 4.6 | `v_provider_features … (28 engineered features)` | FALSE | **24 features + label** (8 volume, 6 amount, 2 velocity, 3 diagnosis, 3 patient risk, 2 physician). The SQL's own `COMMENT` says "24 features + label". The object is `mv_provider_features`. | `ml/features/01_provider_features.sql` |
| 4.7 | Key feature names table | OK | All 7 names exist in the feature SQL. | `ml/features/01_provider_features.sql` |
| 4.8 | Screenshot "Pipeline Run — Success (5,410 rows)" | OK | Train.csv → `stg_train`, 5,410 rows. | `azure/cost_log.md` |
| 4.9 | ADF artifacts | Minor | Cost log says "5 ADF JSON exports"; the repo has 3 (2 linked services, 1 pipeline). | `azure/adf/` |

## 5. ML model and audit list (lines 152–212)

| # | README claim | Status | True value / problem | Verified in |
|---|---|---|---|---|
| 5.1 | Train 4,328 / test 1,082 / base rate 9.35% | OK | Notebook prints 4,328 (405 fraud) and 1,082 (101 fraud). | notebook cell 3 output |
| 5.2 | Model table (AUC/recall/precision/F1 for LR, RF, XGB) | OK | Values appear in notebook outputs; LR and XGB also in `metrics.json` / `threshold_analysis.csv`. | notebook outputs |
| 5.3 | Threshold table (0.022 / 0.402, queues 313 / 264 / 225 / 116) | OK | Matches. | `ml/reports/threshold_analysis.csv`, `metrics.json` → `threshold_diagnosis` |
| 5.4 | "Same 225 queue: LR 91, XGBoost 84" | OK | `fixed queue of 225` rows. | `ml/reports/threshold_analysis.csv` |
| 5.5 | XGBoost overfit explanation (train AUC 1.0, 35 missed, median 0.09) | OK | `xgb_auc_train` 1.0, `xgb_missed_at_05` 35, `xgb_missed_median_score` 0.0898. | `ml/reports/metrics.json` |
| 5.6 | Audit coverage table (10/25/50/100/200) and ranking comparison | OK | Matches `coverage_curve` and `top50_strategies`. | `ml/reports/metrics.json` |
| 5.7 | Model trained on `is_potentially_fraudulent` from `v_provider_features` | STALE name | The notebook reads `mv_provider_features`, column `label`. | notebook cell 1 source |
| 5.8 | Model is evaluated on a random split only | Gap (not a false claim) | No time-ordered validation yet. Phase 3, notebook 04. | notebook cell 3 (`train_test_split`, random) |

## 6. Tech stack (lines 215–225)

| # | README claim | Status | True value / problem | Verified in |
|---|---|---|---|---|
| 6.1 | "Data Ingestion: Azure Data Factory" | FALSE | Ingestion is Python (`etl/load_raw.py` from Phase 0; nine pandas scripts before). ADF was a one-file proof of concept. | `etl/`, `azure/cost_log.md` |
| 6.2 | "Cloud Storage: Azure Blob Storage" | STALE | Used only for the PoC; resources deleted. | `azure/cost_log.md` |
| 6.3 | "PostgreSQL 15 (Aiven cloud)" | FALSE | Local PostgreSQL. This machine runs PostgreSQL 18; the version used to build v2 isn't recorded anywhere. Azure Flexible Server for the PoC. No Aiven reference anywhere in the repo except the README. | `azure/adf/linked_services/ls_psql_v2.json`, repo-wide search |
| 6.4 | "Feature Engineering: PostgreSQL views + window functions" | Mostly OK | Materialized views. Becomes dbt models in Phase 1. | `ml/features/01_provider_features.sql` |
| 6.5 | "ML Pipeline: scikit-learn, pandas, numpy, matplotlib" | Incomplete | Also XGBoost, SHAP, imbalanced-learn, seaborn. | notebook imports, `requirements.txt` |
| 6.6 | Missing from stack | Gap | dbt, sqlfluff and GitHub Actions arrive in Phase 1. | — |

## 7. Repository structure (lines 229–260)

| # | README claim | Status | True value / problem | Verified in |
|---|---|---|---|---|
| 7.1 | `azure/` holds the six PNGs directly | FALSE | PNGs are in `azure/screenshots/`; ADF JSON in `azure/adf/`; plus `azure/cost_log.md`. | repo tree |
| 7.2 | `sql/schema/` "CREATE TABLE statements" | OK until Phase 1 | 10 files (9 tables + `10_create_performance_indexes.sql`). Phase 1 deletes the folder (dbt owns the schema). | `sql/schema/` |
| 7.3 | `sql/views/` with `v_provider_features`, `v_patient_risk_score` | FALSE | No `sql/views/`. Risk score is `sql/analysis/05_risk_scoring/01_patient_risk_score_view.sql`; features are `ml/features/01_provider_features.sql`. | repo tree |
| 7.4 | `python/01_eda.ipynb`, `02_feature_engineering.ipynb`, `03_ml_models.ipynb`, `04_shap_analysis.ipynb` | FALSE | No `python/` folder. Notebooks are `notebooks/01_initial_eda.ipynb`, `notebooks/02_determine_date_range.ipynb`, `notebooks/02_risk_score_validation.ipynb`, and `ml/notebooks/01_fraud_detection_models.ipynb` (models and SHAP in one notebook). There's no feature-engineering notebook (features are SQL). | repo tree |
| 7.5 | Missing folders | Gap | `data/`, `etl/`, `ml/` (features, models, reports, scripts), `sql/analysis/`, `docs/` aren't shown. | repo tree |
| 7.6 | "(branch: v2-real-data)" | STALE | Work now on `v3-portfolio`. | `git branch` |

## 8. How to run (lines 264–298)

| # | README claim | Status | True value / problem | Verified in |
|---|---|---|---|---|
| 8.1 | `pip install pandas numpy scikit-learn matplotlib seaborn psycopg2` | FALSE | Incomplete. Use `pip install -r requirements.txt` in a `.venv` (fixed in Phase 0). | `requirements.txt` |
| 8.2 | Run `sql/schema/01_create_tables.sql`, `sql/schema/02_create_views.sql` | FALSE | Neither file exists. Schema files are `01_create_dim_date.sql` … `10_create_performance_indexes.sql`. Database bootstrap is `sql/setup_db.sql`. | `sql/` |
| 8.3 | `psql … -d healthcare_v2` | FALSE | `sql/setup_db.sql` creates `healthcare_claims_v2`. | `sql/setup_db.sql`, `.env.example` |
| 8.4 | "2. Load Data" runs the schema file again | FALSE | It loads no data. The load step is now `python etl/load_raw.py` (after `python data/download_data.py` and filling `.env`). | `etl/load_raw.py` |
| 8.5 | "3. Rebuild the Audit List… (no database needed)" | OK | `ml/scripts/provider_features.py` reads the Kaggle CSVs directly from `data/raw/`. Not re-run in Phase 0. | `ml/scripts/provider_features.py` |
| 8.6 | `jupyter notebook python/03_ml_models.ipynb` | FALSE | Path doesn't exist. Actual: `ml/notebooks/01_fraud_detection_models.ipynb`, and it needs `mv_provider_features` in the database. | repo tree, notebook cell 1 |
| 8.7 | No `.env` step | Gap | Copy `.env.example` → `.env` (added in Phase 0). | `.env.example` |

## 9. DAX highlights, contact, footer (lines 302–350)

| # | README claim | Status | True value / problem | Verified in |
|---|---|---|---|---|
| 9.1 | `Quartile Fraud Rate` and `Risk Flag` DAX on table `'public v_provider_features'` | UNVERIFIABLE from the repo | Can't be checked until the model is saved as PBIP/TMDL (Phase 2A). | `.pbix` is binary |
| 9.2 | `Risk Flag` uses `[label] = 1` | Design flaw (not a false claim) | The "risk flag" is built from the fraud label it's meant to predict (target leakage). Fixed in Phase 2. | README L316–329 |
| 9.3 | Certifications PL-300 · AZ-900 · DP-900 · AWS CP | UNVERIFIABLE from the repo | Personal claim. Your call; consider linking credential IDs. | — |
| 9.4 | Footer "Production-grade dashboard · 226× fraud finding" | FALSE | See 1.1 and 1.4. | — |
| 9.5 | "Download Dashboard" link to `.pbix` | STALE after Phase 2 | The `.pbix` gets replaced by the PBIP folder. | `YOUR_CHECKLIST.md` Phase 2B |

## Other inconsistencies found during the audit (not README)

- `ml/reports/metrics.json` lives in `ml/reports/`; CLAUDE.md names `reports/metrics.json` as the generated-numbers file. Phase 3 should decide on one location.
- `notebooks/01_initial_eda.ipynb` has a saved cell output listing the removed V1 CSVs (`fact_claims.csv`, `dim_patients.csv`…). It's stale output, not code. It disappears when the notebook is re-run.
- `docs/exposure_reconciliation.md` contains hand-typed figures (49 of 51, 96.08%) not backed by a generated file. Phase 1/3 should generate them.
- The notebooks connect with `postgresql+psycopg2` to the old tables/materialized views. They break once Phase 1 drops `sql/schema/`, until Phase 3 repoints them at the marts.
