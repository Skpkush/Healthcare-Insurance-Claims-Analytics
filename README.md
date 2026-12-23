# 🏥 Healthcare Provider Fraud Detection V2

<div align="center">

![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-316192?style=for-the-badge&logo=postgresql&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Azure ADF](https://img.shields.io/badge/Azure%20ADF-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)
![scikit-learn](https://img.shields.io/badge/scikit--learn-F7931E?style=for-the-badge&logo=scikit-learn&logoColor=white)
![Git](https://img.shields.io/badge/Git-F05032?style=for-the-badge&logo=git&logoColor=white)

### **End-to-end fraud detection analytics pipeline on real Medicare claims data**
### 558,211 Claims · 5,410 Providers · 90.9% of Flagged Providers in the Top Billing Quartile · Top 50 Audit List Covers 35.3% of Flagged $

[📊 Power BI Project](dashboard/Healthcare_Claim_Analytics.pbip) · [🗄️ SQL Schema](#️-database-schema) · [🤖 ML Model](#-ml-model) · [☁️ Azure Pipeline](#️-azure-adf-pipeline)

</div>

---

## 📌 Project Summary

This project builds a fraud analytics pipeline on the [Kaggle Healthcare Provider Fraud Detection dataset](https://www.kaggle.com/datasets/rohitrox/healthcare-provider-fraud-detection-analysis), covering **558,211 Medicare claims** across **5,410 providers**, with claims dated Nov 2008 to Dec 2009.

> **Core finding: 460 of 506 flagged providers (90.9%) are in the top 25% by billing (95% interval 88.1% to 93.1%).** Recommendation: [one-page memo](reports/EXECUTIVE_MEMO.md) (draft).

The pipeline spans raw data ingestion → PostgreSQL star schema → Azure ADF orchestration → Python ML modeling → Power BI 4-page interactive dashboard with drill-through.

---

## 🔑 Key Findings

| Finding | Metric | Insight |
|---|---|---|
| **Billing concentration** | 90.9% | 460 of 506 flagged providers (90.9%) are in the top billing quartile |
| **Next providers to review** | $57.9M | 50 of the 1,353 unlabelled providers received 43.6% of that group's payments. [Queue](reports/investigation_queue_test_providers.csv) |
| **Performance on later claims** | 78.4% recall | Trained on January to June 2009, tested on new providers in July to December. Full-year data gives 84.8% |
| **Velocity Signal** | 96.08% precision | 96% of high-velocity providers (>10 claims/day) are fraud-flagged |
| **Diagnosis Stuffing** | 1.66× ratio | Fraud providers file 9.92% vs 5.99% claims with 9+ diagnosis codes |
| **Audit Target List** | 35.3% of flagged $ | Top 50 providers (0.9%) cover $104.31M, and all 50 are flagged |
| **ML Model Recall** | 90.1% | Logistic Regression catches 91 of 101 fraud providers on the held-out test set |
| **Cohort Cost Gradient** | 18.8× | Very High cohort costs $12,306 vs Healthy cohort $690 avg |
| **Flagged Exposure** | $295.68M | 506 flagged providers (9.35%) received 53.1% of the $556.54M reimbursed. This is gross exposure, not proven loss. [Reconciliation](docs/exposure_reconciliation.md) |

---

## 🏗️ Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                         DATA PIPELINE                                │
│                                                                      │
│  Kaggle CSV → Azure Blob Storage → Azure ADF → PostgreSQL → Views   │
│  (558K rows)   (Raw landing zone)  (Pipeline)  (9 tables)  (ML feats)│
└──────────────────────────────────────────────────────────────────────┘
                                    ↓
┌──────────────────────────────────────────────────────────────────────┐
│                        ANALYTICS LAYER                               │
│                                                                      │
│   Python (scikit-learn)     →     Power BI (4 pages)                 │
│   LR + XGBoost + RF               Executive | Operations |           │
│   AUC 0.9573 | Recall 90.1%       Fraud Detection | Provider Detail  │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 📊 Dashboard — 4 Pages

### Files

- `dashboard/Healthcare_Claim_Analytics.pbip`: the current report and semantic model, saved as text. It reads the `marts` schema. The measures are in [`_Measures.tmdl`](dashboard/Healthcare_Claim_Analytics.SemanticModel/definition/tables/_Measures.tmdl).
- `dashboard/Healthcare_Claim_Analytics.pbix`: the version before the model rebuild, kept as a backup.
- [Model audit](docs/upgrade/PBI_MODEL_AUDIT.md): what changed for every table, column and measure, and how the report was redesigned.

| Page | Purpose | Key Visuals |
|---|---|---|
| **Page 1 — Executive** | How much money is at flagged providers | KPI cards, written insights, monthly trend, top states, billing quartile, audit priority table |
| **Page 2 — Operations** | Patients, places and conditions behind the cost | Cost by chronic cohort, state summary, top diagnoses, breakdown tree, largest providers |
| **Page 3 — Fraud Detection** | Who to audit first, and model quality | Flagged rate by risk flag and quartile, busiest-day scatter, model test metrics, audit queue |
| **Page 4 — Provider Detail** | Why one provider has its rating (drill-through) | Risk signals, provider against portfolio, monthly trend, diagnoses |

### 📸 Dashboard Screenshots

> Taken from the `.pbip` with no filters selected. How the totals are checked: [reconciliation](docs/exposure_reconciliation.md).

#### Page 1 — Executive Overview
![Executive Overview](dashboard/executive_command_center.png)

#### Page 2 — Operations Analysis
![Operations](dashboard/operations.png)

#### Page 3 — Fraud Detection
![Fraud Detection](dashboard/fraud_detection.png)

#### Page 4 — Provider Detail (Drill-through)
![Provider Detail](dashboard/provider_id_details.png)

---

## ☁️ Azure ADF Pipeline

Full cloud pipeline built on Azure — Blob Storage → Azure Data Factory → PostgreSQL (Aiven).


### Pipeline Screenshots

#### Resource Group Setup
![Resource Group](azure/screenshots/01_resource_group_initial.png)

#### PostgreSQL Initial Setup
![PostgreSQL](azure/screenshots/01_PostgresSQL_initial.png)

#### Linked Services Configuration
![Linked Services](azure/screenshots/02_linked_services.png)

#### ADF Pipeline Canvas
![Pipeline Canvas](azure/screenshots/03_pipeline_canvas.png)

#### Pipeline Run — Success (5,410 rows)
![Pipeline Run](azure/screenshots/04_pipeline_run_success.png)

#### ADF Monitor History
![Monitor History](azure/screenshots/05_adf_monitor_history.png)

---

## 🗄️ Database Schema

The warehouse is a dbt project in [`dbt/`](dbt/README.md). `etl/load_raw.py` copies the eight
Kaggle CSVs into schema `raw` as text; dbt builds three layers on top:

```
raw            8 source tables, all text, loaded by etl/load_raw.py
staging        stg_kaggle__providers, stg_kaggle__beneficiaries,
               stg_kaggle__inpatient_claims, stg_kaggle__outpatient_claims   (views)
intermediate   int_claims_unioned, int_claim_diagnoses_unpivoted,
               int_claim_procedures_unpivoted, int_patient_risk_inputs,
               int_provider_daily_volume                                     (views)
marts          dim_date, dim_provider, dim_beneficiary, dim_diagnosis, dim_procedure,
               fct_claims, bridge_claim_diagnosis, bridge_claim_procedure,
               mart_patient_risk, mart_provider_features, mart_portfolio_kpis,
               mart_provider_scoring_features (tables)
```

The marts hold the labelled train split, except `mart_provider_scoring_features`, which also covers the unlabelled Test providers. Headline figures are defined once in
`mart_portfolio_kpis` and pinned by the reconciliation tests in `dbt/tests/reconciliation/`.
Row counts and column documentation are in the dbt docs site (`dbt docs generate`). It also has the [lineage graph](docs/dbt_lineage.png); open it in the docs site to read the model names.

**Key Engineered Features (`mart_provider_features`):**

| Feature | Signal Type |
|---|---|
| `avg_daily_claims` | Velocity anomaly |
| `peak_daily_claims` | Outlier velocity |
| `claims_with_9plus_diagnoses` | Diagnosis stuffing |
| `avg_patient_chronic_count` | Patient complexity proxy |
| `coefficient_of_variation` | Billing inconsistency |
| `avg_patient_risk_score` | Composite patient risk |
| `distinct_attending_physicians` | Physician concentration |

---

## 🤖 ML Model

**Task**: Binary classification — predict `is_potentially_fraudulent` (provider level)

**Training**: 4,328 providers | **Test**: 1,082 providers | **Base fraud rate**: 9.35%

| Model | AUC | Recall (Fraud) | Precision (Fraud) | F1 |
|---|---|---|---|---|
| **Logistic Regression (balanced)** | **0.9573** | **90.1%** | **40.4%** | **0.558** |
| Random Forest | 0.9538 | 78.2% | 53.7% | 0.637 |
| XGBoost | 0.9404 | 65.3% | 56.9% | 0.608 |

All three use the default 0.5 threshold on the same 20% held-out split.

### Why XGBoost recall was 65%

**The low recall comes mostly from the 0.5 threshold, not from weak ranking.** XGBoost hits AUC 1.0 on train and 0.94 on test, so it memorises the training data and its scores for unseen fraud providers land far below 0.5. Of the 35 fraud providers it missed, the median score was only 0.09. XGBoost already uses `scale_pos_weight`, so class weighting is not the difference. The simpler Logistic Regression does not overfit this way, so 0.5 happens to suit it.

The threshold was tuned on 5-fold cross-validation inside the training set, then graded once on the test set:

| Model | Threshold | Queue | Fraud caught | Recall | Precision |
|---|---:|---:|---:|---:|---:|
| XGBoost, default | 0.50 | 116 | 66 / 101 | 65.3% | 56.9% |
| **XGBoost, tuned** | **0.022** | **313** | **94 / 101** | **93.1%** | **30.0%** |
| LR, default | 0.50 | 225 | 91 / 101 | 90.1% | 40.4% |
| LR, tuned | 0.402 | 264 | 92 / 101 | 91.1% | 34.8% |

**Fair comparison, same 225-provider queue:** LR catches 91 and XGBoost catches 84. LR is still the better screen here, but the real gap is 7 providers, not the 25 seen at the default threshold. The other 18 came from the threshold. Tuning buys recall with extra false positives, so the right threshold depends on how many cases the review team can handle.

**Investigation queue:** 225 is the test split only (1,082 providers). Scored out-of-fold across all 5,410 providers, LR flags **1,060** (434 true, 626 false positives) with **85.8% recall**, which is the more stable estimate of the 90.1%. Details: [`threshold_analysis.csv`](ml/reports/threshold_analysis.csv).

---

## 🎯 Audit Target List

**Business question: the audit team can open 50 files this cycle. Which 50, and how much of the flagged dollars do they cover?**

> **Top 50 providers (0.9% of 5,410) cover $104.31M, or 35.3% of the $295.68M at flagged providers. All 50 carry the fraud flag.**

| List size | % of providers | Flagged in list | Coverage of flagged $ |
|---:|---:|---:|---:|
| 10 | 0.2% | 10 | 11.4% |
| 25 | 0.5% | 25 | 21.9% |
| **50** | **0.9%** | **50** | **35.3%** |
| 100 | 1.8% | 93 | 52.2% |
| 200 | 3.7% | 170 | 71.5% |

**Ranking choice:** sorting by reimbursed dollars beat both model scores at list size 50.

| Ranking | Flagged in top 50 | Coverage of flagged $ |
|---|---:|---:|
| **Reimbursed dollars** | **50** | **35.3%** |
| LR score (out-of-fold) | 49 | 32.4% |
| XGBoost score (out-of-fold) | 50 | 31.8% |

For a list this short, a SQL sort is enough. The models earn their place further down, where billing stops separating cases: 7 of the top 100 by dollars are not flagged.

**Files:** [`audit_top50_providers.csv`](ml/reports/audit_top50_providers.csv) · [`audit_coverage_curve.csv`](ml/reports/audit_coverage_curve.csv) · [`04_audit_top50_providers.sql`](dbt/analyses/04_fraud_detection/04_audit_top50_providers.sql)

**Read this with care:** "flagged dollars" means everything paid to labelled providers, not confirmed fraud loss. The label's origin is unknown and billing volume is its strongest predictor, so 50 of 50 may partly reflect how the label was built.

---

## 🔎 Analyses

Seven short analyses in [`analysis/`](analysis/), each as a notebook and a matching script. They read only the dbt marts and write every figure to [`reports/metrics.json`](reports/metrics.json).

| Analysis | Answer |
|---|---|
| [1. Headline and uncertainty](analysis/01_headline_and_uncertainty.ipynb) | 460 of 506 flagged providers (90.9%) are in the top billing quartile. This replaces an older ratio between the top and bottom quartiles, which rested on 2 flagged providers and would range from 153x to 460x if that count changed by one. |
| [2. Physician network](analysis/02_physician_network.ipynb) | Sharing physicians is not a signal on its own. Flagged providers have 118 links with each other, and chance gives 96 to 140 among providers of the same size. |
| [3. Claims after death and data quality](analysis/03_post_death_and_data_quality.ipynb) | 0 claims start after the recorded date of death, so this dataset cannot show that kind of fraud. |
| [4. Time-ordered validation](analysis/04_time_ordered_validation.ipynb) | On new providers in the later half-year, AUC is 0.922 and recall 78.4%, against 0.934 and 84.8% with full-year data. |
| [5. Queue of unlabelled providers](analysis/05_unseen_provider_queue.ipynb) | The first 50 to review. About 40 would be expected to carry a flag. 48 of them also lead on dollars alone. |
| [6. Audit return](analysis/06_audit_roi.ipynb) | With placeholder costs and recovery rates, 50 audits break even at 0.48% recovery. Past 100 audits the extra files stop paying at 5% recovery. |
| [7. Risk score sensitivity](analysis/07_risk_score_sensitivity.ipynb) | Moving one weight by 10% changes the tier of at most 3.3% of patients. The weights are judgement calls. |

![Flagged rate by billing quartile](reports/figures/flagged_rate_by_quartile.png)

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| **Data Ingestion** | Azure Data Factory (ADF) |
| **Cloud Storage** | Azure Blob Storage |
| **Database** | PostgreSQL 15 (Aiven cloud) |
| **Feature Engineering** | PostgreSQL views + window functions |
| **ML Pipeline** | Python — scikit-learn, pandas, numpy, matplotlib |
| **Visualization** | Microsoft Power BI Desktop |
| **Version Control** | Git + GitHub |

---

## 📁 Repository Structure

```
Healthcare-Insurance-Claims-Analytics/
│
├── data/download_data.py               # Kaggle download (CSVs land in data/raw/, gitignored)
├── etl/
│   ├── setup_db.sql                    # one-time database + user bootstrap
│   └── load_raw.py                     # COPY the CSVs into schema raw
├── dbt/                                # dbt project: staging → intermediate → marts
│   ├── models/                         # SQL models + YAML docs, tests, contracts
│   ├── tests/                          # reconciliation + data-quality tests
│   ├── analyses/                       # SQL analyses and their generated outputs
│   ├── seeds/                          # ICD-9-CM v32 diagnosis descriptions (CMS)
│   └── scripts/                        # seed builder, analysis runner, lint hook
├── ml/                                 # models, feature script, reports
├── analysis/                           # numbered analyses (.py + .ipynb), run_all.py, memo check
├── reports/                            # metrics.json, executive memo, review queue, figures
├── notebooks/                          # EDA and risk-score notebooks
├── dashboard/                          # Power BI project (.pbip, TMDL model), old .pbix, screenshots
├── azure/                              # ADF pipeline JSON + screenshots
├── docs/                               # design notes and audits
└── .github/workflows/dbt_ci.yml        # CI: load raw, dbt build, lint, rerun analyses
```

---

## 🚀 How to Run

Windows PowerShell, from the repo root. Requires Python 3.11 and a local PostgreSQL.

### 1. Environment
```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env      # then set DB_PASSWORD in .env
```

### 2. Database bootstrap (once, as the postgres superuser)
```powershell
psql -U postgres -h localhost -v healthcare_password='<same as DB_PASSWORD>' -f etl/setup_db.sql
```

### 3. Download and load the raw data
```powershell
python data/download_data.py     # needs Kaggle API credentials
python etl/load_raw.py
```

### 4. Build and test the warehouse
```powershell
cd dbt
dotenv -f ..\.env run -- dbt deps --profiles-dir .
dotenv -f ..\.env run -- dbt build --profiles-dir .
cd ..
```

### 5. Rebuild the Audit List and Threshold Analysis (no database needed)
```powershell
python ml/scripts/audit_targeting.py
```

### 6. Rerun the analyses (needs step 4)
```powershell
python analysis/run_all.py       # runs every notebook in a fresh kernel, rebuilds reports/
python analysis/check_memo.py    # every number in the memo must be in reports/metrics.json
```

### 7. Run the ML notebook
```powershell
jupyter notebook ml/notebooks/01_fraud_detection_models.ipynb
```
The notebook still queries the pre-dbt view `mv_provider_features`; it has not yet been moved to
`marts.mart_provider_features`, which has the same columns.

### 8. Open Dashboard
```
Open dashboard/Healthcare_Claim_Analytics.pbip in Power BI Desktop, then click Refresh
```

The project holds no data, so visuals are empty until the first refresh. Run step 4 first. The `Server` and `Database` parameters are under Transform data > Edit parameters.

**Test row-level security:** Modeling > View as, tick `Northeast`, `Midwest`, `South` or `West`, then OK. Each role sees only patients who live in that Census region, and their claims. Provider attributes such as the risk flag are not filtered, because the data has no provider location. Patients with the "Other" state code belong to no role.

---

## 💡 DAX Highlights

```dax
Flagged Provider Rate =
DIVIDE([Flagged Providers], [Providers])

Flagged Reimbursed =
CALCULATE([Total Reimbursed], KEEPFILTERS(Provider[Is Flagged] = TRUE()))

Reimbursed by Diagnosis =
CALCULATE(
    [Total Reimbursed],
    CROSSFILTER('Claim Diagnosis'[claim_id], Claims[claim_id], BOTH)
)
```

The provider risk flag is not DAX. It is computed in dbt (`mart_provider_features`) from the out-of-fold model score, billing quartile and peak daily claims, and does not read the provider's own label.

---

## 📬 Contact

**Sumit Kumar Prajapat**

- 🔗 GitHub: [github.com/Skpkush](https://github.com/Skpkush)
- 💼 LinkedIn: [linkedin.com/in/sumit-kumar-prajapat](https://linkedin.com/in/sumit-kumar-prajapat)
- 🏅 Certifications: PL-300 · AZ-900 · DP-900 · AWS Cloud Practitioner

---

<div align="center">

**⭐ Star this repo if you found it useful!**

*Real Medicare data · End-to-end pipeline · Power BI dashboard*

</div>
