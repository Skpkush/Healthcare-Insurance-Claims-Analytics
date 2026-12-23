# Healthcare Provider Fraud Analytics

[![dbt CI](https://github.com/Skpkush/Healthcare-Insurance-Claims-Analytics/actions/workflows/dbt_ci.yml/badge.svg?branch=v2-real-data)](https://github.com/Skpkush/Healthcare-Insurance-Claims-Analytics/actions/workflows/dbt_ci.yml)

Which healthcare providers should an insurer audit first? This project answers that from 558,211 Medicare-style claims, using PostgreSQL, dbt, Python and Power BI.

**460 of the 506 flagged providers (90.9%) are in the top billing quartile** (95% interval 88.1% to 93.1%).

- **Money:** flagged providers received $295.7M, or 53.1% of all payments. This is everything they were paid, not proven fraud.
- **Later claims:** trained on the first half of 2009 and tested on new providers in the second half, the model finds 78.4% of flagged providers. With full-year data it finds 84.8%.
- **A signal that did not hold up:** flagged providers share physicians with each other 118 times, but chance alone gives 96 to 140 among providers of the same size.

**Result: a review queue of 50 providers that nobody has labelled yet.** They are 3.7% of that group and received 43.6% of its payments ($57.9M). The model expects about 40 of them to match the profile of a flagged provider. See the [queue](reports/investigation_queue_test_providers.csv) and the [one-page memo](reports/EXECUTIVE_MEMO.md) (draft).

![Executive page of the Power BI report](dashboard/executive_command_center.png)

## Start here

| If you review for | Open these first |
|---|---|
| **Data Analyst** | [Executive memo](reports/EXECUTIVE_MEMO.md) · [Headline and its uncertainty](analysis/01_headline_and_uncertainty.ipynb) · [Review queue](analysis/05_unseen_provider_queue.ipynb) |
| **Power BI** | [Model notes](docs/power_bi_model.md) · [Measures as TMDL](dashboard/Healthcare_Claim_Analytics.SemanticModel/definition/tables/_Measures.tmdl) · [Report project](dashboard/Healthcare_Claim_Analytics.pbip) |
| **Analytics Engineer** | [dbt project](dbt/README.md) · [Claims union model](dbt/models/intermediate/int_claims_unioned.sql) · [CI workflow](.github/workflows/dbt_ci.yml) |

- **dbt docs:** [model and column documentation with lineage](https://skpkush.github.io/Healthcare-Insurance-Claims-Analytics/), published from the default branch
- **Video walkthrough:** to be added

## Architecture

```mermaid
flowchart LR
    csv["Kaggle CSVs"] -->|"load_raw.py (COPY)"| raw
    subgraph pg["PostgreSQL, built and tested by dbt"]
        raw[("raw")] --> stg["staging<br/>rename and cast"]
        stg --> inter["intermediate<br/>unions, unpivots, aggregates"]
        inter --> marts["marts<br/>facts, dimensions, bridges"]
    end
    marts --> pbi["Power BI report"]
    marts --> nb["Python analyses"]
    nb --> rep["reports folder<br/>metrics, memo figures, queue"]
    csv --> ml["ML scoring script"]
    ml -->|"seeds: scores and test metrics"| marts
```

- **Tests:** the headline totals are pinned by [reconciliation tests](dbt/tests/reconciliation/). If one moves, the build fails.
- **CI:** on every pull request, GitHub loads the full dataset, runs `dbt build`, lints the SQL, reruns the analyses and checks that the numbers in this README, the memo and the model card exist in a generated file.
- **Cloud proof of concept:** one Azure Data Factory Copy activity loaded one file (`Train.csv`, 5,410 rows) into Azure PostgreSQL. The resources were then deleted. The [pipeline JSON](azure/adf/pipelines/pl_load_stg_train.json) and [screenshots](azure/screenshots/) are kept. The main pipeline does not use Azure.

## Quick start

Windows PowerShell. You need Python 3.11, PostgreSQL with `psql` on the PATH, and a [Kaggle API token](https://www.kaggle.com/docs/api) in `%USERPROFILE%\.kaggle\kaggle.json`.

**Once:** create the settings file and the database. Use the same password in both places.

```powershell
Copy-Item .env.example .env      # then set DB_PASSWORD in .env
psql -U postgres -h localhost -v healthcare_password='<same as DB_PASSWORD>' -f etl/setup_db.sql
```

**Then one command** installs the packages, downloads and loads the data, builds the warehouse and runs every test:

```powershell
.\setup.ps1
```

If PowerShell blocks the script, use `powershell -ExecutionPolicy Bypass -File setup.ps1`.

Afterwards you can:

| To | Run |
|---|---|
| Open the report | `dashboard/Healthcare_Claim_Analytics.pbip` in Power BI Desktop, then Refresh |
| Rerun the analyses | `.venv\Scripts\python.exe analysis\run_all.py` |
| Check the numbers in the docs | `.venv\Scripts\python.exe analysis\check_docs.py` |
| Rebuild the model scores and thresholds | `.venv\Scripts\python.exe ml\scripts\audit_targeting.py` |

## Analyses

Each one is a notebook with a matching script in [`analysis/`](analysis/). They read only the dbt marts and write every figure to [`reports/metrics.json`](reports/metrics.json).

| Question | Answer |
|---|---|
| [1. Where are the flagged providers?](analysis/01_headline_and_uncertainty.ipynb) | Mostly in the top billing quartile. This replaces an older ratio between the top and bottom quartiles, which rested on 2 flagged providers. |
| [2. Do shared physicians point to fraud?](analysis/02_physician_network.ipynb) | Not on their own. The links are explained by provider size. |
| [3. Are there claims after death?](analysis/03_post_death_and_data_quality.ipynb) | No claim starts after the recorded date of death. |
| [4. Does the model hold up over time?](analysis/04_time_ordered_validation.ipynb) | Mostly. AUC is 0.922 on new providers in the later half-year, against 0.934 with full-year data. |
| [5. Who should be reviewed next?](analysis/05_unseen_provider_queue.ipynb) | The queue of 50. Sorting by dollars alone would pick 48 of the same providers. |
| [6. Does auditing pay?](analysis/06_audit_roi.ipynb) | With an assumed $5,000 per audit, 50 audits break even at 0.48% recovery. |
| [7. Do the risk score weights matter?](analysis/07_risk_score_sensitivity.ipynb) | A little. Moving one weight by 10% changes the tier of at most 3.3% of patients. |

![Flagged rate by billing quartile](reports/figures/flagged_rate_by_quartile.png)

## Power BI report

Four pages on a star schema, saved as text (PBIP and TMDL) so that every measure can be reviewed in git.

| Page | Question it answers |
|---|---|
| Executive (above) | How much money is at flagged providers? |
| [Operations](dashboard/operations.png) | Which patients, places and conditions drive the cost? |
| [Fraud Detection](dashboard/fraud_detection.png) | Who should be audited first, and how good is the model? |
| [Provider Detail](dashboard/provider_id_details.png) | Why does one provider have its rating? |

The Risk Flag does not read the provider's own label. It combines a model score from other providers' labels, the billing quartile and the busiest day. 47 of the 49 providers it marks Critical are flagged in the dataset. [Model notes](docs/power_bi_model.md) cover the relationships, row-level security and limits.

## Extension: ML screening

A model scores each provider from the features in `mart_provider_features`. These results are on a random 20% of providers held out from training, at the default 0.5 threshold:

| Model | AUC | Recall | Precision |
|---|---:|---:|---:|
| **Logistic regression** | 0.957 | 90.1% | 40.4% |
| Random forest | 0.954 | 82.2% | 48.0% |
| XGBoost | 0.940 | 65.3% | 56.9% |

- **Logistic regression is used** because it finds the most flagged providers. The cost is false alarms: it sends 225 providers for review and 91 are flagged.
- **Most of the XGBoost gap is the threshold.** With the same 225 reviews, it finds 84.
- **For a short list, sorting by dollars is enough.** The 50 largest billers are all flagged and hold 35.3% of the money at flagged providers. The model helps further down the list.

More detail: [model card](ml/reports/model_card.md) and [training notebook](ml/notebooks/01_fraud_detection_models.ipynb).

## Limitations

- **The label is not proof of fraud.** It comes with the dataset and its origin is not documented.
- **The headline may be partly circular.** If billing size was used to create the label, large billers would be flagged by design.
- **The data is a fixed snapshot** of claims from November 2008 to December 2009. There is no live feed.
- **Results are per provider.** They cannot show which claims or physicians are the problem.
- **The review queue cannot be graded,** because those providers have no labels.
- **Audit costs and recovery rates are assumptions,** not data.

## Data

[Healthcare Provider Fraud Detection Analysis](https://www.kaggle.com/datasets/rohitrox/healthcare-provider-fraud-detection-analysis) on Kaggle. The files are downloaded by script and are not stored in this repository. An earlier version counted 440 flagged providers because it read inpatient claims only; the [reconciliation note](docs/exposure_reconciliation.md) explains the fix.

## Contact

**Sumit Kumar Prajapat** · [GitHub](https://github.com/Skpkush) · [LinkedIn](https://linkedin.com/in/sumit-kumar-prajapat) · Certifications: PL-300, AZ-900, DP-900, AWS Cloud Practitioner
