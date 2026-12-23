# Fraud Exposure Reconciliation

## The discrepancy

The Power BI Executive page showed **440 fraud providers (8.13%)** beside **$295.68M exposure**. The SQL layer and README showed **506 providers (9.35%)** for the same $295.68M. Those figures came from two different claim scopes.

| Claim scope | Flagged providers | Reimbursed |
|---|---:|---:|
| Inpatient only | 440 | $241,288,510 |
| Outpatient only | 462 | $54,392,610 |
| **All claims (reported figure)** | **506** | **$295,681,120** |

Inpatient and outpatient provider counts overlap, so they do not add up to 506. Dollars do add up, because each claim belongs to one table.

## Root cause

`Fraud Provider Count` counted distinct providers from `fact_inpatient_claims` only, while `Fraud Dollar Amount` summed both fact tables. The 66 flagged providers with outpatient claims only were left out of the count but kept in the dollars. `Fraud Rate %` inherited the same error.

## Fix

`Fraud Provider Count` now counts distinct flagged providers across both fact tables and still responds to slicers. Queried from the model after the change:

| Measure | Before | After |
|---|---:|---:|
| Fraud Provider Count | 440 | **506** |
| Fraud Rate % | 8.13% | **9.35%** |
| Fraud Dollar Amount | $295.68M | $295.68M |
| Fraud Dollar % of Total | 53.1% | 53.1% |

The dollar figure was always correct. The provider count was wrong. A check is in [`04_exposure_reconciliation.sql`](../dbt/analyses/03_business_metrics/04_exposure_reconciliation.sql), and all figures were recomputed from the raw Kaggle CSVs.

## What $295.68M means

$295.68M is **all money reimbursed to providers carrying the `PotentialFraud` label**. It is gross exposure, not proven fraud loss. The dataset does not say which claims at those providers were fraudulent, so it should be quoted as "dollars at flagged providers".

## Dashboard items fixed in the redesign

- The screenshots were retaken after the model rebuild and show 506 flagged providers.
- The card titled High Risk Providers counted high-risk patients. It was replaced by Critical and High providers, which counts providers.
- The velocity note now comes from a measure and reads 49 of the 51 providers that peaked above 10 claims in a day.
- The **Fraud Rate vs Target** gauge was removed, because its 8.00% target had no source.
