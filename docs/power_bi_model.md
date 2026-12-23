# Power BI model notes

The report is in `dashboard/Healthcare_Claim_Analytics.pbip`. The model is saved as TMDL in
`dashboard/Healthcare_Claim_Analytics.SemanticModel` and reads only the dbt schema `marts`.
`dashboard/Healthcare_Claim_Analytics.pbix` is the version before the model was rebuilt, kept as a backup.

The project holds no data, so visuals are empty until the first refresh. The `Server` and `Database`
parameters are under Transform data > Edit parameters.

## Risk Flag

Defined once, in `mart_provider_features`. "Model hit" is an out-of-fold logistic-regression score
of 0.5 or more. Each provider is scored by a model trained on other providers' labels.

| Flag | Rule | Providers | Also flagged in the dataset |
|---|---|---|---|
| Critical | model hit, top billing quartile and peak day above 10 claims | 49 | 47 |
| High | model hit and top billing quartile | 938 | 381 |
| Review | model hit only | 73 | 6 |
| Watch | no model hit, but top quartile or peak day above 10 | 366 | 32 |
| Normal | none of these | 3,984 | 40 |

The rule is in `dbt/models/marts/mart_provider_features.sql`.

## Relationships

All many-to-one and single direction:

| From | To |
|---|---|
| Claims[provider_id] | Provider[Provider ID] |
| Claims[beneficiary_id] | Beneficiary[beneficiary_id] |
| Claims[claim_start_date] | Date[Date] |
| Claim Diagnosis[claim_id] | Claims[claim_id] |
| Claim Diagnosis[diagnosis_code] | Diagnosis[Diagnosis Code] |
| Patient Risk[beneficiary_id] | Beneficiary[beneficiary_id] |

Reimbursed by Diagnosis turns on two-way filtering inside the measure, because it is the only one
that needs claims filtered by diagnosis.

## Row-level security

There is one role for each Census region: Northeast, Midwest, South and West. To test one: Modeling > View as,
tick the role, then OK. Each role sees only patients who live in that region, and their claims. Provider
attributes such as the Risk Flag are not filtered, because the data has no provider location. Patients with
the "Other" state code belong to no role.

## Best-practice review

`python dashboard/check_model.py` reads the TMDL files and fails if it finds a two-way or many-to-many
relationship, a measure without a format string, description or display folder, a visible column without a
description, or a column that sums by default. CI runs it on every pull request.

Accepted, not changed:

- Columns ending in "(feature)" are whole-period provider numbers. They sit in Provider because
  visuals list them beside the provider ID, and columns from two tables cross-join in a visual.
  They do not respond to date or patient filters.
- A calculation group makes Power BI treat every measure as type Variant. Format strings still apply.
- The RLS roles filter patients and claims by the patient's Census region. Provider attributes stay
  visible for the whole portfolio, and the Other region (code 54) belongs to no role.

## Reading the report

- Flagged is a label supplied with the dataset. It is not proof of fraud.
- Flagged providers also bill far more claims, so part of the money concentration is size.
- Reimbursed by diagnosis counts a claim under each of its diagnosis codes, so those bars do not add up
  to the total.
- AUC, precision and recall come from the held-out test split and do not respond to filters.
- Insight sentences are measures in the Insights folder. They update with the filters.

## Performance

[Performance Analyzer on the Fraud Detection page](pbi_performance.png), recorded in Power BI Desktop
on a local machine. Among the visuals visible in the capture, the Audit queue takes longest. It is the
widest table on the page, with ten columns per provider.

## Measures

| Folder | Measure | Description |
|---|---|---|
| Audit Priority | Priority Flagged Providers | Flagged providers whose Risk Flag is Critical or High. |
| Audit Priority | Priority Provider Coverage | Share of flagged providers whose Risk Flag is Critical or High. |
| Audit Priority | Priority Reimbursed Coverage | Share of flagged reimbursement that sits at Critical and High providers. |
| Checks | KPI Mismatches | Number of dbt KPIs that differ from the matching measure with all filters removed. Expected value: 0. |
| Fraud | 9+ Diagnoses Rate | Share of claims with 9 or 10 diagnosis codes filled. |
| Fraud | Flagged Provider Multiple | Reimbursed per flagged provider divided by reimbursed per provider that is not flagged. |
| Fraud | Flagged Provider Rate | Flagged Providers divided by Providers, both in the same filter context. |
| Fraud | Flagged Providers | Distinct providers labelled PotentialFraud = Yes with any claim in context, inpatient or outpatient. |
| Fraud | Flagged Reimbursed | Reimbursed on all claims billed by flagged providers. This is exposure, not proven fraud. |
| Fraud | Flagged Reimbursed Share | Flagged Reimbursed divided by Total Reimbursed. |
| Fraud | Flagged Share of Velocity Outliers | Flagged Velocity Outliers divided by Velocity Outliers. |
| Fraud | Flagged Velocity Outliers | Velocity Outliers that the dataset also flags. |
| Fraud | Velocity Outliers | Providers whose Peak Daily Claims is above 10. |
| Insights | Insight Audit Priority | What auditing the Critical and High providers would cover. |
| Insights | Insight Cohort | Cost of the sickest cohort against patients with no chronic condition. |
| Insights | Insight Concentration | Share of providers that are flagged and their share of reimbursement. |
| Insights | Insight Inpatient | Inpatient share of claims against its share of reimbursement. |
| Insights | Insight Model | Held-out test results of the model in plain words. |
| Insights | Insight Provider | Plain-language summary of the selected provider. |
| Insights | Insight Provider Multiple | How much more a flagged provider receives than one that is not flagged. |
| Insights | Insight Provider Rating | Reasons behind the selected provider's Risk Flag, and the next step. |
| Insights | Insight Quartile | Share of reimbursement held by the top billing quartile. |
| Insights | Insight Top State | State with the most reimbursement at flagged providers. |
| Insights | Insight Velocity | Flagged share of providers that peak above 10 claims a day. |
| Model | Model AUC | Area under the ROC curve. Held-out test split, logistic regression at threshold 0.5, from mart_model_metrics. |
| Model | Model F1 | Harmonic mean of precision and recall. Held-out test split, logistic regression at threshold 0.5, from mart_model_metrics. |
| Model | Model Precision | Share of the review queue that is flagged. Held-out test split, logistic regression at threshold 0.5, from mart_model_metrics. |
| Model | Model Recall | Share of flagged providers the model catches. Held-out test split, logistic regression at threshold 0.5, from mart_model_metrics. |
| Model | Model Review Queue | Providers the model sends to review in the test split only, not the whole portfolio. Held-out test split, logistic regression at threshold 0.5, from mart_model_metrics. |
| Model | Model Score | Average out-of-fold logistic-regression score of the providers in context. |
| Money | Avg Claim Amount | Total Reimbursed divided by Total Claims. |
| Money | Avg Claim vs Portfolio | Avg Claim Amount minus Portfolio Avg Claim Amount. |
| Money | Claim Amount Std Dev | Population standard deviation of the reimbursed amount per claim. |
| Money | Cost Multiple vs Healthy | Reimbursed per Patient divided by the same figure for patients with no chronic condition. |
| Money | High Value Claim Rate | High Value Claims divided by Total Claims. |
| Money | High Value Claims | Claims reimbursed above High Value Threshold. |
| Money | High Value Threshold | Average claim plus two standard deviations, for the claims in context. |
| Money | Inpatient Reimbursed Share | Share of the reimbursed amount that is on inpatient claims. |
| Money | Portfolio Avg Claim Amount | Avg Claim Amount over all providers, ignoring provider filters. |
| Money | Reimbursed Share | Share of the reimbursed amount shown in the visual that belongs to this row. |
| Money | Reimbursed by Diagnosis | Reimbursed on claims that carry the selected diagnosis. A claim with several codes counts under each, so rows do not add up to the total. |
| Money | Reimbursed per Patient | Total Reimbursed divided by Patients. |
| Money | Reimbursed per Provider | Reimbursed amount per provider with claims in context. |
| Money | Reimbursement Split Value | Value of one Reimbursement Split category; Total Reimbursed when no single category is selected. |
| Money | Total Reimbursed | Sum of the reimbursed amount on the claims in context. |
| Provider Detail | Is Velocity Signal | True when Peak Daily Claims is above 10. |
| Provider Detail | Peak Daily Claims | Most claims a provider started on one day; the highest across providers when several are in context. The velocity signal uses this measure. |
| Provider Detail | Portfolio 9+ Diagnoses Rate | 9+ Diagnoses Rate over all providers. |
| Provider Detail | Portfolio Avg Patient Risk Score | Avg Patient Risk Score over all providers. |
| Provider Detail | Portfolio Claims per Provider | Claims per Provider over all providers. |
| Provider Detail | Portfolio Value | Value of the Metric row over all providers. The claims row is the average per provider. |
| Provider Detail | Provider Billing Quartile | Billing Quartile of the provider in context. |
| Provider Detail | Provider Billing Rank | Dense rank of the provider by Total Reimbursed among all providers. |
| Provider Detail | Provider Known Outcome | Dataset label of the provider in context. |
| Provider Detail | Provider Risk Flag | Risk Flag of the provider in context. |
| Provider Detail | Provider Value | Value of the Metric row for the selected provider. Blank unless one provider is in context. |
| Provider Detail | Recommended Action | Next step for each Risk Flag value. |
| Provider Detail | Selected Provider | ID of the provider in context, or a prompt to choose one. |
| Provider Detail | Signal Status | Value of the Provider Signal row for the selected provider. |
| Risk | Avg Patient Risk Score | Average over providers of their claim-weighted patient risk score. Whole-period feature: it does not respond to date or patient filters. |
| Risk | High Risk Patient Share | High Risk Patients divided by Patients. |
| Risk | High Risk Patients | Patients in the High risk tier with a claim in context. |
| Risk | High Risk Providers | Providers whose Risk Flag is Critical or High. The flag does not use the dataset label. |
| Titles and Labels | Avg Claim by Type Label | Average claim split by claim type: IP is inpatient, OP is outpatient. |
| Titles and Labels | Avg Claim vs Portfolio Label | Difference from the portfolio average claim as text. |
| Titles and Labels | Claims Latest Month Label | Change in claims between the last month in context and the month before it. |
| Titles and Labels | Claims Trend Title | Trend chart title with the claim period in context. |
| Titles and Labels | Claims per Patient Label | Claims per Patient as text. |
| Titles and Labels | Cost Multiple Label | Cost Multiple vs Healthy as text. |
| Titles and Labels | Executive Title | Executive page title with the claim period in context. |
| Titles and Labels | Flagged Provider Label | Flagged provider count as text. |
| Titles and Labels | Flagged Share Label | Flagged Reimbursed Share as text. |
| Titles and Labels | Flagged Velocity Label | Flagged Velocity Outliers as text. |
| Titles and Labels | Fraud Title | Fraud page title with the selected billing quartile or risk flag. |
| Titles and Labels | High Value Label | High Value Claim Rate and threshold as text. |
| Titles and Labels | Model Recall Label | Model Recall as text. |
| Titles and Labels | Model Test Label | Name of the model behind the test metrics. |
| Titles and Labels | Operations Title | Operations page title with the selected state and cohort. |
| Titles and Labels | Patient Cost Label | Cost Multiple vs Healthy as text. |
| Titles and Labels | Period Label | First and last claim month in context. |
| Titles and Labels | Priority Coverage Label | Priority Flagged Providers as text. |
| Titles and Labels | Priority Dollars Label | Flagged reimbursement at Critical and High providers, against all flagged reimbursement. |
| Titles and Labels | Priority Share Label | High Risk Providers as a share of all providers. |
| Titles and Labels | Provider Claims Label | Portfolio average claims per provider as text. |
| Titles and Labels | Provider Count Label | Provider count to show beside Flagged Providers. |
| Titles and Labels | Provider Rank Label | Billing rank of the selected provider as text. |
| Titles and Labels | Provider Title | Provider Detail page title. |
| Titles and Labels | Reimbursed Latest Month Label | Change in reimbursed between the last month in context and the month before it. |
| Titles and Labels | Top State Label | Top State by Claims as text. |
| Titles and Labels | Top State by Claims | State with the most claims in context. |
| Volume | Active States | States with at least one claim in context, excluding unknown. |
| Volume | Claims per Patient | Total Claims divided by Patients. |
| Volume | Claims per Provider | Total Claims divided by Providers. |
| Volume | Diagnosis Rows | Diagnosis codes recorded on the claims in context. A claim can carry up to 10. |
| Volume | Inpatient Claim Share | Share of claims that are inpatient. |
| Volume | Inpatient Claims | Inpatient claims in context. |
| Volume | Outpatient Claims | Outpatient claims in context. |
| Volume | Patients | Distinct patients with a claim in context. Responds to provider, date and patient filters. |
| Volume | Providers | Distinct providers with a claim in context. |
| Volume | Total Claims | Claims in context, inpatient plus outpatient. |

## History

The comparison with the old model, item by item, was removed once every point was fixed. It is in git
history as `docs/upgrade/PBI_MODEL_AUDIT.md` (commit `771bca2`).
