# Model card: provider fraud flag

A screening model that ranks providers for human review. It does not decide whether a provider committed fraud.

## Data

One row per labelled provider: 5,410 providers, 506 of them flagged (9.35%). The features come from `marts.mart_provider_features`. The label comes with the Kaggle dataset and its origin is not documented.

## Results on held-out providers

Random 80/20 split, stratified by label. The test set has 101 flagged providers. All models use the 0.5 threshold.

| Model | AUC | Average precision | Recall | Precision | F1 |
|---|---:|---:|---:|---:|---:|
| **Logistic regression (balanced)** | 0.9573 | 0.7542 | 0.9010 | 0.4044 | 0.5583 |
| Logistic regression (SMOTE) | 0.9570 | 0.7576 | 0.9010 | 0.4027 | 0.5566 |
| Random forest | 0.9539 | 0.7476 | 0.8218 | 0.4798 | 0.6058 |
| XGBoost | 0.9404 | 0.7122 | 0.6535 | 0.5690 | 0.6083 |

Source: [`model_comparison.csv`](model_comparison.csv), written by the [training notebook](../notebooks/01_fraud_detection_models.ipynb). Random forest figures can move with the scikit-learn version.

**Chosen model: logistic regression (balanced).** A missed provider is assumed to cost more than an extra review, so recall matters most. It sends 225 providers for review and 91 are flagged. Scored on all providers by models that never saw them, it sends 1,060 for review and finds 434 of the 506, a recall of 85.8%.

## Choosing the threshold

XGBoost reaches an AUC of 1.0 on its own training data, so it overfits, and unseen flagged providers get low scores. Comparing models at 0.5 therefore compares thresholds as much as models. The tuned thresholds below aim for 90% recall, using cross-validation inside the training set.

| Model | Threshold | Sent for review | Flagged found | Recall | Precision |
|---|---:|---:|---:|---:|---:|
| XGBoost, default | 0.5 | 116 | 66 | 65.3% | 56.9% |
| XGBoost, tuned | 0.022 | 313 | 94 | 93.1% | 30.0% |
| Logistic regression, default | 0.5 | 225 | 91 | 90.1% | 40.4% |
| Logistic regression, tuned | 0.402 | 264 | 92 | 91.1% | 34.8% |
| XGBoost, same workload as default logistic regression | 0.082 | 225 | 84 | 83.2% | 37.3% |

Source: [`threshold_analysis.csv`](threshold_analysis.csv), written by `ml/scripts/audit_targeting.py`.

## Results on later claims

Trained on the first half of 2009 and tested on new providers in the second half, AUC is 0.922, recall 78.4% and precision 42.3%. See [time-ordered validation](../../analysis/04_time_ordered_validation.ipynb).

## What drives the score

Total reimbursed is by far the strongest input to XGBoost (mean SHAP value 2.572). Claims per patient is next (0.654). See [`shap_importance.csv`](shap_importance.csv) and the [plot](shap_global_importance.png).

Removing the two patient risk features does not hurt XGBoost: AUC is 0.9431 without them and 0.9404 with them. The patient risk score describes patients and does not help find flagged providers.

## Saved models

| File | Model |
|---|---|
| [`lr_balanced_fraud_detector_v1.joblib`](../models/lr_balanced_fraud_detector_v1.joblib) | Logistic regression with its scaler. Used for the review queue |
| [`xgb_fraud_detector_v1.joblib`](../models/xgb_fraud_detector_v1.joblib) | XGBoost, kept for comparison |

## Limitations

1. The label is not proof of fraud, and the model may be learning whatever rule created it.
2. Total billing dominates. If the label was partly based on billing, the scores are partly circular.
3. It works at provider level and cannot point to a claim or a physician.
4. It was tested on one dataset covering about a year. It has not been tested on real audit outcomes.
