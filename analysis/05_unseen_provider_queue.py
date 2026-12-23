# %% [markdown]
# # 5. Which unlabelled providers should be reviewed first?
#
# **Question:** the dataset has a second group of providers with no label at all. Nobody has said
# which are suspicious. Which 50 would we open first?
#
# This is the real output of the project. Ranking providers that are already flagged only confirms
# what is known.
#
# **Ranking:** saved model score x total reimbursed, so a high score on a tiny provider does not
# crowd out a large one.

# %%
import numpy as np
import pandas as pd
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import train_test_split

from _common import QUARTILES, save_metrics, save_table
from _scoring import score_saved, test_queue

train, test, artifact = test_queue()
print(f"{len(test):,} unlabelled providers, ${test.total_reimbursed.sum():,.0f} reimbursed")

# %% [markdown]
# ## Is the model allowed to score them?
#
# The saved model has to reproduce the test score recorded when it was trained, and the new
# providers should look like the ones it learned from.

# %%
columns = artifact["feature_cols"]
features = train[columns].astype(float)
_, held_out = train_test_split(features.fillna(features.median()), test_size=0.2, stratify=train.label,
                               random_state=artifact["random_seed"])
saved_auc = roc_auc_score(train.label.loc[held_out.index], score_saved(artifact, held_out))
print(f"AUC now {saved_auc:.4f}, recorded at training {artifact['metrics']['auc_roc']:.4f}")
assert abs(saved_auc - artifact["metrics"]["auc_roc"]) < 0.001

shift = pd.DataFrame({"labelled_median": features.median(), "unlabelled_median": test[columns].astype(float).median()})
shift["difference_in_sd"] = (test[columns].astype(float).mean() - features.mean()) / features.std()
largest_shift = shift.difference_in_sd.abs().max()
print(shift.loc[shift.difference_in_sd.abs().sort_values(ascending=False).index].head(5).round(3).to_string())

# %% [markdown]
# The patient-risk features sit lower for the unlabelled providers. Those features rank patients
# within their own group, and unlabelled patients have fewer claims each. To see whether this
# matters, the check below moves every shifted feature back to the labelled average and spread,
# then rebuilds the top 50.

# %%
aligned = test[columns].astype(float).fillna(features.median())
for name in shift.index[shift.difference_in_sd.abs() > 0.2]:
    aligned[name] = (aligned[name] - aligned[name].mean()) / aligned[name].std() * features[name].std() + features[name].mean()
realigned = pd.Series(score_saved(artifact, aligned), index=test.index) * test.total_reimbursed
overlap_after_alignment = len(set(realigned.nlargest(50).index) & set(test.head(50).index))
print(f"{overlap_after_alignment} of the 50 providers stay in the queue after removing the shift.")

# %% [markdown]
# ## From score to probability
#
# The model gives flagged providers extra weight in training, so its raw score overstates the
# chance of a flag. `flag_probability` corrects this using the labelled providers' out-of-fold
# scores. The check below compares predicted and actual flags in ten groups.

# %%
bins = pd.qcut(train.flag_probability.rank(method="first"), 10, labels=False)
calibration = train.groupby(bins).agg(predicted=("flag_probability", "sum"), actual=("label", "sum")).round(0).astype(int)
print(calibration.T.to_string())
print(f"Average raw score {train.lr_oof_score.mean():.1%}, average probability {train.flag_probability.mean():.1%}, "
      f"actual flagged rate {train.label.mean():.1%}")

# %% [markdown]
# ## Would this ranking have worked on labelled providers?

# %%
ranked = train.sort_values("priority_usd", ascending=False)
backtest = {}
for size in (25, 50, 100, 200):
    top = ranked.head(size)
    backtest[str(size)] = {
        "flagged": int(top.label.sum()), "precision": top.label.mean(),
        "flagged_usd": top.total_reimbursed[top.label == 1].sum(), "expected_flagged_usd": top.expected_flagged_usd.sum(),
        "share_of_flagged_usd": top.total_reimbursed[top.label == 1].sum() / train.total_reimbursed[train.label == 1].sum(),
    }
print(pd.DataFrame(backtest).T.round(3).to_string())

# %% [markdown]
# ## The queue

# %%
edges = train.total_reimbursed.quantile([0.25, 0.5, 0.75]).to_numpy()
top = test.head(50).reset_index()
queue = pd.DataFrame({
    "review_rank": range(1, 51), "provider_id": top.provider_id, "model_score": top.model_score.round(4),
    "flag_probability": top.flag_probability.round(4), "total_reimbursed_usd": top.total_reimbursed.astype(int),
    "priority_usd": top.priority_usd.round(0).astype(int),
    "expected_flagged_usd": top.expected_flagged_usd.round(0).astype(int),
    "billing_quartile": [QUARTILES[i] for i in np.searchsorted(edges, top.total_reimbursed)],
    "total_claims": top.total_claims.astype(int), "unique_patients": top.unique_patients.astype(int),
    "inpatient_share": top.inpatient_ratio.round(4), "busiest_day_claims": top.peak_daily_claims.astype(int),
    "nine_plus_diagnosis_share": (top.claims_with_9plus_diagnoses / top.total_claims).round(4),
})
save_table(queue, "investigation_queue_test_providers.csv")
print(queue.head(10)[["review_rank", "provider_id", "model_score", "flag_probability", "total_reimbursed_usd",
                      "total_claims", "busiest_day_claims"]].to_string(index=False))

# %%
by_billing = set(test.nlargest(50, "total_reimbursed").index)
summary = {
    "unlabelled_providers": len(test), "unlabelled_reimbursed_usd": test.total_reimbursed.sum(),
    "score_at_or_above_half": int((test.model_score >= 0.5).sum()),
    "expected_flagged_providers": test.flag_probability.sum(),
    "queue_size": len(queue), "queue_share_of_providers": len(queue) / len(test),
    "queue_reimbursed_usd": queue.total_reimbursed_usd.sum(),
    "queue_share_of_reimbursed": queue.total_reimbursed_usd.sum() / test.total_reimbursed.sum(),
    "queue_expected_flagged_providers": top.flag_probability.sum(),
    "queue_expected_flagged_usd": top.expected_flagged_usd.sum(),
    "queue_overlap_with_top50_by_billing": len(by_billing & set(queue.provider_id)),
    "busiest_day_above_10": int((queue.busiest_day_claims > 10).sum()),
    "saved_model_auc_reproduced": saved_auc, "largest_feature_shift_sd": largest_shift,
    "queue_overlap_after_removing_shift": overlap_after_alignment,
    "backtest_on_labelled_providers": backtest,
}
save_metrics("05_unseen_provider_queue", summary)
print(f"The 50 providers received ${summary['queue_reimbursed_usd']:,.0f}, {summary['queue_share_of_reimbursed']:.1%} of what "
      f"unlabelled providers were paid. About {summary['queue_expected_flagged_providers']:.0f} would be expected to carry a flag.")
print(f"{summary['queue_overlap_with_top50_by_billing']} of them would also be picked by sorting on dollars alone.")

# %% [markdown]
# ## Limits
#
# - These providers have no labels, so the queue cannot be graded. The back-test above is the
#   closest evidence.
# - A place in the queue is a reason to look, not an accusation.
# - The expected figures assume that these providers were flagged by the same process.
