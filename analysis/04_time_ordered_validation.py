# %% [markdown]
# # 4. Does the model still work later in time?
#
# **Question:** the model was tested on a random split of providers, using the whole year. An
# insurer would train on the past and score the future. Does performance hold up?
#
# Features are rebuilt for each half of 2009 by the same dbt logic. Three tests, from easy to hard:
#
# | Test | Train on | Test on |
# |---|---|---|
# | Same period, new providers | January to June | January to June, other providers |
# | Later period, same providers | January to June | July to December, all providers |
# | Later period, new providers | January to June | July to December, other providers |
#
# The second test is flattering, because the model has already seen those providers' labels. The
# third is the honest one.

# %%
import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, precision_score, recall_score, roc_auc_score
from sklearn.model_selection import StratifiedKFold

from _common import SEED, percentile_interval, query, save_metrics
from _scoring import load_saved_model, new_model, train_features

columns = load_saved_model()["feature_cols"]
samples = query("select * from marts.mart_provider_scoring_features where sample_name <> 'test' order by provider_id")
first, second = (samples[samples.sample_name == s].set_index("provider_id") for s in ("train_h1", "train_h2"))
full = train_features()
in_both = first.index.intersection(second.index)
print(f"Providers with claims: first half {len(first):,}, second half {len(second):,}, both {len(in_both):,}")
first, second = first.loc[in_both], second.loc[in_both]
labels = first.label.astype(int)
print(f"Using the {len(in_both):,} providers in both halves, {labels.sum()} of them flagged.")

# %%
def fit_and_score(train, y, *tests):
    medians = train[columns].astype(float).median()
    model = new_model().fit(train[columns].astype(float).fillna(medians), y)
    return [model.predict_proba(t[columns].astype(float).fillna(medians))[:, 1] for t in tests]


def held_out_scores(train, tests, y):
    """Five folds of providers: each provider is scored by a model that never saw it."""
    scores = [pd.Series(0.0, index=y.index) for _ in tests]
    for tr, te in StratifiedKFold(5, shuffle=True, random_state=SEED).split(train, y):
        for result, part in zip(scores, fit_and_score(train.iloc[tr], y.iloc[tr], *(t.iloc[te] for t in tests))):
            result.iloc[te] = part
    return scores


same_period, later_new = held_out_scores(first, [first, second], labels)
later_same = pd.Series(fit_and_score(first, labels, second)[0], index=labels.index)
full_year = held_out_scores(full.loc[in_both], [full.loc[in_both]], labels)[0]

# %%
rng = np.random.default_rng(SEED)
resamples = [rng.integers(0, len(labels), len(labels)) for _ in range(1000)]
y = labels.to_numpy()


def evaluate(score):
    score = score.to_numpy()
    hit = score >= 0.5
    aucs = [roc_auc_score(y[r], score[r]) for r in resamples]
    return {
        "auc": roc_auc_score(y, score), "auc_ci": percentile_interval(aucs),
        "average_precision": average_precision_score(y, score), "recall": recall_score(y, hit),
        "precision": precision_score(y, hit), "review_queue": int(hit.sum()),
    }, np.array(aucs)


names = {
    "full_year_new_providers": full_year, "same_period_new_providers": same_period,
    "later_period_same_providers": later_same, "later_period_new_providers": later_new,
}
results, draws = {}, {}
for name, score in names.items():
    results[name], draws[name] = evaluate(score)
print(pd.DataFrame(results).T.map(lambda v: tuple(round(float(x), 4) for x in v) if isinstance(v, tuple)
                                  else round(v, 4)).to_string())

# %%
honest, baseline = results["later_period_new_providers"], results["full_year_new_providers"]
drop = {
    "auc_drop_vs_full_year": baseline["auc"] - honest["auc"],
    "auc_drop_ci": percentile_interval(draws["full_year_new_providers"] - draws["later_period_new_providers"]),
    "recall_drop_vs_full_year": baseline["recall"] - honest["recall"],
}
print(f"Full year, new providers: AUC {baseline['auc']:.3f}, recall {baseline['recall']:.1%}, precision {baseline['precision']:.1%}")
print(f"Later period, new providers: AUC {honest['auc']:.3f}, recall {honest['recall']:.1%}, precision {honest['precision']:.1%}")
print(f"AUC drop {drop['auc_drop_vs_full_year']:.3f} (95% interval {drop['auc_drop_ci'][0]:.3f} to {drop['auc_drop_ci'][1]:.3f}), "
      f"recall drop {drop['recall_drop_vs_full_year'] * 100:.1f} points")

# %%
save_metrics("04_time_ordered_validation", {
    "providers_in_both_halves": len(in_both), "flagged_in_both_halves": int(labels.sum()),
    "results": results, "change": drop,
})

# %% [markdown]
# ## Limits
#
# - The label has no date. It may have been set using the whole year, so this tests whether billing
#   patterns are stable, not whether the model predicts a future investigation.
# - Half a year of claims gives noisier features than a full year. Part of any drop comes from that.
# - Providers with claims in only one half are left out.
