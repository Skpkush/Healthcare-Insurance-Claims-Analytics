# %% [markdown]
# # 1. The headline, with its uncertainty
#
# **Question:** where are the flagged providers, and how sure can we be?
#
# The project used to lead with "top-quartile providers are 226x more likely to be flagged". The
# arithmetic was right, but the bottom quartile has almost no flagged providers, so the ratio moves
# a lot when a single provider changes. This analysis shows that and replaces the headline.

# %%
import numpy as np
import matplotlib.pyplot as plt
import pandas as pd
from scipy.stats import chi2_contingency

from _common import (FLAGGED, QUARTILES, SEED, percentile_interval, query, save_figure,
                     save_metrics, share)

providers = query("""
    select provider_id, label, billing_quartile, risk_flag, peak_daily_claims, total_claims,
           claims_with_9plus_diagnoses, total_reimbursed
    from marts.mart_provider_features order by provider_id
""")
flagged = providers[providers.label == 1]
totals = {
    "providers": len(providers), "flagged_providers": len(flagged),
    "claims": int(providers.total_claims.sum()), "reimbursed_usd": providers.total_reimbursed.sum(),
    "flagged_reimbursed_usd": flagged.total_reimbursed.sum(),
    "flagged_reimbursed_share": flagged.total_reimbursed.sum() / providers.total_reimbursed.sum(),
}
# The reconciliation figures in CLAUDE.md. Stop if any of them moves.
assert (totals["providers"], totals["flagged_providers"], totals["claims"]) == (5410, 506, 558211)
assert (totals["reimbursed_usd"], totals["flagged_reimbursed_usd"]) == (556543140, 295681120)

# %% [markdown]
# ## Flagged rate by billing quartile
#
# A Wilson interval gives a range for the true rate. Unlike a plain percentage plus or minus an
# error, it stays sensible when there are only a few flagged providers.

# %%
by_quartile = providers.groupby("billing_quartile").label.agg(["sum", "size"]).loc[QUARTILES]
rates = pd.DataFrame([share(r["sum"], r["size"]) for _, r in by_quartile.iterrows()], index=QUARTILES)
chi2 = chi2_contingency(pd.crosstab(providers.billing_quartile, providers.label))
print(rates.round(4).to_string())
print(f"\nChi-square {chi2.statistic:,.0f} with {chi2.dof} degrees of freedom, p = {chi2.pvalue:.1e}")
print(f"Smallest expected count: {chi2.expected_freq.min():.0f} (the test needs at least 5)")

# %%
figure, axis = plt.subplots(figsize=(7, 3.6))
axis.bar(QUARTILES, rates.share * 100, color=FLAGGED, width=0.55)
axis.errorbar(QUARTILES, rates.share * 100, fmt="none", ecolor="#1F2933", capsize=5, lw=1.4,
              yerr=[(rates.share - rates.ci_low) * 100, (rates.ci_high - rates.share) * 100])
for x, row in enumerate(rates.itertuples()):
    axis.text(x, row.ci_high * 100 + 1, f"{row.share:.1%}\n{row.count} of {row.n:,}", ha="center", fontsize=9)
axis.set(title="Flagged rate by billing quartile, with 95% intervals", ylabel="Flagged providers (%)", ylim=(0, 45))
save_figure(figure, "flagged_rate_by_quartile.png")
plt.show()

# %% [markdown]
# ## Why the old ratio is unstable
#
# The ratio divides the top-quartile rate by the bottom-quartile rate. (The old figure also divided
# percentages that were already rounded, which is why the actual ratio below differs from it.) Below, only the number of
# flagged providers in the bottom quartile changes, by one in each direction.

# %%
q1, q4 = rates.loc[QUARTILES[0]], rates.loc[QUARTILES[3]]
ratios = {str(k): q4.share / (k / q1.n) for k in (1, 2, 3)}
assert int(q1["count"]) == 2
low, high = q4.ci_low / q1.ci_high, q4.ci_high / q1.ci_low
for count, ratio in ratios.items():
    print(f"{count} flagged provider(s) in Q1 -> ratio {ratio:,.0f}x" + ("   (actual)" if count == "2" else ""))
print(f"Using the ends of the two intervals, the ratio could be anywhere from {low:,.0f}x to {high:,.0f}x.")

# %% [markdown]
# ## The replacement headline
#
# Share of all flagged providers that sit in the top billing quartile. It uses every flagged
# provider, so one provider more or less hardly moves it.

# %%
headline = share(q4["count"], len(flagged))
one_less = (q4["count"] - 1) / len(flagged)
print(f"{headline['count']} of {headline['n']} flagged providers ({headline['share']:.1%}) are in the top billing "
      f"quartile. 95% interval {headline['ci_low']:.1%} to {headline['ci_high']:.1%}.")
print(f"With one provider fewer it would be {one_less:.1%}.")

# %% [markdown]
# ## Claims with nine or more diagnosis codes
#
# Claims from the same provider are not independent, so the bootstrap resamples whole providers,
# not single claims.

# %%
rng = np.random.default_rng(SEED)


def bootstrap_rate(frame, draws=10_000):
    many, claims = (frame[c].to_numpy(float) for c in ("claims_with_9plus_diagnoses", "total_claims"))
    rates = []
    for _ in range(draws // 500):
        rows = rng.integers(0, len(frame), size=(500, len(frame)))
        rates.append(many[rows].sum(axis=1) / claims[rows].sum(axis=1))
    return np.concatenate(rates)


groups = {"flagged": flagged, "not_flagged": providers[providers.label == 0]}
observed = {k: g.claims_with_9plus_diagnoses.sum() / g.total_claims.sum() for k, g in groups.items()}
draws = {k: bootstrap_rate(g) for k, g in groups.items()}
gap, ratio = draws["flagged"] - draws["not_flagged"], draws["flagged"] / draws["not_flagged"]
diagnosis = {
    "flagged_share": observed["flagged"], "not_flagged_share": observed["not_flagged"],
    "gap": observed["flagged"] - observed["not_flagged"], "gap_ci": percentile_interval(gap),
    "ratio": observed["flagged"] / observed["not_flagged"], "ratio_ci": percentile_interval(ratio),
}
print(f"Flagged {diagnosis['flagged_share']:.2%}, not flagged {diagnosis['not_flagged_share']:.2%}")
print(f"Gap {diagnosis['gap'] * 100:.2f} points, 95% interval "
      f"{diagnosis['gap_ci'][0] * 100:.2f} to {diagnosis['gap_ci'][1] * 100:.2f}")
print(f"Ratio {diagnosis['ratio']:.2f}x, 95% interval {diagnosis['ratio_ci'][0]:.2f}x to {diagnosis['ratio_ci'][1]:.2f}x")

# %% [markdown]
# ## Busiest day and the Risk Flag
#
# Two groups the Power BI report uses. The Risk Flag is a dbt rule that does not read the
# provider's own label, so the label can be compared with it.

# %%
busiest_day = share(providers.label[providers.peak_daily_claims > 10].sum(), (providers.peak_daily_claims > 10).sum())
by_flag = providers.groupby("risk_flag").label.agg(["sum", "size"]).loc[["Critical", "High", "Review", "Watch", "Normal"]]
risk_flags = {flag: share(r["sum"], r["size"]) for flag, r in by_flag.iterrows()}
print(f"{busiest_day['count']} of {busiest_day['n']} providers with more than 10 claims in one day are flagged")
print(pd.DataFrame(risk_flags).T.round(4).to_string())

# %%
save_metrics("01_headline", {
    "totals": totals, "flagged_rate_by_quartile": rates.to_dict("index"),
    "chi_square": {"statistic": chi2.statistic, "dof": chi2.dof, "p_below": 0.0001 if chi2.pvalue < 0.0001 else chi2.pvalue},
    "old_ratio_by_q1_flagged_count": ratios, "old_ratio_range": [low, high],
    "flagged_in_top_quartile": headline, "nine_plus_diagnoses": diagnosis,
    "busiest_day_above_10": busiest_day, "risk_flags": risk_flags,
})

# %% [markdown]
# ## Limits
#
# - The label came with the dataset. Its origin is unknown and it is not proof of fraud.
# - If billing volume was used to create the label, this concentration is partly built in.
