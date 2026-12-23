# %% [markdown]
# # 6. When does an audit pay for itself?
#
# **Question:** if we audit the top of the unlabelled queue, does the money recovered cover the
# cost?
#
# The dataset has no audit costs and no recoveries. Every input below marked ASSUMPTION is a
# placeholder to replace with the insurer's own figure. The useful output is the break-even
# recovery rate, which shows how wrong an assumption can be before the answer changes.

# %%
import matplotlib.pyplot as plt
import pandas as pd

from _common import INK, OTHER, save_figure, save_metrics, save_table
from _scoring import test_queue

COST_PER_AUDIT_USD = 5_000                       # ASSUMPTION: placeholder, no source
COST_SENSITIVITY_USD = (2_500, 5_000, 10_000, 25_000)   # ASSUMPTION: range around the placeholder
RECOVERY_RATES = (0.05, 0.10, 0.20)              # ASSUMPTION: share of a flagged provider's payments recovered
QUEUE_SIZES = (25, 50, 100, 200)

_, test, _ = test_queue()

# %% [markdown]
# Money recovered = recovery rate x expected payments to providers that would carry the flag.
# Providers that would not carry it are assumed to return nothing but still cost a full audit.

# %%
rows = []
for size in QUEUE_SIZES:
    exposed = test.head(size).expected_flagged_usd.sum()
    for cost in COST_SENSITIVITY_USD:
        for rate in RECOVERY_RATES:
            rows.append({
                "queue_size": size, "cost_per_audit_usd": cost, "recovery_rate": rate,
                "expected_flagged_usd": round(exposed), "audit_cost_usd": size * cost,
                "recovered_usd": round(exposed * rate), "net_usd": round(exposed * rate - size * cost),
                "return_per_dollar": round(exposed * rate / (size * cost), 2),
                "break_even_recovery_rate": round(size * cost / exposed, 4),
            })
roi = pd.DataFrame(rows)
save_table(roi, "audit_roi_sensitivity.csv")
base = roi[roi.cost_per_audit_usd == COST_PER_AUDIT_USD]
print(f"Net result at ${COST_PER_AUDIT_USD:,} per audit (USD)")
print(base.pivot(index="queue_size", columns="recovery_rate", values="net_usd").map("{:,.0f}".format).to_string())
print("\nRecovery rate needed to break even, by cost per audit")
print(roi.drop_duplicates(["queue_size", "cost_per_audit_usd"]).pivot(
    index="queue_size", columns="cost_per_audit_usd", values="break_even_recovery_rate").map("{:.2%}".format).to_string())

# %% [markdown]
# ## Is a longer queue worth it?
#
# The average hides the last audits in the list. This looks only at the providers added at each
# step, using the lowest recovery rate.

# %%
low_rate, previous, marginal = RECOVERY_RATES[0], 0, {}
for size in QUEUE_SIZES:
    added = test.iloc[previous:size]
    gain = added.expected_flagged_usd.sum() * low_rate - len(added) * COST_PER_AUDIT_USD
    marginal[f"{previous + 1}-{size}"] = {
        "expected_flagged_usd_per_audit": added.expected_flagged_usd.mean(), "net_usd": gain,
        "break_even_recovery_rate": COST_PER_AUDIT_USD * len(added) / added.expected_flagged_usd.sum(),
    }
    previous = size
print(pd.DataFrame(marginal).T.round(4).to_string())

# %%
figure, axis = plt.subplots(figsize=(7, 3.4))
bars = [m["net_usd"] / 1e3 for m in marginal.values()]
axis.bar(marginal.keys(), bars, color=OTHER, width=0.55)
axis.axhline(0, color=INK, lw=1)
for x, value in enumerate(bars):
    axis.annotate(f"{'-' if value < 0 else ''}${abs(value):,.0f}K", (x, value), xytext=(0, 4 if value >= 0 else -13),
                  textcoords="offset points", ha="center", fontsize=9)
axis.margins(y=0.15)
axis.set(title=f"Net gain by block ({low_rate:.0%} recovery, ${COST_PER_AUDIT_USD:,} per audit)",
         xlabel="Position in the queue", ylabel="Net gain (USD thousand)")
save_figure(figure, "audit_net_gain_by_block.png")
plt.show()

# %%
save_metrics("06_audit_roi", {
    "assumptions": {"cost_per_audit_usd": COST_PER_AUDIT_USD, "recovery_rates": RECOVERY_RATES,
                    "status": "placeholders, not from the dataset or a cited source"},
    "net_usd_at_default_cost": {str(size): {f"{r.recovery_rate:.0%}": r.net_usd for r in part.itertuples()}
                                for size, part in base.groupby("queue_size")},
    "break_even_recovery_rate": {str(size): {str(r.cost_per_audit_usd): r.break_even_recovery_rate for r in
                                             part.drop_duplicates("cost_per_audit_usd").itertuples()}
                                 for size, part in roi.groupby("queue_size")},
    "marginal_at_5_percent_recovery": marginal,
})

# %% [markdown]
# ## Limits
#
# - Recovery is applied to everything a provider was paid. Real recoveries are often limited to the
#   claims that are proven wrong.
# - Legal cost, appeals and the time value of money are left out, so real returns would be lower.
# - The claims are a sample, so the dollar amounts are not a provider's full billing.
