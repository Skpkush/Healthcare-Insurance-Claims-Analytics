# %% [markdown]
# # 7. How much does the patient risk score depend on its weights?
#
# **Question:** the score mixes five inputs with fixed weights. If those weights were slightly
# different, how many patients would move to another tier?
#
# The weights are judgement calls. No source is cited for them, so this test matters.
#
# Each weight is moved up and down by 10% of its value. The other weights are rescaled so that
# they still add up to one.

# %%
import numpy as np
import pandas as pd

from _common import query, save_metrics

WEIGHTS = {"age": 0.35, "chronic": 0.25, "frequency": 0.20, "amount": 0.15, "renal": 0.05}   # dbt_project.yml
LOW_MAX, MEDIUM_MAX = 0.33, 0.66                                                             # dbt_project.yml
patients = query("select * from marts.mart_patient_risk order by beneficiary_id")


def percent_rank(values):
    return (values.rank(method="min") - 1) / (len(values) - 1)


inputs = pd.DataFrame({
    "age": percent_rank(patients.age_years), "chronic": percent_rank(patients.chronic_count),
    "frequency": percent_rank(patients.claim_count), "amount": percent_rank(patients.total_reimbursed_usd),
    "renal": patients.has_renal_disease.astype(float),
})


def tier(weights):
    score = sum(inputs[name] * weight for name, weight in weights.items())
    score = np.floor(score * 10_000 + 0.5 + 1e-7) / 10_000   # Postgres rounds halves up
    return np.select([score <= LOW_MAX + 1e-9, score <= MEDIUM_MAX + 1e-9], ["Low", "Medium"], "High")


base = tier(WEIGHTS)
assert (base == patients.risk_tier).all(), "the score here must match marts.mart_patient_risk"
print(patients.risk_tier.value_counts().to_string())

# %%
rows = []
for name, weight in WEIGHTS.items():
    for change in (-0.10, 0.10):
        moved = weight * (1 + change)
        others = (1 - moved) / (1 - weight)
        new = tier({k: moved if k == name else w * others for k, w in WEIGHTS.items()})
        rows.append({"weight": name, "change": f"{change:+.0%}", "patients_changed": int((new != base).sum()),
                     "share_changed": (new != base).mean(), "high_tier_patients": int((new == "High").sum())})
result = pd.DataFrame(rows)
print(result.round(4).to_string(index=False))

# %%
worst = result.loc[result.patients_changed.idxmax()]
high = int((base == "High").sum())
print(f"Largest effect: {worst.weight} {worst.change} moves {worst.patients_changed:,} of {len(patients):,} patients "
      f"({worst.share_changed:.1%}) to another tier.")
print(f"The High tier has {high:,} patients and ranges from {result.high_tier_patients.min():,} to {result.high_tier_patients.max():,}.")
print("The weights are judgement calls. No source supports them, so treat patients near a cut-off as borderline.")

# %%
save_metrics("07_risk_score_sensitivity", {
    "patients": len(patients), "high_tier_patients": high,
    "high_tier_range": [int(result.high_tier_patients.min()), int(result.high_tier_patients.max())],
    "scenarios": {f"{r.weight} {r.change}": {"patients_changed": r.patients_changed, "share_changed": r.share_changed}
                  for r in result.itertuples()},
    "largest_change": {"scenario": f"{worst.weight} {worst.change}", "patients_changed": worst.patients_changed,
                       "share_changed": worst.share_changed},
})
