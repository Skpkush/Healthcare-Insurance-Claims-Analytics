# %% [markdown]
# # 3. Claims after death, and data quality
#
# **Question:** are providers billing for patients who had already died? This is a classic fraud
# check. The answer is reported as counts, because a percentage hides how small the numbers are.

# %%
import pandas as pd

from _common import query, save_metrics

GROUPS = {1: "flagged", 0: "not_flagged"}
death = query("""
    select p.label, count(*) as claims,
           count(*) filter (where b.death_date is not null) as claims_for_patients_who_died,
           count(distinct c.beneficiary_id) filter (where b.death_date is not null) as patients_who_died,
           count(*) filter (where c.claim_start_date > b.death_date) as start_after_death,
           count(*) filter (where c.claim_end_date > b.death_date) as end_after_death,
           count(*) filter (where c.claim_start_date = b.death_date) as start_on_death_date
    from marts.fct_claims c
    join marts.dim_beneficiary b using (beneficiary_id)
    join marts.mart_provider_features p using (provider_id)
    group by 1 order by 1 desc
""").set_index("label").rename(GROUPS).astype(int)
print(death.T.to_string())

# %%
dates = query("""
    select count(*) as deaths, count(*) filter (where extract(day from death_date) = 1) as on_first_of_month,
           min(death_date)::text as first_death, max(death_date)::text as last_death
    from marts.dim_beneficiary where death_date is not null
""").iloc[0]
after = int(death.start_after_death.sum())
print(f"{after} of {death.claims_for_patients_who_died.sum():,} claims for patients who died start after the recorded date.")
print(f"{int(dates.on_first_of_month):,} of {int(dates.deaths):,} death dates are the first day of a month, so the data "
      "records the month of death, not the day.")

# %% [markdown]
# **Reading:** a zero here does not show that no one bills for dead patients. No claim appears even
# later in the month of death, although death dates are rounded to the first. The
# publisher may have removed such claims, so this dataset cannot answer the question either way.
#
# ## Other checks
#
# Counts by provider label. A repeated claim has the same patient, provider, type, dates, positive
# amount, attending physician and number of diagnoses as another claim.

# %%
quality = query("""
    with claims as (
        select c.*, p.label,
               count(*) over (partition by beneficiary_id, provider_id, claim_type, claim_start_date, claim_end_date,
                              reimbursed_usd, attending_physician_id, diagnosis_count) as copies
        from marts.fct_claims c join marts.mart_provider_features p using (provider_id)
    )
    select label, count(*) as claims,
           count(*) filter (where attending_physician_id is null) as no_attending_physician,
           count(*) filter (where diagnosis_count = 0) as no_diagnosis,
           count(*) filter (where reimbursed_usd = 0) as zero_reimbursed,
           count(*) filter (where claim_start_date < date '2009-01-01') as started_before_2009,
           count(*) filter (where copies > 1 and reimbursed_usd > 0) as repeated_claims
    from claims group by 1 order by 1 desc
""").set_index("label").rename(GROUPS).astype(int)
table = quality.T.astype(object)
for group in GROUPS.values():
    table[group] = [f"{n:,}" if k == "claims" else f"{n:,} ({n / quality.loc[group, 'claims']:.2%})"
                    for k, n in quality.loc[group].items()]
print(table.to_string())

# %%
save_metrics("03_data_quality", {
    "claims_after_death": death.to_dict("index"), "claims_after_death_total": after,
    "death_dates": {"deaths": int(dates.deaths), "on_first_of_month": int(dates.on_first_of_month)},
    "other_checks": quality.to_dict("index"),
})
