# %% [markdown]
# # 2. Do flagged providers share physicians?
#
# **Question:** are flagged providers linked through the same attending physicians more than
# chance would explain?
#
# **Why an insurer would care:** if they are, one physician can lead an investigator from a known
# case to the next one. If they are not, the link is not worth audit time.
#
# Providers and attending physicians form a two-sided network. Two providers are linked when at
# least one physician has claims at both.

# %%
import matplotlib.pyplot as plt
import networkx as nx
import numpy as np
import pandas as pd

from _common import (FLAGGED, OTHER, SEED, percentile_interval, query, save_figure, save_metrics,
                     save_table, share)

pairs = query("""
    select provider_id, attending_physician_id as physician_id, count(*) as claims
    from marts.fct_claims where attending_physician_id is not null
    group by 1, 2 order by 1, 2
""")
providers = query("""
    select provider_id, label, total_claims, total_reimbursed, distinct_attending_physicians as physicians
    from marts.mart_provider_features order by provider_id
""").set_index("provider_id")
pairs["label"] = pairs.provider_id.map(providers.label)
by_physician = pairs.groupby("physician_id")
pairs["providers_of_physician"] = by_physician.provider_id.transform("size")
# Flagged providers this physician works with, not counting the provider on this row.
pairs["other_flagged"] = by_physician.label.transform("sum") - pairs.label
shared = pairs[pairs.providers_of_physician > 1]
linked = pairs[pairs.other_flagged > 0]
print(f"{pairs.physician_id.nunique():,} attending physicians, {shared.physician_id.nunique():,} with claims at two or more providers")

# %% [markdown]
# ## Raw comparison
#
# "Linked" means the physician also has claims at another provider that is flagged.

# %%
providers["linked_physicians"] = linked.groupby("provider_id").size()
providers["linked_claims"] = linked.groupby("provider_id").claims.sum()
providers = providers.fillna({"linked_physicians": 0, "linked_claims": 0})
providers["linked_claim_share"] = providers.linked_claims / providers.total_claims
rng = np.random.default_rng(SEED)
raw = {}
for name, value in (("flagged", 1), ("not_flagged", 0)):
    group = providers[providers.label == value]
    rows = rng.integers(0, len(group), size=(4000, len(group)))
    raw[name] = {
        "any_link": share((group.linked_physicians > 0).sum(), len(group)),
        "mean_linked_physicians": group.linked_physicians.mean(),
        "mean_linked_physicians_ci": percentile_interval(group.linked_physicians.to_numpy()[rows].mean(axis=1)),
        "mean_linked_claim_share": group.linked_claim_share.mean(),
        "mean_linked_claim_share_ci": percentile_interval(group.linked_claim_share.to_numpy()[rows].mean(axis=1)),
        "mean_physicians": group.physicians.mean(),
    }
print(pd.DataFrame({k: {
    "providers with any link": f"{v['any_link']['share']:.1%} ({v['any_link']['ci_low']:.1%} to {v['any_link']['ci_high']:.1%})",
    "linked physicians, mean": f"{v['mean_linked_physicians']:.2f} ({v['mean_linked_physicians_ci'][0]:.2f} to {v['mean_linked_physicians_ci'][1]:.2f})",
    "claims through them, mean share": f"{v['mean_linked_claim_share']:.1%} ({v['mean_linked_claim_share_ci'][0]:.1%} to {v['mean_linked_claim_share_ci'][1]:.1%})",
    "attending physicians, mean": f"{v['mean_physicians']:.1f}",
} for k, v in raw.items()}).to_string())

# %% [markdown]
# Flagged providers look more connected, but they also have far more physicians, and every extra
# physician is another chance of a link. The next step removes that advantage.
#
# ## Fair comparison: same size, shuffled labels
#
# Providers are sorted into 20 groups by their number of attending physicians. Labels are shuffled
# inside each group, so the shuffled flagged providers have the same size as the real ones. If
# physicians really connect flagged providers, the real count of flagged-to-flagged links should
# sit above the shuffled range.

# %%
both = shared[["provider_id", "physician_id"]].merge(shared[["provider_id", "physician_id"]], on="physician_id")
links = (both[both.provider_id_x < both.provider_id_y]
         .groupby(["provider_id_x", "provider_id_y"]).size().rename("shared_physicians").reset_index())
position = pd.Series(range(len(providers)), index=providers.index)
left, right = links.provider_id_x.map(position).to_numpy(), links.provider_id_y.map(position).to_numpy()
labels = providers.label.to_numpy()
links["flagged_ends"] = labels[left] + labels[right]


def shuffled_links(size_column, draws=2000):
    group = pd.qcut(providers[size_column].rank(method="first"), 20, labels=False).to_numpy()
    members = [np.where(group == g)[0] for g in range(20)]
    counts = []
    for _ in range(draws):
        shuffled = labels.copy()
        for rows in members:
            shuffled[rows] = rng.permutation(labels[rows])
        counts.append((shuffled[left] * shuffled[right]).sum())
    return np.array(counts)


observed = int((links.flagged_ends == 2).sum())
tests, chance = {}, {}
for name, column in (("matched_on_physicians", "physicians"), ("matched_on_claims", "total_claims")):
    chance[name] = shuffled_links(column)
    low, high = percentile_interval(chance[name])
    tests[name] = {
        "expected_links": chance[name].mean(), "range_low": low, "range_high": high,
        "p_value_one_sided": (1 + (chance[name] >= observed).sum()) / (1 + len(chance[name])),
    }
print(f"{len(links):,} provider pairs share a physician. {observed} pairs are flagged on both sides.")
print(pd.DataFrame(tests).T.round(3).to_string())

# %%
figure, axis = plt.subplots(figsize=(7, 3.4))
main = chance["matched_on_physicians"]
axis.hist(main, bins=np.arange(main.min(), main.max() + 4, 4), color=OTHER, edgecolor="white")
axis.axvline(observed, color=FLAGGED, lw=2.5)
axis.text(observed + 1.5, axis.get_ylim()[1] * 0.93, f"actual: {observed}", color="#1F2933")
axis.set(title="Links between flagged providers: actual against chance",
         xlabel="Flagged-to-flagged links after shuffling labels among same-size providers", ylabel="Shuffles")
save_figure(figure, "physician_links_vs_chance.png")
plt.show()

# %%
primary, second = tests["matched_on_physicians"], tests["matched_on_claims"]
inside = primary["range_low"] <= observed <= primary["range_high"]
print(f"Matched on physicians, chance gives {primary['range_low']:.0f} to {primary['range_high']:.0f} links and the "
      f"data has {observed}. " + ("That is inside the range, so sharing physicians is NOT evidence on its own."
                                  if inside else "That is outside the range."))
print(f"Matched on claims instead, the range is {second['range_low']:.0f} to {second['range_high']:.0f}. Flagged providers "
      "have more physicians than others with the same number of claims, so this comparison is less fair.")

# %% [markdown]
# ## Clusters of flagged providers
#
# These are starting points for a reviewer, not findings. Given the result above, clusters of this
# kind also appear by chance.

# %%
flagged_links = links[links.flagged_ends == 2]
graph = nx.from_pandas_edgelist(flagged_links, "provider_id_x", "provider_id_y", edge_attr="shared_physicians")
state = query("""
    select c.provider_id, b.state_name, count(*) as claims
    from marts.fct_claims c join marts.dim_beneficiary b using (beneficiary_id)
    group by 1, 2 order by provider_id, claims desc, state_name
""").drop_duplicates("provider_id").set_index("provider_id").state_name
clusters = []
for members in nx.connected_components(graph):
    members = sorted(members)
    clusters.append({
        "providers": len(members), "links": graph.subgraph(members).number_of_edges(),
        "strongest_link_physicians": max(d["shared_physicians"] for *_, d in graph.subgraph(members).edges(data=True)),
        "reimbursed_usd": int(providers.loc[members].total_reimbursed.sum()),
        "main_patient_states": ", ".join(state.loc[members].value_counts().sort_index().sort_values(
            ascending=False, kind="stable").index[:3]),
        "provider_ids": " ".join(members),
    })
clusters = pd.DataFrame(clusters).sort_values(
    ["providers", "reimbursed_usd"], ascending=False).reset_index(drop=True)
clusters.insert(0, "cluster", clusters.index + 1)
save_table(clusters.head(15), "physician_clusters.csv")
print(clusters.head(8).drop(columns="provider_ids").to_string(index=False))

# %% [markdown]
# ## Pairs that share many physicians
#
# One shared physician can be a coincidence. Many shared physicians suggest that two provider
# IDs may work as one group, so a reviewer who opens one should look at the other.

# %%
strong = links[links.shared_physicians >= 5]
strong_summary = {"pairs": len(strong), "largest_shared": int(links.shared_physicians.max())}
for ends, name in ((2, "both_flagged"), (1, "one_flagged"), (0, "none_flagged")):
    strong_summary[name] = int((strong.flagged_ends == ends).sum())
state_match = (links.provider_id_x.map(state) == links.provider_id_y.map(state)).mean()
print(strong_summary)
print(f"{state_match:.0%} of all linked pairs serve mostly patients from the same state, so geography explains much of the network.")

# %%
save_metrics("02_physician_network", {
    "attending_physicians": pairs.physician_id.nunique(),
    "physicians_at_two_or_more_providers": shared.physician_id.nunique(),
    "raw_comparison": raw, "linked_pairs": len(links), "flagged_to_flagged_links": observed,
    "chance_tests": tests, "explained_by_size": bool(inside),
    "flagged_clusters": {"clusters": len(clusters), "providers_in_clusters": int(clusters.providers.sum()),
                         "largest_providers": int(clusters.providers.max())},
    "pairs_sharing_5_or_more": strong_summary, "same_state_pair_share": state_match,
})

# %% [markdown]
# ## Limits
#
# - Physician IDs are anonymised. Nothing here can be checked against a real register.
# - Sharing a physician is normal: doctors work at several hospitals. It is not proof of collusion.
# - Only attending physicians are used. Claims with no attending physician are left out.
# - The data is a sample of claims, so real links may be missing.
