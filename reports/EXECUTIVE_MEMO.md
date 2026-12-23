> **DRAFT.** Written from the analysis outputs. To be rewritten by the author in their own words.

# Which providers should we audit next?

**To:** Head of Payment Integrity
**Question:** The audit team can open a limited number of files. Which providers come first, and does it pay?

**Recommendation:** Audit the 50 providers in [the review queue](investigation_queue_test_providers.csv). They are 3.7% of the providers nobody has labelled yet, and they received 43.6% of the money paid to that group.

## Findings

1. **Flagged providers are the big billers.** 460 of the 506 flagged providers (90.9%, 95% interval 88.1% to 93.1%) are in the top billing quartile. Flagged providers received $295.7M, or 53.1% of all payments.
2. **The queue has real targets, by our best estimate.** The 50 providers received $57.9M. We expect about 40 of them to match the profile of a flagged provider. On labelled providers, the same ranking put 50 flagged providers in its top 50.
3. **The model works on later claims, but less well.** Trained on the first half of 2009 and tested on new providers in the second half, it caught 78.4% of flagged providers, against 84.8% with full-year data. About 42% of its alerts were right.

## Actions

1. **Open the 50 files, in rank order.** Record cost and result for each one.
2. **Pause at 100 files.** With 5% recovery and $5,000 per audit, files 101 to 200 cost more than they return.
3. **Do not open a case only because providers share a physician.** Flagged providers have 118 such links with each other. Chance alone gives 96 to 140.

## Money impact

| 50 audits at $5,000 each | 5% recovered | 10% recovered | 20% recovered |
|---|---:|---:|---:|
| Net gain | $2.3M | $4.9M | $10.1M |

**The audit cost and recovery rates are assumptions, not data.** Replace them with our own figures before using this table. The audits break even if 0.48% of the expected flagged payments are recovered.

## Limitations

- "Flagged" is a label that came with the dataset. It is not proven fraud, and $295.7M is not a fraud loss.
- We do not know how the label was made. If billing size was used, finding 1 is partly built in.
- The queue is mostly a list of large billers: 48 of the 50 would also be picked by sorting on dollars.
- The queue cannot be graded, because these providers have no labels.
