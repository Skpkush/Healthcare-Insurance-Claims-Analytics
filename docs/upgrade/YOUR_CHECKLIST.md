# Your Checklist — what only you can do

Claude Code writes code. It can't open Power BI Desktop, decide what your story is, or answer for you in an interview. Everything below is yours. Tick each box before moving to the next phase.

**The rule for the whole upgrade:** if you can't explain a file without notes, it doesn't count yet.

## Phase 0 — Setup (before the first Claude Code session)

### Data and database
- [ ] Kaggle account → Settings → API → "Create New Token" → save `kaggle.json` to `C:\Users\<you>\.kaggle\`.
- [ ] Download the dataset: `python data/download_data.py` (or download the zip from Kaggle and unzip into `data/raw/`). You should see `Train-*.csv`, `Test-*.csv`, and the Inpatient, Outpatient and Beneficiary files for both.
- [ ] Postgres running locally. Create the database and user with `sql/setup_db.sql` if not already done.
- [ ] Copy `.env.example` to `.env` and fill in DB settings. Never commit `.env`.
- [ ] Put `CLAUDE.md` at the repo root and `CLAUDE_CODE_PLAN.md` + this file in `docs/upgrade/`. Commit them.

### After Claude Code finishes Phase 0
- [ ] Run `python etl/load_raw.py` yourself and check the row counts against the plan.
- [ ] Read `docs/upgrade/README_AUDIT.md` line by line. Disagree with anything? Tell Claude Code.
- [ ] Learning: open `etl/load_raw.py` and explain to yourself why COPY is faster than `to_sql`, and what "idempotent" means here.

## Phase 1 — Analytics Engineering

### Before
- [ ] Watch or read the dbt "Fundamentals" basics (models, sources, tests, refs) so you can follow the plan Claude Code proposes. Approve the plan only when every model name makes sense to you.

### GitHub setup (needed for CI)
- [ ] Repo → Settings → Secrets and variables → Actions → add `KAGGLE_USERNAME` and `KAGGLE_KEY` (values from `kaggle.json`).
- [ ] Repo → Settings → Pages → Source: GitHub Actions (for the dbt docs site in Phase 4).

### After
- [ ] `cd dbt && dbt build` passes on your machine.
- [ ] Break a number on purpose, watch the reconciliation test fail, revert. Do this once yourself.
- [ ] Open `dbt docs serve` → take a lineage graph screenshot → save as `docs/dbt_lineage.png`.
- [ ] CI is green on the pull request.
- [ ] Learning, write answers in your own notes (not in the repo):
  - Why staging / intermediate / marts? What goes in each?
  - What does a model contract protect against?
  - Why is `int_claims_unioned` the real fix for the 440 vs 506 bug?
  - What does an incremental model do, and why is it here when the data is static?
- [ ] Ask Claude Code: "Quiz me with 10 questions on this PR, one at a time, and tell me where I'm wrong."

## Phase 2 — Power BI (most of this phase is you)

### 2A — Before the Claude Code session
- [ ] Power BI Desktop → File → Options and settings → Options → Preview features. If you see these, turn them on: Power BI Project (.pbip) save option, Store semantic model using TMDL format, Store reports using enhanced metadata format (PBIR). Restart Desktop.
- [ ] Open the `.pbix` → File → Save as → Power BI project (`.pbip`) into `dashboard/`.
- [ ] Add to `.gitignore`: `**/.pbi/localSettings.json` and `**/.pbi/cache.abf`.
- [ ] Commit the PBIP folders. Keep a local backup of the old `.pbix`.

### 2B — After Claude Code edits the semantic model
- [ ] Open the `.pbip`, refresh from Postgres (`marts` schema). Fix any connection prompts.
- [ ] Re-bind every visual from the list Claude Code gave you.
- [ ] Fix these visuals yourself:
  - Executive: title and date slicer → claims run Nov 2008 – Dec 2009.
  - Executive: trend chart secondary axis must start at 0.
  - Executive: delete "+0.0% stable", "Above benchmark", and the 8% gauge (or give the target a real source).
  - Fraud page: Investigation Queue card → use the unlabelled Test-provider queue or label it clearly as "test split only".
  - Fraud page: velocity note → "49 flagged of 51 providers above 10/day".
  - Provider Detail: the comparison table now uses the field parameter — check every row differs.
  - Provider Detail: peak daily claims card and the velocity signal show the same value.
  - Diagnosis charts: show code and description (from `dim_diagnosis`).
  - Colours: red only for flagged/fraud; neutral everything else.
- [ ] Add: report-page tooltip for providers, a bookmark for "flagged only", alt text on every visual, a mobile layout for the Executive page.
- [ ] Test the RLS role with View as → role.
- [ ] Run Performance Analyzer on each page → screenshot the slowest page → `docs/pbi_performance.png`.
- [ ] Delete the old `.pbix` from git (`git rm`), and remove the `*.pbix` LFS line from `.gitattributes`.
- [ ] Learning, be able to explain without notes:
  - Why measures over calculated columns.
  - How the field parameter fixes the comparison table.
  - Why the Risk Flag must not use the label (target leakage).
  - What the calculation group does and why it's better than 3× duplicate measures.

## Phase 3 — Data Analyst story

### 3A — Before the session
- [ ] Choose your original angle. Recommended: physician network (rare on this dataset, easy to explain). Write 3 sentences on why it matters to an insurer.
- [ ] Decide the audit cost assumption you'll defend (for example ₹/$ per audit file) and why.

### After
- [ ] Run every notebook from a fresh kernel.
- [ ] Rewrite `EXECUTIVE_MEMO.md` in your own words. Keep the numbers, replace the prose. One page max.
- [ ] Learning, be able to answer:
  - What a Wilson interval is and why it beats a plain % when n is small.
  - Why 226× was unstable and what you replaced it with.
  - What "time-ordered validation" showed, and why it matters more than a random split.
  - Why "$295.68M at flagged providers" is not "fraud loss".
  - Why the unlabelled Test-provider queue is the real business output.

## Phase 4 — Final polish and proof

- [ ] Retake every dashboard screenshot after Phase 2 fixes. File names in snake_case.
- [ ] Record a 90-second walkthrough (Executive → Fraud → drill to one provider → the queue). Upload to YouTube (unlisted) or Loom; add the link to the README.
- [ ] Follow the README quick start on a fresh clone in a new folder. If any step fails, it's not done.
- [ ] Merge `v3-portfolio` into `v2-real-data` (or make `v3-portfolio` the default branch).
- [ ] Pin the repo on your GitHub profile; update the resume bullet with the new headline and stack (dbt, Postgres, Power BI PBIP/TMDL, Python).
- [ ] Come back to Claude chat with the repo link for the re-review + mock interview (DA, PBI, AE rounds).

## Rough calendar (part-time, ~3–4 hours/day)

| Week | Work |
|---|---|
| 1 | Phase 0 (days 1–2), Phase 1 starts |
| 2 | Phase 1 finish, Phase 2 (PBIP + model) |
| 3 | Phase 2 visuals, Phase 3, Phase 4, re-review |

If job applications can't wait three weeks: do Phase 0 → Phase 3 → Phase 2, apply to DA roles, then do Phase 1.
