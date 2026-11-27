# Validation evidence

Results below were reported from Databricks runs in the November 26, 2026 review. Packaging does not claim a second independent execution of Spark.

| Check | Observed result | Timing |
|---|---|---|
| Original CSV | 1,000 rows; 69 columns; APN present | Before eligibility revision |
| Source/Silver APNs | 1,000 unique each; no missing source APNs; zero unmatched both directions | Before revision; Silver unchanged |
| Silver/Features membership | Zero unmatched both directions; 1,000 feature rows and distinct APNs | Before revision |
| Eligible Features/Gold membership | Zero unmatched both directions | Before revision |
| Four feature formulas vs Silver | Zero mismatches | Before revision; formulas unchanged |
| Original eligibility recalculation | 466; zero mismatches | Baseline |
| Revised eligibility recalculation | 463; zero mismatches | After revision |
| Restored Bronze | 1,000 rows; 1,000 distinct APNs; zero duplicates | Repair |
| Preserved separate contact dataset | 40 records | Repair |
| Revised Gold | 463 rows and distinct APNs; zero missing scores, sum errors, out-of-range totals, or tier mismatches | After revision |
| Revised ranks | 463 populated/distinct ranks; minimum 1, maximum 463 | After revision |
| Revised ZIP summary | Zero symmetric difference rows, including rounded averages | After revision |
| SOLD inspection | Zero Gold records | After revision |

## Final tier evidence

| Tier | Leads | Affirmative mailing flag |
|---|---:|---:|
| A | 26 | 26 |
| B | 120 | 119 |
| C | 221 | 213 |
| Review | 96 | 95 |
| Total | 463 | 453 |

The original total of 466 is retained as review history, not presented as the final result. The three removed records were one C and two Review leads.

## Remaining verification limits

Source-to-Silver field-by-field equivalence was not checked; the source comparison verified APN membership. Component scoring thresholds were inspected in code; executed score validation checked totals, ranges, and tier assignment. Rank uniqueness/completeness was executed; tie-break order was reviewed in code. Earlier membership checks were not rerun after the eligibility revision.

The validation notebook includes these repeatable checks for future runs. It returns diagnostic counts; it does not automatically assert or fail every nonzero result. Expected mismatch counts are zero. Expected final stage counts are Bronze/Silver/Features 1,000 and Gold 463 for the original data. The SOLD-inspection cell should return no rows.

Historical time travel was blocked by deleted-file retention. The repair used the original surviving CSV, not a recovered historical Delta version.

