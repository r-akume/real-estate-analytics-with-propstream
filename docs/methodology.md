# Methodology and limits

## Cleaning and quality

Bronze preserves the CSV as strings and adds ingestion/source tracking. Silver removes columns that are null in every row, trims strings, maps empty strings to null, and uses tolerant numeric/date conversion. Its conversion report compares non-null counts before and after parsing.

APN and ZIP remain strings. Category labels are standardized, including CANCELLED → CANCELED. The current property-type mapping matches labels containing SINGLE; validate source labels before using a different export.

The market rule requires OH, Franklin, and a five-digit ZIP starting 430, 431, or 432. It is a coarse screen, not authoritative geocoding. Core usability requires a nonempty APN, a simple nonzero street-number address pattern, and positive estimated value. Address format does not prove deliverability.

Silver's deduplication selects the newest ingestion per APN. No duplicates were present. Tied timestamps would require an additional deterministic tie-breaker for future duplicate data.

## Features

| Feature | Formula |
|---|---|
| Ownership years | months_between(reference date, last recorded sale) / 12, rounded to 2 decimals |
| Equity percentage | estimated equity / estimated value × 100, rounded to 2 decimals |
| Effective age | reference year − effective year built |
| MLS recency | months_between(reference date, MLS date), rounded to 1 decimal |

The reference date is the latest date_added_to_list. Last recorded sale is a proxy for tenure; effective year built may differ from original construction year. The precise business meaning of the supplied MLS date remains to be confirmed.

## Score thresholds

| Component | Rules |
|---|---|
| Equity percentage | ≥90: 15; ≥75: 12; ≥60: 9; otherwise: 6 |
| Equity dollars | ≥$300K: 15; ≥$200K: 12; ≥$150K: 9; otherwise: 6 |
| Ownership | ≥30 years: 20; ≥20: 15; ≥15: 10; otherwise: 5 |
| Condition | Any recorded POOR/DISREPAIR: 12; otherwise: 0 |
| Financial | Elevated factor or positive lien: 13; otherwise: 0 |
| Listing history | Qualifying listing status: 3; otherwise: 0 |
| Multiple signals | At least 2 signal categories: 2 bonus points |
| Size | 900–2,000 sq ft: 4; otherwise: 2 |
| Beds/baths | 3–4 beds and 1–2.5 baths: 3; otherwise: 1 |
| Effective age | ≥50: 3; ≥30: 2; otherwise, including missing: 1 |
| MLS recency with listing signal | ≤12 months: 10; ≤36: 7; ≤60: 5; older: 3 |
| No listing signal | 2 recency points |

Rules apply after eligibility filtering. Missing condition observations contribute no signal; this means no identified evidence, not confirmed good condition. One eligible record had missing effective age and receives the existing default point. No adjustment was made to that assumption.

Any positive lien receives the same financial points as an elevated foreclosure factor. Lien type, severity, validity, and currency are not independently verified. Equity estimates are not available cash or a verified payoff calculation.

All source properties had estimated equity percentages above 50%; the dollar threshold still differentiated records. Data reflects an already selected export, so its composition should not be generalized to all local properties.

## Scope of the result

The project ranks research candidates. Listing-history categories do not establish current owner motivation. Historical SOLD records were conservatively excluded by the revised status rule; old statuses cannot independently establish present availability.

The weights have not been validated against responses, acquisitions, profit, or other outcome labels. Geographic averages from small groups should be interpreted with sample sizes. Mailing flags reflect exported values only.

The recovered Bronze has a new ingestion timestamp. Silver was not rerun solely to refresh that timestamp; its older ingestion metadata remains historical. An end-to-end clean run in a dedicated environment has not been performed during packaging.

