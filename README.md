# Real Estate Analytics using PropStream Data

### Prioritizing off-market investment research with Databricks, SQL, and PySpark

A review of 1,000 property records sourced from PropStream produced **463 eligible research leads**, including **26 Priority A** and **120 Priority B** leads. Of those Priority A and B leads (146 properties combined), 145 had **“Do Not Mail” explicitly set to “No”** in the source data.

This project turns a property export into a traceable, ranked investigation queue using Bronze/Silver/Gold Delta tables. It demonstrates data cleaning, feature engineering, explainable business rules, SQL validation, and geographic summaries.

## Business question

Which properties in this PropStream export for Franklin County, Ohio, best match my acquisition screening criteria, and which should I investigate first?

The output supports prioritization. It does not establish current seller motivation, availability, profitability, or verified contact permission.

### **What “off-market” means in this project**

For this project, I define a **potential off-market investment property** as a property recorded in the PropStream export with an MLS status of Canceled, Expired, Fail, Withdrawn, or Removed that also meets my acquisition screening criteria. All 1,000 source records contain MLS history. These statuses identify candidates for further research; they do not confirm that a property is currently unlisted or that its owner wants to sell.

## Results

| Measure | Verified result |
| :---- | ----: |
| Source records | 1,000 |
| Unique source APNs | 1,000 |
| Eligible leads | 463 |
| A — Investigate first | 26 |
| B — Promising | 120 |
| C — Nurture | 221 |
| Review — Lower priority | 96 |
| Eligible leads with Do Not Mail = NO | 453 |
| Priority A/B leads with Do Not Mail = NO | 145 |



Priority A/B leads represent **31.5% of eligible leads** (146/463) and **14.6% of the source export** (146/1000).

Within the updated ZIP summary, **43201 has 5 Priority A leads**, followed by **43232 with 4** and **43204 with 3**. ZIP **43207 contains 15 Priority A/B leads**, and **43211 contains 12**. These observations describe this export, not the entire housing market.

## Power BI Dashboard

I connected Power BI directly to the Databricks SQL warehouse
to visualize the ranked property leads and ZIP-level summaries.

![Power BI executive overview](images/power-bi-executive-overview.PNG)

The Executive Overview shows 463 eligible leads, including
26 Priority A and 120 Priority B leads, 92 leads with direct
distress signals, and an average lead score of 54.4.

The Lead Details page supports filtering by priority tier,
ZIP code, research signal, and mailing flag. I verified that
Priority B with the mailing flag set to True returns 119 leads.
The mailing flag reflects “Do Not Mail = NO” in the source data.

## Pipeline

| Stage | Output | Purpose |
| :---- | :---- | :---- |
| Bronze | bronze\_propstream\_raw | Preserve 69 source fields as strings plus ingestion time and source path |
| Silver | silver\_properties | Remove 22 fully null fields; standardize names, types, and categories; add quality flags |
| Features | property\_features | Calculate equity percentage, ownership duration, effective age, MLS recency, and eligibility |
| Gold | gold\_property\_leads | Score and rank eligible properties |
| Gold summary | gold\_zip\_summary | Aggregate research priorities by ZIP |

All tables use the `workspace.propstream_analysis` namespace. Silver and Features retain all 1,000 records; Gold selects eligible records.

## Eligibility

A record must pass the market and core-usability flags listed below, indicate non-owner occupancy, and be classified as single-family residential.

| Flag | What it checks |
| :---- | :---- |
| Market | Ohio, Franklin County, and a five-digit ZIP beginning with 430, 431, or 432 |
| Core usability | Nonempty APN, an address matching the street-number format rule, and a positive estimated property value |



It must also meet:

- MLS status in CANCELED, EXPIRED, FAIL, WITHDRAWN, or REMOVED. (Note: I selected these MLS statuses to focus on properties with inactive listing histories that may warrant further investigation.)  
- Estimated equity of at least 50% **and** \$100,000.  
- Estimated ownership duration of at least 10 years.  
- 2–5 bedrooms, 0.5–4 bathrooms, and 700–2,500 building square feet.  

In addition to these requirements, a property must have at least one of the following signals:

* **Condition:** At least one condition field—overall, interior, exterior, bathroom, or kitchen—is recorded as Poor or Disrepair.  
* **Financial:** The foreclosure factor is Medium High, High, or Very High, or the recorded lien amount is greater than \$0.  
* **Listing history:** The MLS status is Expired, Fail, Canceled, or Withdrawn.  

A property needs only one of these signals, alongside the other eligibility requirements. Properties marked Removed must have a condition or financial signal to qualify. These indicators guide further investigation; they do not establish seller motivation or confirm distress.

Mailing flags remain separate from investment eligibility. Only records with “Do Not Mail” explicitly set to “No” pass the mailing shortlist query.

## Explainable scoring

| Component | Maximum points |
| :---- | ----: |
| Equity percentage and amount | 30 |
| Ownership duration | 20 |
| Condition, financial, and listing signals | 30 |
| Property characteristics | 10 |
| MLS recency | 10 |
| **Total** | **100** |



Priority A requires at least 75 points; B requires 60; C requires 45. Ties use direct-signal presence, equity amount, ownership duration, then APN. The score is a rule-based score using the thresholds and weights defined for this project, not a trained predictive model or a probability.

See [methodology](docs/methodology.md) for thresholds and limitations.

## Verification and improvements

During review, the original Bronze destination was found to have been overwritten by an unrelated 40-record contact import. The contact records were preserved in a separate table, its notebook destination was changed, and original Bronze was reloaded from the surviving CSV.

The baseline had **466 eligible leads**. Replacing a broad MLS exclusion with an explicit accepted-status list removed **3 historical SOLD records**, yielding **463** while preserving the 26 A and 120 B leads. A duplicate feature-table write was removed, and “lower confidence” was renamed “lower priority.”

Checks confirmed source/Silver APN membership, Silver/Features membership, eligible Features/Gold membership, feature formulas, eligibility logic, score sums, tiers, and ZIP summaries during the review. After the final change, eligibility recalculation returned 463 with zero mismatches; Gold had 463 distinct APNs, complete scores, zero total/tier errors, ranks 1–463, and zero ZIP-summary differences.

See [validation evidence](docs/validation.md) for the scope and timing of checks.

## How to Run this Project in Databricks

1. Use your own PropStream CSV export with the same column names and layout used in this project. The original property dataset is not included in this repository.  
2. Review the source path in notebook 01 to update the CSV file location and check the table names throughout the project. Use a separate schema (dedicated namespace) for your project to avoid overwriting tables used by other work.  
3. Import the four Python source notebooks and the SQL source notebook into Databricks.  
4. Run notebooks 01 → 02 → 03 → 04. They write tables using **overwrite**; use only the intended project destinations.  
5. Run notebook 05 for analysis, then import and run [06\_Data\_Validation.sql](validation/06_Data_Validation.sql).

The files use Databricks-provided `spark`, `display`, and `dbutils`, PySpark, Unity Catalog volumes, Delta, and Databricks SQL functions. They are not standalone local Python scripts or generic SQL.

The analysis reference date is **August 29, 2026**, derived from the maximum source list-added date. It is not a guarantee that all source fields were current on that date. Results were reviewed on **November 26, 2026**.

## Repository contents

- `notebooks/`: four pipeline notebooks and business analysis SQL.  
- `validation/`: repeatable, read-only checks extracted from the review.  
- `docs/`: methodology, validation evidence, and publication checklist.  
- `results/verified_metrics.csv`: aggregate results transcribed from the confirmed Databricks outputs.

No raw property export, owner contact data, property-level financial results, or saved notebook outputs are included. Reproduction of the exact results requires the original authorized data. 
