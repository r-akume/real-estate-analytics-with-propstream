# Publication checklist

The package is prepared for review; no GitHub repository was created or published by assembling it.

1. Create or select the repository named propstream-real-estate-analytics.
2. Upload the contents of this package with README.md at repository root.
3. Use the description: “Databricks real estate lead prioritization using SQL, PySpark, Delta tables, and explainable scoring.”
4. Inspect rendered README tables and links.
5. Add aggregate dashboard screenshots after refreshing/revalidating the dashboard against the 463-lead Gold dataset. Omit property identifiers and owner contact/financial details from screenshots.
6. Link the published repository from the portfolio home page.

Suggested topics: databricks, pyspark, sql, delta-lake, real-estate-analytics, data-engineering, business-analytics.

Suggested initial commit: “Add verified PropStream analytics pipeline and case study”

## Packaging edits

The four Python pipeline exports retain their business logic. The first five SQL business-analysis cells form notebooks/05_SQL_Analysis.sql. Repeatable validation/diagnostic cells were moved to validation/06_Data_Validation.sql. One-time schema/history investigation, blocked version-0 time travel, and temporary Python source-inspection cells were omitted. No raw data or output rows were embedded.

An external operator needs authorized source data and compatible Databricks capabilities to reproduce results. Paths and table names remain the actual project configuration; review them before any execution because pipeline writes overwrite their destinations.

