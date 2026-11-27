# Databricks notebook source
# PropStream Distressed Property Analysis
# Step 5: Feature Engineering
# Purpose: Convert cleaned property data into measurable
# investment and distress indicators.

from pyspark.sql import functions as F

silver_df = spark.table(
    "workspace.propstream_analysis.silver_properties"
)

analysis_date = (
    silver_df
    .agg(F.max("date_added_to_list"))
    .first()[0]
)

print("Silver records:", silver_df.count())
print("Analysis date:", analysis_date)

# COMMAND ----------

features_base_df = (
    silver_df

    .withColumn(
        "ownership_years",
        F.round(
            F.months_between(
                F.lit(analysis_date),
                F.col("last_sale_recording_date")
            ) / 12,
            2
        )
    )

    .withColumn(
        "equity_percentage",
        F.when(
            F.col("est_value") > 0,
            F.round(
                (
                    F.col("est_equity")
                    / F.col("est_value")
                ) * 100,
                2
            )
        )
    )

    .withColumn(
        "property_age_years",
        F.when(
            F.col("effective_year_built").isNotNull(),
            F.year(F.lit(analysis_date))
            - F.col("effective_year_built")
        )
    )

    .withColumn(
        "months_since_mls_activity",
        F.round(
            F.months_between(
                F.lit(analysis_date),
                F.col("mls_date")
            ),
            1
        )
    )
)

display(
    features_base_df.select(
        "ownership_years",
        "equity_percentage",
        "property_age_years",
        "months_since_mls_activity"
    ).summary(
        "count",
        "min",
        "25%",
        "50%",
        "75%",
        "max"
    )
)

# COMMAND ----------

features_eligibility_df = (
    features_base_df

    .withColumn(
        "has_high_equity",
        F.when(
            (F.col("equity_percentage") >= 50)
            & (F.col("est_equity") >= 100000),
            True
        ).otherwise(False)
    )

    .withColumn(
        "has_long_ownership",
        F.when(
            F.col("ownership_years") >= 10,
            True
        ).otherwise(False)
    )

    .withColumn(
        "has_very_long_ownership",
        F.when(
            F.col("ownership_years") >= 20,
            True
        ).otherwise(False)
    )

    .withColumn(
        "fits_target_property_profile",
        F.when(
            F.col("bedrooms").between(2, 5)
            & F.col("total_bathrooms").between(0.5, 4)
            & F.col("building_sqft").between(700, 2500),
            True
        ).otherwise(False)
    )

    .withColumn(
        "is_off_market",
        F.when(
            F.col("mls_status").isin(
            "CANCELED",
            "EXPIRED",
            "FAIL",
            "WITHDRAWN",
            "REMOVED"
        ),
        True
        ).otherwise(False)
    )
)

display(
    features_eligibility_df.select(
        F.count("*").alias("total_properties"),

        F.sum(
            F.col("has_high_equity").cast("int")
        ).alias("high_equity"),

        F.sum(
            F.col("has_long_ownership").cast("int")
        ).alias("long_ownership"),

        F.sum(
            F.col("has_very_long_ownership").cast("int")
        ).alias("very_long_ownership"),

        F.sum(
            F.col(
                "fits_target_property_profile"
            ).cast("int")
        ).alias("target_property_profile"),

        F.sum(
            F.col("is_off_market").cast("int")
        ).alias("off_market")
    )
)

# COMMAND ----------

condition_distress_rule = (
    F.coalesce(
        F.col("total_condition").isin(
            "POOR", "DISREPAIR"
        ),
        F.lit(False)
    )
    | F.coalesce(
        F.col("interior_condition").isin(
            "POOR", "DISREPAIR"
        ),
        F.lit(False)
    )
    | F.coalesce(
        F.col("exterior_condition").isin(
            "POOR", "DISREPAIR"
        ),
        F.lit(False)
    )
    | F.coalesce(
        F.col("bathroom_condition").isin(
            "POOR", "DISREPAIR"
        ),
        F.lit(False)
    )
    | F.coalesce(
        F.col("kitchen_condition").isin(
            "POOR", "DISREPAIR"
        ),
        F.lit(False)
    )
)

financial_distress_rule = (
    F.coalesce(
        F.col("foreclosure_factor").isin(
            "MEDIUM HIGH",
            "HIGH",
            "VERY HIGH"
        ),
        F.lit(False)
    )
    | (
        F.coalesce(
            F.col("lien_amount"),
            F.lit(0.0)
        ) > 0
    )
)

listing_motivation_rule = (
    F.col("mls_status").isin(
        "EXPIRED",
        "FAIL",
        "CANCELED",
        "WITHDRAWN"
    )
)

features_distress_df = (
    features_eligibility_df

    .withColumn(
        "has_condition_distress",
        condition_distress_rule
    )

    .withColumn(
        "has_financial_distress",
        financial_distress_rule
    )

    .withColumn(
        "has_listing_motivation",
        listing_motivation_rule
    )

    .withColumn(
        "has_direct_distress",
        F.col("has_condition_distress")
        | F.col("has_financial_distress")
    )

    .withColumn(
        "is_distressed_candidate",
        F.col("has_direct_distress")
        | F.col("has_listing_motivation")
    )

    .withColumn(
        "distress_signal_count",
        F.col("has_condition_distress").cast("int")
        + F.col("has_financial_distress").cast("int")
        + F.col("has_listing_motivation").cast("int")
    )

    .withColumn(
        "distress_classification",
        F.when(
            F.col("has_direct_distress")
            & F.col("has_listing_motivation"),
            "DIRECT DISTRESS + LISTING MOTIVATION"
        )
        .when(
            F.col("has_direct_distress"),
            "DIRECT DISTRESS"
        )
        .when(
            F.col("has_listing_motivation"),
            "LISTING MOTIVATION ONLY"
        )
        .otherwise("NO IDENTIFIED SIGNAL")
    )
)

display(
    features_distress_df.select(
        F.count("*").alias("total_properties"),

        F.sum(
            F.col("has_condition_distress").cast("int")
        ).alias("condition_distress"),

        F.sum(
            F.col("has_financial_distress").cast("int")
        ).alias("financial_distress"),

        F.sum(
            F.col("has_listing_motivation").cast("int")
        ).alias("listing_motivation"),

        F.sum(
            F.col("has_direct_distress").cast("int")
        ).alias("direct_distress"),

        F.sum(
            F.col("is_distressed_candidate").cast("int")
        ).alias("distressed_candidates")
    )
)

# COMMAND ----------

features_final_df = (
    features_distress_df

    .withColumn(
        "is_eligible_lead",
        F.col("is_valid_market")
        & F.col("is_core_record_usable")
        & (F.col("owner_occupied") == "NO")
        & (
            F.col("property_type")
            == "SINGLE FAMILY RESIDENTIAL"
        )
        & F.col("is_off_market")
        & F.col("has_high_equity")
        & F.col("has_long_ownership")
        & F.col("fits_target_property_profile")
        & F.col("is_distressed_candidate")
    )

    .withColumn(
        "eligibility_status",
        F.when(
            F.col("is_eligible_lead"),
            "ELIGIBLE"
        ).otherwise("NOT ELIGIBLE")
    )

    .withColumn(
        "_features_processed_at",
        F.current_timestamp()
    )
)

display(
    features_final_df.select(
        F.count("*").alias("total_properties"),

        F.sum(
            F.col("is_distressed_candidate").cast("int")
        ).alias("distressed_or_motivated"),

        F.sum(
            F.col("is_eligible_lead").cast("int")
        ).alias("eligible_leads"),

        F.sum(
            (
                F.col("is_eligible_lead")
                & F.col("has_direct_distress")
            ).cast("int")
        ).alias("eligible_with_direct_distress"),

        F.sum(
            (
                F.col("is_eligible_lead")
                & ~F.col("has_direct_distress")
                & F.col("has_listing_motivation")
            ).cast("int")
        ).alias("eligible_with_listing_motivation_only")
    )
)

display(
    features_final_df
    .filter(F.col("is_eligible_lead"))
    .groupBy("distress_classification")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

(
    features_final_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "workspace.propstream_analysis.property_features"
    )
)

saved_features_df = spark.table(
    "workspace.propstream_analysis.property_features"
)

print(
    "Feature table records:",
    saved_features_df.count()
)

print(
    "Feature table columns:",
    len(saved_features_df.columns)
)

print(
    "Eligible leads:",
    saved_features_df
    .filter(F.col("is_eligible_lead"))
    .count()
)

print("Property feature table created successfully.")

# COMMAND ----------

