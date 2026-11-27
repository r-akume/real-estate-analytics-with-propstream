# Databricks notebook source
# PropStream Distressed Property Analysis
# Step 6: Gold Lead Scoring
# Purpose: Rank eligible properties using an
# explainable 100-point scoring model.

from pyspark.sql import functions as F

features_df = spark.table(
    "workspace.propstream_analysis.property_features"
)

eligible_df = features_df.filter(
    F.col("is_eligible_lead")
)

print("Feature-table records:", features_df.count())
print("Eligible properties:", eligible_df.count())

# COMMAND ----------

gold_equity_df = (
    eligible_df

    .withColumn(
        "equity_percentage_score",
        F.when(
            F.col("equity_percentage") >= 90,
            15
        )
        .when(
            F.col("equity_percentage") >= 75,
            12
        )
        .when(
            F.col("equity_percentage") >= 60,
            9
        )
        .otherwise(6)
    )

    .withColumn(
        "equity_amount_score",
        F.when(
            F.col("est_equity") >= 300000,
            15
        )
        .when(
            F.col("est_equity") >= 200000,
            12
        )
        .when(
            F.col("est_equity") >= 150000,
            9
        )
        .otherwise(6)
    )

    .withColumn(
        "equity_score",
        F.col("equity_percentage_score")
        + F.col("equity_amount_score")
    )
)

display(
    gold_equity_df
    .groupBy("equity_score")
    .count()
    .orderBy(F.desc("equity_score"))
)

# COMMAND ----------

gold_ownership_df = (
    gold_equity_df

    .withColumn(
        "ownership_score",
        F.when(
            F.col("ownership_years") >= 30,
            20
        )
        .when(
            F.col("ownership_years") >= 20,
            15
        )
        .when(
            F.col("ownership_years") >= 15,
            10
        )
        .otherwise(5)
    )
)

display(
    gold_ownership_df
    .groupBy("ownership_score")
    .count()
    .orderBy(F.desc("ownership_score"))
)

# COMMAND ----------

gold_distress_df = (
    gold_ownership_df

    .withColumn(
        "condition_distress_score",
        F.when(
            F.col("has_condition_distress"),
            12
        ).otherwise(0)
    )

    .withColumn(
        "financial_distress_score",
        F.when(
            F.col("has_financial_distress"),
            13
        ).otherwise(0)
    )

    .withColumn(
        "listing_motivation_score",
        F.when(
            F.col("has_listing_motivation"),
            3
        ).otherwise(0)
    )

    .withColumn(
        "multiple_distress_bonus",
        F.when(
            F.col("distress_signal_count") >= 2,
            2
        ).otherwise(0)
    )

    .withColumn(
        "distress_score",
        F.col("condition_distress_score")
        + F.col("financial_distress_score")
        + F.col("listing_motivation_score")
        + F.col("multiple_distress_bonus")
    )
)

display(
    gold_distress_df
    .groupBy("distress_classification")
    .agg(
        F.count("*").alias("properties"),
        F.min("distress_score").alias("minimum_score"),
        F.round(
            F.avg("distress_score"),
            1
        ).alias("average_score"),
        F.max("distress_score").alias("maximum_score")
    )
    .orderBy(F.desc("average_score"))
)

# COMMAND ----------

gold_property_df = (
    gold_distress_df

    .withColumn(
        "property_size_score",
        F.when(
            F.col("building_sqft").between(900, 2000),
            4
        ).otherwise(2)
    )

    .withColumn(
        "bed_bath_score",
        F.when(
            F.col("bedrooms").between(3, 4)
            & F.col("total_bathrooms").between(1, 2.5),
            3
        ).otherwise(1)
    )

    .withColumn(
        "property_age_score",
        F.when(
            F.col("property_age_years") >= 50,
            3
        )
        .when(
            F.col("property_age_years") >= 30,
            2
        )
        .otherwise(1)
    )

    .withColumn(
        "property_score",
        F.col("property_size_score")
        + F.col("bed_bath_score")
        + F.col("property_age_score")
    )
)

display(
    gold_property_df
    .groupBy("property_score")
    .count()
    .orderBy(F.desc("property_score"))
)

# COMMAND ----------

gold_market_df = (
    gold_property_df

    .withColumn(
        "market_recency_score",
        F.when(
            F.col("has_listing_motivation")
            & (F.col("months_since_mls_activity") <= 12),
            10
        )
        .when(
            F.col("has_listing_motivation")
            & (F.col("months_since_mls_activity") <= 36),
            7
        )
        .when(
            F.col("has_listing_motivation")
            & (F.col("months_since_mls_activity") <= 60),
            5
        )
        .when(
            F.col("has_listing_motivation"),
            3
        )
        .otherwise(2)
    )
)

display(
    gold_market_df
    .groupBy("market_recency_score")
    .count()
    .orderBy(F.desc("market_recency_score"))
)

# COMMAND ----------

from pyspark.sql.window import Window

lead_ranking_window = Window.orderBy(
    F.desc("lead_score"),
    F.desc("has_direct_distress"),
    F.desc("est_equity"),
    F.desc("ownership_years"),
    F.asc("apn")
)

gold_ranked_df = (
    gold_market_df

    .withColumn(
        "lead_score",
        F.col("equity_score")
        + F.col("ownership_score")
        + F.col("distress_score")
        + F.col("property_score")
        + F.col("market_recency_score")
    )

    .withColumn(
        "priority_tier",
        F.when(
            F.col("lead_score") >= 75,
            "A - INVESTIGATE FIRST"
        )
        .when(
            F.col("lead_score") >= 60,
            "B - PROMISING"
        )
        .when(
            F.col("lead_score") >= 45,
            "C - NURTURE"
        )
        .otherwise("REVIEW - LOWER PRIORITY")
    )

    .withColumn(
        "lead_rank",
        F.row_number().over(lead_ranking_window)
    )

    .withColumn(
        "_gold_processed_at",
        F.current_timestamp()
    )
)

display(
    gold_ranked_df
    .groupBy("priority_tier")
    .agg(
        F.count("*").alias("properties"),
        F.min("lead_score").alias("minimum_score"),
        F.round(
            F.avg("lead_score"),
            1
        ).alias("average_score"),
        F.max("lead_score").alias("maximum_score")
    )
    .orderBy(F.desc("maximum_score"))
)

display(
    gold_ranked_df
    .select(
        "lead_rank",
        "address",
        "city",
        "zip",
        "lead_score",
        "priority_tier",
        "distress_classification",
        "est_value",
        "est_equity",
        "equity_percentage",
        "ownership_years",
        "mls_status",
        "months_since_mls_activity"
    )
    .orderBy("lead_rank")
    .limit(20)
)

# COMMAND ----------

display(
    gold_ranked_df
    .select(
        "lead_rank",
        "address",
        "zip",
        "lead_score",
        "equity_score",
        "ownership_score",
        "distress_score",
        "property_score",
        "market_recency_score",
        "total_condition",
        "exterior_condition",
        "foreclosure_factor",
        "lien_amount",
        "mls_status",
        "mls_date"
    )
    .orderBy("lead_rank")
    .limit(10)
)

# COMMAND ----------

gold_output_df = gold_ranked_df.select(
    "lead_rank",
    "address",
    "unit",
    "city",
    "state",
    "zip",
    "county",
    "apn",

    "property_type",
    "bedrooms",
    "total_bathrooms",
    "building_sqft",
    "lot_size_sqft",
    "effective_year_built",
    "property_age_years",

    "total_assessed_value",
    "est_value",
    "est_equity",
    "equity_percentage",
    "est_loan_to_value",
    "total_open_loans",
    "est_remaining_balance_of_open_loans",

    "last_sale_recording_date",
    "last_sale_amount",
    "ownership_years",

    "total_condition",
    "interior_condition",
    "exterior_condition",
    "bathroom_condition",
    "kitchen_condition",
    "foreclosure_factor",
    "lien_amount",

    "mls_status",
    "mls_date",
    "mls_amount",
    "months_since_mls_activity",

    "has_condition_distress",
    "has_financial_distress",
    "has_listing_motivation",
    "has_direct_distress",
    "distress_signal_count",
    "distress_classification",

    "can_receive_direct_mail",
    "is_eligible_lead",

    "equity_score",
    "ownership_score",
    "distress_score",
    "property_score",
    "market_recency_score",
    "lead_score",
    "priority_tier",

    "ingested_at",
    "source_file",
    F.col("_gold_processed_at").alias(
        "gold_processed_at"
    )
)

(
    gold_output_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "workspace.propstream_analysis.gold_property_leads"
    )
)

saved_gold_df = spark.table(
    "workspace.propstream_analysis.gold_property_leads"
)

display(
    saved_gold_df.select(
        F.count("*").alias("gold_records"),
        F.countDistinct("apn").alias("distinct_apns"),
        F.min("lead_score").alias("minimum_score"),
        F.max("lead_score").alias("maximum_score")
    )
)

# COMMAND ----------

gold_zip_summary_df = (
    saved_gold_df

    .groupBy("zip")

    .agg(
        F.concat_ws(
            ", ",
            F.sort_array(
                F.collect_set("city")
            )
        ).alias("cities"),

        F.count("*").alias("eligible_leads"),

        F.sum(
            F.when(
                F.col("priority_tier")
                == "A - INVESTIGATE FIRST",
                1
            ).otherwise(0)
        ).alias("priority_a_leads"),

        F.sum(
            F.when(
                F.col("priority_tier")
                == "B - PROMISING",
                1
            ).otherwise(0)
        ).alias("priority_b_leads"),

        F.sum(
            F.col("has_direct_distress").cast("int")
        ).alias("direct_distress_leads"),

        F.sum(
            F.col("can_receive_direct_mail").cast("int")
        ).alias("direct_mail_eligible_leads"),

        F.round(
            F.avg("lead_score"),
            1
        ).alias("average_lead_score"),

        F.round(
            F.avg("est_equity"),
            0
        ).alias("average_est_equity"),

        F.round(
            F.avg("ownership_years"),
            1
        ).alias("average_ownership_years")
    )

    .orderBy(
        F.desc("priority_a_leads"),
        F.desc("average_lead_score")
    )
)

(
    gold_zip_summary_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "workspace.propstream_analysis.gold_zip_summary"
    )
)

display(gold_zip_summary_df.limit(15))
