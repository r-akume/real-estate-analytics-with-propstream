-- Databricks notebook source
SELECT
    COUNT(*) AS total_eligible_leads,

    COUNT_IF(
        priority_tier = 'A - INVESTIGATE FIRST'
    ) AS priority_a_leads,

    COUNT_IF(
        priority_tier = 'B - PROMISING'
    ) AS priority_b_leads,

    COUNT_IF(
        has_direct_distress = TRUE
    ) AS direct_distress_leads,

    COUNT_IF(
        distress_classification = 'LISTING MOTIVATION ONLY'
    ) AS listing_motivation_only,

    COUNT_IF(
        can_receive_direct_mail = TRUE
    ) AS direct_mail_eligible,

    ROUND(
        AVG(lead_score),
        1
    ) AS average_lead_score,

    ROUND(
        AVG(est_equity),
        0
    ) AS average_est_equity

FROM workspace.propstream_analysis.gold_property_leads;

-- COMMAND ----------

SELECT
    priority_tier,
    COUNT(*) AS lead_count,

    ROUND(
        COUNT(*) * 100.0
        / SUM(COUNT(*)) OVER (),
        1
    ) AS percentage_of_leads,

    ROUND(
        AVG(lead_score),
        1
    ) AS average_lead_score,

    ROUND(
        AVG(est_equity),
        0
    ) AS average_est_equity,

    COUNT_IF(
        has_direct_distress = TRUE
    ) AS direct_distress_leads

FROM workspace.propstream_analysis.gold_property_leads

GROUP BY priority_tier

ORDER BY
    CASE priority_tier
        WHEN 'A - INVESTIGATE FIRST' THEN 1
        WHEN 'B - PROMISING' THEN 2
        WHEN 'C - NURTURE' THEN 3
        ELSE 4
    END;

-- COMMAND ----------

SELECT
    zip,
    cities,
    eligible_leads,
    priority_a_leads,
    priority_b_leads,
    direct_distress_leads,
    direct_mail_eligible_leads,
    average_lead_score,
    average_est_equity,
    average_ownership_years

FROM workspace.propstream_analysis.gold_zip_summary

ORDER BY
    priority_a_leads DESC,
    direct_distress_leads DESC,
    eligible_leads DESC,
    average_lead_score DESC

LIMIT 15;

-- COMMAND ----------

SELECT
    lead_rank,
    address,
    city,
    zip,
    lead_score,
    priority_tier,

    est_value,
    est_equity,
    equity_percentage,
    ownership_years,

    has_condition_distress,
    total_condition,
    interior_condition,
    exterior_condition,
    bathroom_condition,
    kitchen_condition,

    has_financial_distress,
    foreclosure_factor,
    lien_amount,

    has_listing_motivation,
    mls_status,
    mls_date,

    can_receive_direct_mail

FROM workspace.propstream_analysis.gold_property_leads

WHERE has_direct_distress = TRUE

ORDER BY
    lead_score DESC,
    est_equity DESC

LIMIT 25;

-- COMMAND ----------

SELECT
    lead_rank,
    address,
    city,
    zip,
    lead_score,
    priority_tier,
    distress_classification,
    est_value,
    est_equity,
    equity_percentage,
    ownership_years,
    foreclosure_factor,
    lien_amount,
    mls_status,
    mls_date

FROM workspace.propstream_analysis.gold_property_leads

WHERE
    can_receive_direct_mail = TRUE
    AND priority_tier IN (
        'A - INVESTIGATE FIRST',
        'B - PROMISING'
    )

ORDER BY
    lead_rank;


