-- Databricks notebook source
-- Read-only checks; run after notebooks 01–04.


SELECT
    'Bronze' AS stage,
    COUNT(*) AS records,
    COUNT(DISTINCT APN) AS distinct_apns,
    COUNT_IF(APN IS NULL OR TRIM(APN) = '') AS missing_apns
FROM workspace.propstream_analysis.bronze_propstream_raw

UNION ALL

SELECT
    'Silver',
    COUNT(*),
    COUNT(DISTINCT apn),
    COUNT_IF(apn IS NULL OR TRIM(apn) = '')
FROM workspace.propstream_analysis.silver_properties

UNION ALL

SELECT
    'Features',
    COUNT(*),
    COUNT(DISTINCT apn),
    COUNT_IF(apn IS NULL OR TRIM(apn) = '')
FROM workspace.propstream_analysis.property_features

UNION ALL

SELECT
    'Gold',
    COUNT(*),
    COUNT(DISTINCT apn),
    COUNT_IF(apn IS NULL OR TRIM(apn) = '')
FROM workspace.propstream_analysis.gold_property_leads;


-- COMMAND ----------


SELECT 'Feature rows' AS check_name, COUNT(*) AS result
FROM workspace.propstream_analysis.property_features

UNION ALL
SELECT 'Feature distinct APNs', COUNT(DISTINCT apn)
FROM workspace.propstream_analysis.property_features

UNION ALL
SELECT 'Feature eligible leads', COUNT_IF(is_eligible_lead)
FROM workspace.propstream_analysis.property_features

UNION ALL
SELECT 'Silver APNs absent from Features', COUNT(*)
FROM workspace.propstream_analysis.silver_properties s
LEFT ANTI JOIN workspace.propstream_analysis.property_features f
ON s.apn = f.apn

UNION ALL
SELECT 'Feature APNs absent from Silver', COUNT(*)
FROM workspace.propstream_analysis.property_features f
LEFT ANTI JOIN workspace.propstream_analysis.silver_properties s
ON f.apn = s.apn

UNION ALL
SELECT 'Eligible feature APNs absent from Gold', COUNT(*)
FROM workspace.propstream_analysis.property_features f
LEFT ANTI JOIN workspace.propstream_analysis.gold_property_leads g
ON f.apn = g.apn
WHERE f.is_eligible_lead = TRUE

UNION ALL
SELECT 'Gold APNs without eligible feature match', COUNT(*)
FROM workspace.propstream_analysis.gold_property_leads g
LEFT ANTI JOIN (
    SELECT apn
    FROM workspace.propstream_analysis.property_features
    WHERE is_eligible_lead = TRUE
) f
ON g.apn = f.apn;


-- COMMAND ----------


SELECT
    COUNT(*) AS gold_rows,
    COUNT(DISTINCT apn) AS distinct_apns,

    COUNT_IF(
        lead_score IS NULL
        OR equity_score IS NULL
        OR ownership_score IS NULL
        OR distress_score IS NULL
        OR property_score IS NULL
        OR market_recency_score IS NULL
    ) AS missing_scores,

    COUNT_IF(
        lead_score != equity_score + ownership_score
                    + distress_score + property_score
                    + market_recency_score
    ) AS score_sum_mismatches,

    COUNT_IF(
        lead_score < 0 OR lead_score > 100
    ) AS scores_outside_range,

    COUNT_IF(
        NOT (
            priority_tier <=> CASE
                WHEN lead_score >= 75 THEN 'A - INVESTIGATE FIRST'
                WHEN lead_score >= 60 THEN 'B - PROMISING'
                WHEN lead_score >= 45 THEN 'C - NURTURE'
                ELSE 'REVIEW - LOWER PRIORITY'
            END
        )
    ) AS tier_mismatches,

    COUNT(lead_rank) AS populated_ranks,
    COUNT(DISTINCT lead_rank) AS distinct_ranks,
    MIN(lead_rank) AS minimum_rank,
    MAX(lead_rank) AS maximum_rank

FROM workspace.propstream_analysis.gold_property_leads;


-- COMMAND ----------


WITH recalculated AS (
    SELECT
        zip,
        CONCAT_WS(', ', SORT_ARRAY(COLLECT_SET(city))) AS cities,
        COUNT(*) AS eligible_leads,
        COUNT_IF(priority_tier = 'A - INVESTIGATE FIRST')
            AS priority_a_leads,
        COUNT_IF(priority_tier = 'B - PROMISING')
            AS priority_b_leads,
        COUNT_IF(has_direct_distress) AS direct_distress_leads,
        COUNT_IF(can_receive_direct_mail)
            AS direct_mail_eligible_leads,
        ROUND(AVG(lead_score), 1) AS average_lead_score,
        ROUND(AVG(est_equity), 0) AS average_est_equity,
        ROUND(AVG(ownership_years), 1) AS average_ownership_years
    FROM workspace.propstream_analysis.gold_property_leads
    GROUP BY zip
),
saved AS (
    SELECT *
    FROM workspace.propstream_analysis.gold_zip_summary
),
differences AS (
    (SELECT * FROM recalculated EXCEPT ALL SELECT * FROM saved)
    UNION ALL
    (SELECT * FROM saved EXCEPT ALL SELECT * FROM recalculated)
)
SELECT COUNT(*) AS zip_summary_difference_rows
FROM differences;


-- COMMAND ----------


WITH reference_date AS (
    SELECT MAX(date_added_to_list) AS analysis_date
    FROM workspace.propstream_analysis.silver_properties
)
SELECT
    COUNT_IF(NOT (
        f.equity_percentage <=>
        CASE WHEN s.est_value > 0
            THEN ROUND(s.est_equity / s.est_value * 100, 2)
        END
    )) AS equity_calculation_mismatches,

    COUNT_IF(NOT (
        f.ownership_years <=>
        ROUND(
            MONTHS_BETWEEN(r.analysis_date, s.last_sale_recording_date)
            / 12, 2
        )
    )) AS ownership_calculation_mismatches,

    COUNT_IF(NOT (
        f.property_age_years <=>
        YEAR(r.analysis_date) - s.effective_year_built
    )) AS property_age_mismatches,

    COUNT_IF(NOT (
        f.months_since_mls_activity <=>
        ROUND(MONTHS_BETWEEN(r.analysis_date, s.mls_date), 1)
    )) AS mls_recency_mismatches

FROM workspace.propstream_analysis.property_features f
JOIN workspace.propstream_analysis.silver_properties s
    ON f.apn = s.apn
CROSS JOIN reference_date r;


-- COMMAND ----------


WITH checked AS (
    SELECT
        is_eligible_lead,
        (
            is_valid_market
            AND is_core_record_usable
            AND owner_occupied = 'NO'
            AND property_type = 'SINGLE FAMILY RESIDENTIAL'
            AND mls_status IN (
    'CANCELED', 'EXPIRED', 'FAIL', 'WITHDRAWN', 'REMOVED'
)
            AND equity_percentage >= 50
            AND est_equity >= 100000
            AND ownership_years >= 10
            AND bedrooms BETWEEN 2 AND 5
            AND total_bathrooms BETWEEN 0.5 AND 4
            AND building_sqft BETWEEN 700 AND 2500
            AND (
                COALESCE(total_condition IN ('POOR', 'DISREPAIR'), FALSE)
                OR COALESCE(interior_condition IN ('POOR', 'DISREPAIR'), FALSE)
                OR COALESCE(exterior_condition IN ('POOR', 'DISREPAIR'), FALSE)
                OR COALESCE(bathroom_condition IN ('POOR', 'DISREPAIR'), FALSE)
                OR COALESCE(kitchen_condition IN ('POOR', 'DISREPAIR'), FALSE)
                OR COALESCE(
                    foreclosure_factor IN ('MEDIUM HIGH', 'HIGH', 'VERY HIGH'),
                    FALSE
                )
                OR COALESCE(lien_amount, 0) > 0
                OR COALESCE(
                    mls_status IN ('EXPIRED', 'FAIL', 'CANCELED', 'WITHDRAWN'),
                    FALSE
                )
            )
        ) AS recalculated_eligible
    FROM workspace.propstream_analysis.property_features
)
SELECT
    COUNT_IF(recalculated_eligible) AS recalculated_eligible_leads,
    COUNT_IF(
        COALESCE(is_eligible_lead, FALSE)
        != COALESCE(recalculated_eligible, FALSE)
    ) AS eligibility_mismatches
FROM checked;


-- COMMAND ----------


SELECT
    mls_status,
    COUNT(*) AS eligible_leads,
    COUNT_IF(has_direct_distress) AS direct_signal_leads,
    COUNT_IF(property_age_years IS NULL) AS missing_property_age,
    COUNT_IF(can_receive_direct_mail = FALSE) AS mailing_flag_false,
    COUNT_IF(can_receive_direct_mail IS NULL) AS mailing_flag_unknown
FROM workspace.propstream_analysis.property_features
WHERE is_eligible_lead = TRUE
GROUP BY mls_status
ORDER BY eligible_leads DESC;


-- COMMAND ----------


SELECT
    lead_rank,
    lead_score,
    priority_tier,
    distress_classification,
    mls_date,
    ownership_years,
    can_receive_direct_mail
FROM workspace.propstream_analysis.gold_property_leads
WHERE mls_status = 'SOLD'
ORDER BY lead_rank;


-- COMMAND ----------


SELECT
    priority_tier,
    COUNT(*) AS leads,
    COUNT(DISTINCT apn) AS distinct_apns,
    COUNT_IF(mls_status = 'SOLD') AS sold_records,
    COUNT_IF(can_receive_direct_mail) AS affirmative_mailing_flag
FROM workspace.propstream_analysis.gold_property_leads
GROUP BY priority_tier
ORDER BY MIN(lead_rank);
