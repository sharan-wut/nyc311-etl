-- queries.sql
-- Eight business questions for the NYC 311 + weather star schema.
-- Run from psql with:  \i queries.sql
-- Each query is preceded by the business question, SQL technique, and the
-- meaning of the result for an agency manager.

-- ===========================================================================
-- Q1. Which borough + complaint-type pairs take the longest to resolve?
-- Technique: JOIN + GROUP BY + AVG + ORDER BY + LIMIT.
-- Manager takeaway: the slowest operational combinations are the first
-- candidates for extra crews, triage rules, or process review.
-- ===========================================================================
SELECT
    b.borough_name,
    ct.complaint_type,
    COUNT(*) AS closed_requests,
    ROUND(AVG(fr.resolution_hours)::numeric, 1) AS avg_resolution_hours
FROM fact_requests AS fr
JOIN dim_borough AS b
    ON fr.borough_id = b.borough_id
JOIN dim_complaint_type AS ct
    ON fr.complaint_type_id = ct.complaint_type_id
WHERE fr.closed_at IS NOT NULL
  AND b.borough_name <> 'UNKNOWN'
GROUP BY b.borough_name, ct.complaint_type
ORDER BY avg_resolution_hours DESC
LIMIT 20;


-- ===========================================================================
-- Q2. Which high-volume complaint types are slower than the citywide average?
-- Technique: CTE for the citywide baseline + GROUP BY + HAVING.
-- Manager takeaway: these are not rare edge cases. They are large workloads
-- that consistently underperform, so improvements affect many residents.
-- ===========================================================================
WITH citywide AS (
    SELECT AVG(resolution_hours) AS avg_citywide_hours
    FROM fact_requests
    WHERE closed_at IS NOT NULL
)
SELECT
    ct.complaint_type,
    COUNT(*) AS closed_requests,
    ROUND(AVG(fr.resolution_hours)::numeric, 1) AS avg_resolution_hours,
    ROUND((SELECT avg_citywide_hours FROM citywide)::numeric, 1) AS citywide_avg_hours
FROM fact_requests AS fr
JOIN dim_complaint_type AS ct
    ON fr.complaint_type_id = ct.complaint_type_id
WHERE fr.closed_at IS NOT NULL
GROUP BY ct.complaint_type
HAVING COUNT(*) > 1000
   AND AVG(fr.resolution_hours) > (SELECT avg_citywide_hours FROM citywide)
ORDER BY avg_resolution_hours DESC;


-- ===========================================================================
-- Q3. What are the five slowest complaint types inside each borough?
-- Technique: CTE + ROW_NUMBER() OVER (PARTITION BY borough ORDER BY avg hours).
-- Manager takeaway: borough commanders see their own worst problems rather
-- than a citywide list that may not reflect local conditions.
-- ===========================================================================
WITH borough_type AS (
    SELECT
        b.borough_name,
        ct.complaint_type,
        COUNT(*) AS closed_requests,
        AVG(fr.resolution_hours) AS avg_resolution_hours
    FROM fact_requests AS fr
    JOIN dim_borough AS b
        ON fr.borough_id = b.borough_id
    JOIN dim_complaint_type AS ct
        ON fr.complaint_type_id = ct.complaint_type_id
    WHERE fr.closed_at IS NOT NULL
      AND b.borough_name <> 'UNKNOWN'
    GROUP BY b.borough_name, ct.complaint_type
),
ranked AS (
    SELECT
        borough_name,
        complaint_type,
        closed_requests,
        ROUND(avg_resolution_hours::numeric, 1) AS avg_resolution_hours,
        ROW_NUMBER() OVER (
            PARTITION BY borough_name
            ORDER BY avg_resolution_hours DESC, closed_requests DESC
        ) AS rank_in_borough
    FROM borough_type
)
SELECT
    borough_name,
    rank_in_borough,
    complaint_type,
    closed_requests,
    avg_resolution_hours
FROM ranked
WHERE rank_in_borough <= 5
ORDER BY borough_name, rank_in_borough;


-- ===========================================================================
-- Q4. What is the 7-day rolling average of daily complaint volume?
-- Technique: CTE + AVG() OVER (ORDER BY date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW).
-- Manager takeaway: the rolling average removes day-to-day noise and shows
-- whether demand is genuinely rising, which is better for staffing plans.
-- ===========================================================================
WITH daily AS (
    SELECT
        created_date_only,
        COUNT(*) AS complaint_count
    FROM fact_requests
    GROUP BY created_date_only
)
SELECT
    created_date_only,
    complaint_count,
    ROUND(
        AVG(complaint_count) OVER (
            ORDER BY created_date_only
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        )::numeric,
        1
    ) AS rolling_7day_avg
FROM daily
ORDER BY created_date_only;


-- ===========================================================================
-- Q5. How much did complaint volume change from the previous day?
-- Technique: CTE + LAG() to compare each day with the prior day.
-- Manager takeaway: sudden jumps can trigger a same-day staffing adjustment,
-- while sustained declines may allow crews to move to backlog work.
-- ===========================================================================
WITH daily AS (
    SELECT
        created_date_only,
        COUNT(*) AS complaint_count
    FROM fact_requests
    GROUP BY created_date_only
),
with_prior_day AS (
    SELECT
        created_date_only,
        complaint_count,
        LAG(complaint_count) OVER (ORDER BY created_date_only) AS prior_day_count
    FROM daily
)
SELECT
    created_date_only,
    complaint_count,
    prior_day_count,
    complaint_count - prior_day_count AS absolute_change,
    ROUND(
        (complaint_count - prior_day_count) * 100.0
        / NULLIF(prior_day_count, 0),
        2
    ) AS percent_change
FROM with_prior_day
ORDER BY created_date_only;


-- ===========================================================================
-- Q6. Which agencies have the highest share of requests over the 72-hour SLA?
-- Technique: JOIN + GROUP BY + conditional SUM + HAVING COUNT(*) >= 500.
-- Manager takeaway: agencies above the citywide breach rate need process or
-- capacity attention; the 500-request filter avoids tiny, noisy samples.
-- ===========================================================================
SELECT
    a.agency_code,
    a.agency_name,
    COUNT(*) AS closed_requests,
    SUM(CASE WHEN fr.resolution_hours > 72 THEN 1 ELSE 0 END) AS sla_breaches,
    ROUND(
        100.0 * SUM(CASE WHEN fr.resolution_hours > 72 THEN 1 ELSE 0 END)
        / COUNT(*),
        2
    ) AS sla_breach_rate_pct
FROM fact_requests AS fr
JOIN dim_agency AS a
    ON fr.agency_id = a.agency_id
WHERE fr.closed_at IS NOT NULL
GROUP BY a.agency_code, a.agency_name
HAVING COUNT(*) >= 500
ORDER BY sla_breach_rate_pct DESC;


-- ===========================================================================
-- Q7. Does weather affect complaint volume?
-- Technique: daily aggregation + JOIN to fact_weather_daily + GROUP BY
--            rainy/dry days and temperature bands, combined with UNION ALL.
-- Manager takeaway: if complaints rise on rainy or cold days, the agency can
-- pre-position crews and schedule preventive maintenance before bad weather.
-- ===========================================================================
WITH daily AS (
    SELECT
        created_date_only,
        COUNT(*) AS complaint_count
    FROM fact_requests
    GROUP BY created_date_only
),
joined AS (
    SELECT
        d.created_date_only,
        d.complaint_count,
        w.precipitation_mm,
        w.temp_max_c
    FROM daily AS d
    JOIN fact_weather_daily AS w
        ON d.created_date_only = w.weather_date
),
rain_comparison AS (
    SELECT
        CASE WHEN precipitation_mm > 0 THEN 'Rainy day' ELSE 'Dry day' END AS category,
        COUNT(*) AS days,
        ROUND(AVG(complaint_count)::numeric, 1) AS avg_daily_complaints
    FROM joined
    GROUP BY CASE WHEN precipitation_mm > 0 THEN 'Rainy day' ELSE 'Dry day' END
),
temperature_comparison AS (
    SELECT
        CASE
            WHEN temp_max_c < 10 THEN 'Cold (<10C)'
            WHEN temp_max_c <= 18 THEN 'Mild (10-18C)'
            ELSE 'Warm (>18C)'
        END AS category,
        COUNT(*) AS days,
        ROUND(AVG(complaint_count)::numeric, 1) AS avg_daily_complaints
    FROM joined
    GROUP BY
        CASE
            WHEN temp_max_c < 10 THEN 'Cold (<10C)'
            WHEN temp_max_c <= 18 THEN 'Mild (10-18C)'
            ELSE 'Warm (>18C)'
        END
)
SELECT 'Rain vs dry' AS comparison, category, days, avg_daily_complaints
FROM rain_comparison
UNION ALL
SELECT 'Temperature band', category, days, avg_daily_complaints
FROM temperature_comparison
ORDER BY comparison, category;


-- ===========================================================================
-- Q8. What is the busiest hour of the day in each borough?
-- Technique: CTE + RANK() OVER (PARTITION BY borough ORDER BY count DESC).
-- Manager takeaway: shift starts and phone/field coverage can be aligned with
-- each borough's actual peak intake hour instead of a citywide assumption.
-- ===========================================================================
WITH hourly AS (
    SELECT
        b.borough_name,
        fr.created_hour,
        COUNT(*) AS complaint_count
    FROM fact_requests AS fr
    JOIN dim_borough AS b
        ON fr.borough_id = b.borough_id
    WHERE b.borough_name <> 'UNKNOWN'
    GROUP BY b.borough_name, fr.created_hour
),
ranked AS (
    SELECT
        borough_name,
        created_hour,
        complaint_count,
        RANK() OVER (
            PARTITION BY borough_name
            ORDER BY complaint_count DESC
        ) AS hour_rank
    FROM hourly
)
SELECT
    borough_name,
    created_hour,
    complaint_count,
    hour_rank
FROM ranked
WHERE hour_rank = 1
ORDER BY borough_name;
