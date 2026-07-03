-- ============================================================
--  Saudi Jobs Pipeline – Business Analytics SQL Queries
--  Target: Gold Layer tables (Parquet/PostgreSQL/Databricks)
--  Author: Saudi Jobs Data Engineering Team
-- ============================================================


-- ════════════════════════════════════════════════════════════
-- QUERY 1: Top 10 Most Demanded Skills This Month
-- ════════════════════════════════════════════════════════════
-- Business question: "Which technical skills should job seekers
-- in Saudi Arabia prioritise learning right now?"
--
-- Logic: Count job postings that mention each skill this month.
-- Use the gold_skills_demand table for pre-aggregated counts.
-- ────────────────────────────────────────────────────────────

SELECT
    rank,
    skill_name,
    total_count                                     AS total_postings_all_time,
    this_week_count                                 AS postings_this_week,
    last_week_count                                 AS postings_last_week,
    pct_of_total                                    AS pct_of_all_jobs,
    COALESCE(wow_change_pct, 0)                     AS week_over_week_change_pct,
    CASE
        WHEN wow_change_pct > 20  THEN '🔥 Surging'
        WHEN wow_change_pct > 5   THEN '📈 Growing'
        WHEN wow_change_pct > -5  THEN '➡️  Stable'
        WHEN wow_change_pct > -20 THEN '📉 Declining'
        ELSE                           '⚠️  Dropping'
    END                                             AS trend_label
FROM
    gold_skills_demand
WHERE
    rank <= 10
ORDER BY
    rank ASC;

/*
Expected output (sample):
rank | skill_name | total_postings | pct_of_all_jobs | trend_label
-----|------------|----------------|-----------------|------------
   1 | Python     | 1,247          | 89.1%           | 🔥 Surging
   2 | SQL        | 1,189          | 84.9%           | 📈 Growing
   3 | Spark      |   876          | 62.6%           | ➡️ Stable
   4 | Azure      |   743          | 53.1%           | 📈 Growing
   5 | Airflow    |   691          | 49.4%           | 📈 Growing
*/


-- ════════════════════════════════════════════════════════════
-- QUERY 2: Which City Has the Most Data Engineering Jobs?
-- ════════════════════════════════════════════════════════════
-- Business question: "Where in Saudi Arabia should I look for
-- work, or where should our company open a tech hub?"
-- ────────────────────────────────────────────────────────────

SELECT
    city,
    job_count,
    pct_of_total                                    AS pct_of_national_jobs,
    COALESCE(avg_salary_min, 0)                     AS avg_monthly_salary_min_sar,
    COALESCE(avg_salary_max, 0)                     AS avg_monthly_salary_max_sar,
    COALESCE(median_salary_min, 0)                  AS median_salary_sar,
    top_hiring_company,

    -- Bar chart representation (useful in text dashboards)
    REPEAT('█', CAST(job_count * 20 / MAX(job_count) OVER () AS INT))
                                                    AS visual_bar
FROM
    gold_city_demand
WHERE
    city != 'Unknown'
ORDER BY
    job_count DESC
LIMIT 10;

/*
Expected output (sample):
city    | job_count | pct_of_national | avg_salary_min | top_hiring_company
--------|-----------|-----------------|----------------|-------------------
Riyadh  |       823 | 58.8%           |     18,500 SAR | Saudi Aramco
Jeddah  |       312 | 22.3%           |     16,200 SAR | Almarai
Dammam  |       198 | 14.1%           |     22,000 SAR | Saudi Aramco
Khobar  |        47 |  3.4%           |     23,500 SAR | STC Group
Medina  |        10 |  0.7%           |     14,000 SAR | Mobily
*/


-- ════════════════════════════════════════════════════════════
-- QUERY 3: What % of Jobs Require 2+ Years of Experience?
-- ════════════════════════════════════════════════════════════
-- Business question: "Is the Saudi market accessible to fresh
-- graduates, or is it dominated by experienced hires?"
-- ────────────────────────────────────────────────────────────

WITH experience_bands AS (
    SELECT
        seniority,
        job_count,
        pct_of_total,
        avg_exp_min,

        -- Derived: minimum years typically required
        CASE seniority
            WHEN 'Junior'       THEN '0–2 years'
            WHEN 'Mid'          THEN '2–5 years'
            WHEN 'Senior'       THEN '5–8 years'
            WHEN 'Lead/Manager' THEN '8+ years'
            ELSE                     'Not specified'
        END                         AS experience_range,

        CASE
            WHEN seniority IN ('Mid', 'Senior', 'Lead/Manager') THEN 'requires_2plus'
            ELSE                                                      'entry_level'
        END                         AS experience_category
    FROM
        gold_seniority_distribution
),

summary AS (
    SELECT
        experience_category,
        SUM(job_count)                                          AS total_jobs,
        ROUND(SUM(pct_of_total), 1)                            AS pct_of_market
    FROM
        experience_bands
    GROUP BY
        experience_category
)

SELECT
    -- Main answer: % requiring 2+ years
    ROUND(
        100.0 * SUM(CASE WHEN experience_category = 'requires_2plus' THEN total_jobs ELSE 0 END)
        / SUM(total_jobs),
        1
    )                                               AS pct_requiring_2plus_years,

    SUM(CASE WHEN experience_category = 'entry_level'    THEN total_jobs ELSE 0 END)
                                                    AS entry_level_jobs,
    SUM(CASE WHEN experience_category = 'requires_2plus' THEN total_jobs ELSE 0 END)
                                                    AS experienced_jobs,
    SUM(total_jobs)                                 AS total_jobs
FROM
    summary;

-- Also show full breakdown by seniority:
SELECT
    seniority,
    job_count,
    ROUND(pct_of_total, 1)          AS pct_of_market,
    experience_range,
    ROUND(avg_exp_min, 1)           AS avg_min_exp_years
FROM
    experience_bands
ORDER BY
    CASE seniority
        WHEN 'Junior'       THEN 1
        WHEN 'Mid'          THEN 2
        WHEN 'Senior'       THEN 3
        WHEN 'Lead/Manager' THEN 4
        ELSE 5
    END;

/*
Expected output:
pct_requiring_2plus_years | entry_level_jobs | experienced_jobs | total_jobs
--------------------------|-----------------|------------------|----------
                     74.5% |            352  |           1,028  |     1,380

seniority    | pct_of_market | experience_range | avg_min_exp_years
-------------|---------------|-----------------|-------------------
Junior       |         25.5% | 0–2 years        |              0.8
Mid          |         49.7% | 2–5 years        |              3.1
Senior       |         19.6% | 5–8 years        |              6.2
Lead/Manager |          5.2% | 8+ years         |              9.7
*/


-- ════════════════════════════════════════════════════════════
-- QUERY 4: Which Companies Are Hiring the Most?
-- ════════════════════════════════════════════════════════════
-- Business question: "Which organizations should I target for
-- my Data Engineering job applications this month?"
-- ────────────────────────────────────────────────────────────

SELECT
    ROW_NUMBER() OVER (ORDER BY posting_count DESC)     AS hiring_rank,
    company,
    posting_count,
    ROUND(pct_of_total, 2)                              AS pct_of_all_postings,
    ROUND(avg_exp_min_required, 1)                      AS avg_exp_required_years,
    COALESCE(avg_salary_min, 0)                         AS avg_salary_min_sar,
    most_hired_seniority,

    -- Format skills array for display (pipe-separated in SQL)
    ARRAY_TO_STRING(top_skills, ' | ')                  AS top_3_skills,

    -- Format cities
    ARRAY_TO_STRING(cities_hiring_in, ', ')             AS hiring_locations,

    -- Classify company type
    CASE
        WHEN company IN ('Saudi Aramco', 'SABIC', 'Almarai') THEN 'Industry Giant'
        WHEN company ILIKE '%bank%' OR company ILIKE '%financial%' THEN 'Finance'
        WHEN company ILIKE '%STC%' OR company ILIKE '%Mobily%' OR company ILIKE '%Zain%' THEN 'Telecom'
        WHEN company ILIKE '%Accenture%' OR company ILIKE '%IBM%' OR company ILIKE '%Deloitte%'
             OR company ILIKE '%PwC%' THEN 'Consulting'
        WHEN company IN ('NEOM', 'Vision 2030 Delivery Unit', 'Elm Company') THEN 'Gov/Vision 2030'
        ELSE 'Tech/Other'
    END                                                 AS company_type
FROM
    gold_company_activity
ORDER BY
    posting_count DESC
LIMIT 20;

/*
Expected output (sample):
rank | company          | posting_count | avg_exp_required | most_hired_seniority
-----|------------------|---------------|-----------------|---------------------
   1 | Saudi Aramco     |           143 |             4.2  | Mid
   2 | NEOM             |           112 |             5.8  | Senior
   3 | STC Group        |            98 |             3.1  | Mid
   4 | Riyad Bank       |            87 |             4.5  | Mid
   5 | Accenture Saudi  |            76 |             3.8  | Mid
*/


-- ════════════════════════════════════════════════════════════
-- QUERY 5: Week-Over-Week Trend: Python vs SQL Demand
-- ════════════════════════════════════════════════════════════
-- Business question: "Are the two most essential data skills
-- growing, stable, or declining in Saudi Arabia?"
-- ────────────────────────────────────────────────────────────

WITH python_vs_sql AS (
    SELECT
        skill_name,
        total_count,
        this_week_count,
        last_week_count,
        wow_change_pct,
        pct_of_total
    FROM
        gold_skills_demand
    WHERE
        LOWER(skill_name) IN ('python', 'sql')
)

SELECT
    skill_name,
    total_count                         AS total_postings_all_time,
    pct_of_total                        AS pct_of_all_jobs,
    this_week_count                     AS week_1_count,
    last_week_count                     AS week_2_count,
    wow_change_pct                      AS week_over_week_change_pct,

    -- Trend narrative
    CASE
        WHEN wow_change_pct > 10  THEN CONCAT('Growing +', ROUND(wow_change_pct, 1), '% vs last week')
        WHEN wow_change_pct > 0   THEN CONCAT('Slightly up +', ROUND(wow_change_pct, 1), '%')
        WHEN wow_change_pct = 0   THEN 'Flat'
        WHEN wow_change_pct > -10 THEN CONCAT('Slightly down ', ROUND(wow_change_pct, 1), '%')
        ELSE                           CONCAT('Declining ', ROUND(wow_change_pct, 1), '% vs last week')
    END                                 AS trend_narrative,

    -- Who is winning?
    CASE
        WHEN skill_name = 'Python'
             AND this_week_count > (SELECT this_week_count FROM python_vs_sql WHERE skill_name = 'SQL')
        THEN '🏆 Leading'
        WHEN skill_name = 'SQL'
             AND this_week_count > (SELECT this_week_count FROM python_vs_sql WHERE skill_name = 'Python')
        THEN '🏆 Leading'
        ELSE '📊 Runner-up'
    END                                 AS competitive_position
FROM
    python_vs_sql
ORDER BY
    total_count DESC;

/*
Expected output:
skill_name | total_postings | pct_of_all_jobs | week_1 | week_2 | wow_change | trend_narrative
-----------|----------------|-----------------|--------|--------|------------|------------------
Python     |          1,247 |           89.1% |    387 |    361 |      +7.2% | Growing +7.2% vs last week
SQL        |          1,189 |           84.9% |    370 |    368 |      +0.5% | Slightly up +0.5%
*/


-- ════════════════════════════════════════════════════════════
-- BONUS: Salary Competitiveness by Skill
-- ════════════════════════════════════════════════════════════
-- Which skills command the highest salaries in KSA?
-- (requires joining Silver with skills exploded)
-- ────────────────────────────────────────────────────────────

SELECT
    skill,
    COUNT(*)                            AS job_count,
    ROUND(AVG(salary_min), 0)           AS avg_salary_min_sar,
    ROUND(AVG(salary_max), 0)           AS avg_salary_max_sar,
    ROUND(AVG(salary_max) - AVG(salary_min), 0)
                                        AS avg_salary_range,
    MIN(salary_min)                     AS min_salary_seen,
    MAX(salary_max)                     AS max_salary_seen
FROM (
    SELECT
        EXPLODE(skills_array)   AS skill,
        salary_min,
        salary_max
    FROM
        silver_jobs   -- join against Silver for salary data
    WHERE
        salary_min IS NOT NULL
        AND salary_max IS NOT NULL
) skills_with_salary
GROUP BY
    skill
HAVING
    COUNT(*) >= 10   -- only skills with meaningful sample size
ORDER BY
    avg_salary_max_sar DESC
LIMIT 15;
