# Power BI Data Model – Saudi Jobs Pipeline

## Overview

The Power BI model connects directly to the **Gold layer** Parquet files
(or a SQL view on top of them). Four fact/dimension tables with star-schema
relationships enable fast slicing and filtering across all visuals.

---

## Entity-Relationship Diagram (ASCII)

```
                        ┌─────────────────────────────┐
                        │      DIM_DATE               │
                        │─────────────────────────────│
                        │ PK  date_key       (DATE)   │
                        │     year           (INT)    │
                        │     month          (INT)    │
                        │     week_of_year   (INT)    │
                        │     day_of_week    (INT)    │
                        │     quarter        (INT)    │
                        │     is_weekend     (BOOL)   │
                        └──────────────┬──────────────┘
                                       │ 1
                                       │
              ┌────────────────────────┼──────────────────────────┐
              │                        │                          │
              │ N                      │ N                        │ N
┌─────────────┴──────────┐  ┌─────────┴──────────────┐  ┌───────┴────────────────┐
│  GOLD_SKILLS_DEMAND    │  │  GOLD_CITY_DEMAND      │  │  GOLD_SENIORITY_DIST   │
│────────────────────────│  │────────────────────────│  │────────────────────────│
│ PK  skill_name (STR)   │  │ PK  city      (STR)    │  │ PK  seniority (STR)    │
│     total_count (INT)  │  │     job_count  (INT)   │  │     job_count  (INT)   │
│     pct_of_total(FLT)  │  │     pct_of_total(FLT) │  │     pct_of_total(FLT) │
│     this_week_count    │  │     avg_salary_min(FLT)│  │     avg_salary_min(FLT)│
│     last_week_count    │  │     avg_salary_max(FLT)│  │     avg_salary_max(FLT)│
│     wow_change_pct(FLT)│  │     median_salary(FLT) │  │     avg_exp_min (FLT)  │
│     rank (INT)         │  │     top_hiring_company │  │     avg_exp_max (FLT)  │
│     FK  date_key (DATE)│  │     FK date_key (DATE) │  │     top_skills (STR[]) │
└────────────────────────┘  └────────────────────────┘  │     FK date_key (DATE) │
                                                         └────────────────────────┘
                                    │
                                    │ (All Gold tables also
                                    │  relate to GOLD_COMPANY_ACTIVITY)
                                    │
              ┌─────────────────────┴──────────────────────┐
              │          GOLD_COMPANY_ACTIVITY              │
              │─────────────────────────────────────────────│
              │ PK  company              (STRING)           │
              │     posting_count        (INT)              │
              │     pct_of_total         (FLOAT)            │
              │     avg_exp_min_required (FLOAT)            │
              │     avg_salary_min       (FLOAT)            │
              │     most_hired_seniority (STRING)           │
              │     top_skills           (STRING – joined)  │
              │     cities_hiring_in     (STRING – joined)  │
              │ FK  date_key             (DATE)             │
              └─────────────────────────────────────────────┘
```

---

## Table Definitions

### 1. `gold_skills_demand` — Skills Frequency Table

| Column | Type | Description |
|--------|------|-------------|
| `skill_name` | String | PK – canonical skill name (e.g., "Python") |
| `total_count` | Integer | Total job postings mentioning this skill |
| `pct_of_total` | Float | % of all jobs requiring this skill |
| `this_week_count` | Integer | Postings in the last 7 days |
| `last_week_count` | Integer | Postings 8–14 days ago |
| `wow_change_pct` | Float | Week-over-week change % |
| `rank` | Integer | Demand rank (1 = most demanded) |

**Key Measures (DAX):**
```dax
Top Skill = TOPN(1, gold_skills_demand, [total_count])

WoW Trend = 
VAR thisWeek = SUM(gold_skills_demand[this_week_count])
VAR lastWeek = SUM(gold_skills_demand[last_week_count])
RETURN
    IF(lastWeek > 0, DIVIDE(thisWeek - lastWeek, lastWeek) * 100, BLANK())
```

---

### 2. `gold_city_demand` — Geographic Demand Table

| Column | Type | Description |
|--------|------|-------------|
| `city` | String | PK – canonical city name |
| `job_count` | Integer | Total postings in this city |
| `pct_of_total` | Float | % of national total |
| `avg_salary_min` | Float | Average minimum monthly salary (SAR) |
| `avg_salary_max` | Float | Average maximum monthly salary (SAR) |
| `median_salary_min` | Float | Median minimum salary |
| `top_hiring_company` | String | Most active employer in this city |

**Used in:** Map visual (lat/lon lookup via reference table), bar chart by city.

**DAX:**
```dax
Avg Salary Midpoint = 
DIVIDE(
    SUM(gold_city_demand[avg_salary_min]) + SUM(gold_city_demand[avg_salary_max]),
    2
)
```

---

### 3. `gold_seniority_distribution` — Seniority Breakdown

| Column | Type | Description |
|--------|------|-------------|
| `seniority` | String | PK – Junior / Mid / Senior / Lead/Manager |
| `job_count` | Integer | Number of jobs at this seniority |
| `pct_of_total` | Float | % of total market |
| `avg_salary_min` | Float | Average lower bound salary |
| `avg_salary_max` | Float | Average upper bound salary |
| `avg_exp_min` | Float | Average minimum experience required |
| `avg_exp_max` | Float | Average maximum experience required |
| `top_skills` | String[] | Top 5 skills for this seniority |

**Used in:** Donut chart, salary range bar chart, skills heatmap by seniority.

---

### 4. `gold_company_activity` — Company Hiring Table

| Column | Type | Description |
|--------|------|-------------|
| `company` | String | PK – Company name |
| `posting_count` | Integer | Total job postings |
| `pct_of_total` | Float | Market share of postings |
| `avg_exp_min_required` | Float | Average experience requirement |
| `avg_salary_min` | Float | Average min salary offered |
| `most_hired_seniority` | String | Most common seniority level |
| `top_skills` | String | Pipe-separated top 3 skills |
| `cities_hiring_in` | String | Comma-separated cities |

---

### 5. `DIM_DATE` — Date Dimension (Calendar Table)

Generated via DAX or Python. Links all Gold tables via `date_key`.

```dax
DIM_DATE = 
ADDCOLUMNS(
    CALENDAR(DATE(2024,1,1), DATE(2025,12,31)),
    "Year",         YEAR([Date]),
    "Month",        MONTH([Date]),
    "Month Name",   FORMAT([Date], "MMMM"),
    "Quarter",      QUARTER([Date]),
    "Week Number",  WEEKNUM([Date]),
    "Day of Week",  WEEKDAY([Date]),
    "Is Weekend",   IF(WEEKDAY([Date]) IN {1,7}, TRUE, FALSE)
)
```

---

## Suggested Power BI Report Pages

### Page 1: Executive Dashboard
- KPI cards: Total jobs, Avg salary, Most demanded skill, Top city
- Line chart: Weekly job posting trend
- Donut: Seniority distribution
- Map: Jobs by city (bubble size = count)

### Page 2: Skills Intelligence
- Bar chart: Top 20 skills by demand (with WoW change indicator)
- Scatter plot: Skill demand vs WoW change (find "rising stars")
- Table: Full skill ranking with trend arrows

### Page 3: Geographic Analysis
- Filled map: Saudi Arabia regions colored by job density
- Bar chart: Top cities with salary comparison
- Table: City vs top company vs avg salary

### Page 4: Company Intelligence
- Treemap: Companies by posting count
- Bar chart: Top 20 companies
- Table: Company details with skills and experience

### Page 5: Career Path Guide
- Seniority progression chart (Junior → Lead)
- Salary band comparison by seniority
- Top skills per seniority level (heatmap)

---

## Data Refresh Settings

| Setting | Value |
|---------|-------|
| Refresh frequency | Daily at 09:30 UTC (after Gold DAG completes) |
| Data source | Parquet files in `data/gold/` or PostgreSQL views |
| Incremental refresh | Enabled (partition by `date_key`) |
| Row-level security | Not required (public market data) |

---

## Connection Setup (DirectQuery via PostgreSQL)

```sql
-- Create SQL views on top of Parquet (via DuckDB or Spark SQL)
CREATE OR REPLACE VIEW gold_skills_demand AS
    SELECT * FROM read_parquet('data/gold/skills_demand/parquet/*.parquet');

CREATE OR REPLACE VIEW gold_city_demand AS
    SELECT * FROM read_parquet('data/gold/city_demand/parquet/*.parquet');

CREATE OR REPLACE VIEW gold_seniority_distribution AS
    SELECT * FROM read_parquet('data/gold/seniority_distribution/parquet/*.parquet');

CREATE OR REPLACE VIEW gold_company_activity AS
    SELECT * FROM read_parquet('data/gold/company_activity/parquet/*.parquet');
```
