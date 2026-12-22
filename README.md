# 🇸🇦 Saudi Arabia Data Engineering Job Market Intelligence Pipeline

![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-3.5-black?logo=apachekafka)
![Apache Spark](https://img.shields.io/badge/PySpark-3.5-orange?logo=apachespark)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-2.8-017CEE?logo=apacheairflow)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791?logo=postgresql)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)
![Power BI](https://img.shields.io/badge/Power_BI-Analytics-F2C811?logo=powerbi)

---

## 📌 Business Problem Statement

Saudi Arabia's Vision 2030 has ignited unprecedented demand for data professionals.
Yet job seekers and hiring managers lack real-time, structured intelligence on **which
skills are in demand, where hiring is concentrated, and how salaries compare by seniority**.

This pipeline solves that by collecting Data Engineering job postings daily,
processing them through a streaming architecture, and delivering
business-ready analytics tables to Power BI.

**Questions this pipeline answers:**
- What are the top 10 most demanded skills *this month*?
- Which Saudi city has the most Data Engineering jobs?
- What % of jobs require 2+ years of experience?
- Which companies are hiring the most right now?
- Is Python demand growing faster than SQL week-over-week?

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                    SAUDI JOBS INTELLIGENCE PIPELINE                  │
│                                                                     │
│  ┌──────────────┐    ┌──────────────────────┐    ┌──────────────┐  │
│  │  Web Scraper │───▶│  Kafka               │───▶│  PySpark     │  │
│  │  (Python)    │    │  saudi-jobs-raw      │    │  Streaming   │  │
│  │              │    │  saudi-jobs-processed│    │  Job         │  │
│  └──────────────┘    └──────────────────────┘    └──────┬───────┘  │
│         │                                               │          │
│  ┌──────▼──────┐                              ┌─────────▼────────┐ │
│  │  Synthetic  │                              │  MEDALLION       │ │
│  │  Fallback   │                              │  ARCHITECTURE    │ │
│  └─────────────┘                              │                  │ │
│                                               │  🥉 Bronze       │ │
│  ┌──────────────────────────────────────────▶│  Raw Parquet     │ │
│  │  Apache Airflow                           │                  │ │
│  │  ┌────────────────────────────────────┐   │  🥈 Silver       │ │
│  │  │ 06:00 dag_scrape_and_ingest       │   │  Clean + Typed   │ │
│  │  │ 07:00 dag_silver_transform        │   │                  │ │
│  │  │ 09:00 dag_gold_aggregate          │   │  🥇 Gold         │ │
│  │  └────────────────────────────────────┘   │  Aggregated      │ │
│  │                                           └─────────┬────────┘ │
│  └───────────────────────────────────────────────────  │          │
│                                                         │          │
│                                               ┌─────────▼────────┐ │
│                                               │  Power BI        │ │
│                                               │  Analytics Layer │ │
│                                               └──────────────────┘ │
└─────────────────────────────────────────────────────────────────────┘

  Data Quality: Great Expectations-style checks → Quarantine table
  Orchestration: Apache Airflow 2.8 with ExternalTaskSensor dependencies
  Storage: Parquet (partitioned) + CSV exports + PostgreSQL metadata
```

---

## 📁 Project Structure

```
saudi-jobs-pipeline/
├── docker-compose.yml              # Kafka, Zookeeper, Schema Registry, Airflow, PostgreSQL
├── requirements.txt                # All Python dependencies
├── README.md                       # This file
│
├── scraper/
│   ├── scraper.py                  # Web scraper + synthetic data generator
│   └── kafka_producer.py           # Kafka producer with retry logic
│
├── streaming/
│   └── spark_streaming_job.py      # PySpark Structured Streaming (Kafka → Bronze)
│
├── medallion/
│   ├── bronze_ingestion.py         # Bronze layer: raw append-only storage
│   ├── silver_transform.py         # Silver layer: clean, typed, deduplicated
│   └── gold_aggregate.py           # Gold layer: 4 business analytics tables
│
├── quality/
│   └── data_quality_checks.py      # DQ framework + quarantine routing
│
├── orchestration/
│   ├── dag_scrape_and_ingest.py    # DAG 1: Scrape → Kafka (daily 06:00 UTC)
│   ├── dag_silver_transform.py     # DAG 2: Bronze → Silver (daily 07:00 UTC)
│   └── dag_gold_aggregate.py       # DAG 3: Silver → Gold (daily 09:00 UTC)
│
└── analytics/
    ├── business_queries.sql        # 5 business SQL questions + bonus query
    └── powerbi_schema.md           # Power BI data model documentation
```

---

## 🚀 Setup Instructions

### Prerequisites

| Tool | Version | Installation |
|------|---------|-------------|
| Docker Desktop | 4.x | [docker.com](https://docker.com) |
| Python | 3.11 | [python.org](https://python.org) |
| Java JDK | 11 or 17 | Required for PySpark |
| Git | any | [git-scm.com](https://git-scm.com) |

### Step 1: Clone & Configure

```bash
git clone https://github.com/IAM-96/saudi-jobs-pipeline.git
cd saudi-jobs-pipeline

# Create .env file
cat > .env << EOF
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
BRONZE_PATH=data/bronze/jobs
SILVER_PATH=data/silver/jobs
GOLD_PATH=data/gold
QUARANTINE_PATH=data/quarantine/jobs
CHECKPOINT_PATH=data/checkpoints
SCRAPER_USE_SYNTHETIC=true
SCRAPER_MAX_PAGES=3
EOF
```

### Step 2: Start Infrastructure

```bash
# Start all services (Kafka, Zookeeper, Schema Registry, Airflow, PostgreSQL)
docker-compose up -d

# Wait ~60 seconds for all services to be healthy
docker-compose ps   # All services should show "Up (healthy)"

# Verify Kafka topics were created
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list
# Expected output:
#   saudi-jobs-raw
#   saudi-jobs-processed
#   saudi-jobs-quarantine
```

### Step 3: Install Python Dependencies

```bash
python -m venv venv
source venv/bin/activate     # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### Step 4: Run the Pipeline (Manual)

```bash
# Option A: Run each component individually

# 1. Scrape and publish to Kafka
python scraper/kafka_producer.py --synthetic-count 200

# 2. Run Spark Streaming (leave running in background)
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  streaming/spark_streaming_job.py &

# 3. Transform Bronze → Silver
python medallion/silver_transform.py

# 4. Run data quality checks
python quality/data_quality_checks.py

# 5. Build Gold tables
python medallion/gold_aggregate.py

# 6. Check results
ls data/gold/*/csv/    # CSV files ready for Power BI
```

### Step 5: Set Up Airflow (Automated)

```bash
# Access Airflow UI
open http://localhost:8085    # or navigate in browser
# Login: admin / admin

# Enable all three DAGs:
#   dag_scrape_and_ingest
#   dag_silver_transform
#   dag_gold_aggregate

# Trigger a manual run to test
airflow dags trigger dag_scrape_and_ingest
```

---

## 🔧 How to Run Each Component

### Run the Scraper Only

```bash
# Generate 100 synthetic job postings and print the first 3
python scraper/scraper.py

# Generate 500 jobs and publish to Kafka
python scraper/kafka_producer.py --synthetic-count 500

# Run consumer test to verify messages in Kafka
python scraper/kafka_producer.py --synthetic-count 50 --test-consumer
```

### Run PySpark Jobs

```bash
# Streaming mode (Kafka)
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,\
io.delta:delta-spark_2.12:3.1.0 \
  streaming/spark_streaming_job.py --mode stream

# Batch mode (local JSON file)
spark-submit streaming/spark_streaming_job.py \
  --mode batch \
  --input data/raw/sample_jobs.jsonl \
  --output data/bronze/batch_test
```

### Run Individual Gold Tables

```bash
# Build all Gold tables
python medallion/gold_aggregate.py

# Build only skills_demand table
python medallion/gold_aggregate.py --table skills_demand

# Available tables: skills_demand, city_demand, seniority_distribution, company_activity
```

### Run Data Quality Checks

```bash
# Standard run (warnings only)
python quality/data_quality_checks.py

# Strict mode (raises exception on any critical failure)
python quality/data_quality_checks.py --strict
```

---

## 📊 Sample Output

> The figures below are illustrative. They show the format of each output, not results from real job postings. The pipeline uses synthetic data by default.

### Bronze Layer
```
data/bronze/jobs/
├── ingestion_date=2024-07-01/
│   └── source_name=Synthetic/
│       └── part-00000.parquet   (100 records)
└── ingestion_date=2024-07-02/
    └── source_name=LinkedIn/
        └── part-00000.parquet   (47 records)
```

### Gold: `gold_skills_demand` (top 5 rows)
```
rank | skill_name | total_count | pct_of_total | wow_change_pct
-----|------------|-------------|--------------|----------------
  1  | Python     |       1,247 |        89.1% |          +7.2%
  2  | SQL        |       1,189 |        84.9% |          +0.5%
  3  | Spark      |         876 |        62.6% |          -1.3%
  4  | Azure      |         743 |        53.1% |         +12.8%
  5  | Airflow    |         691 |        49.4% |          +3.1%
```

### Gold: `gold_city_demand` (top 3 rows)
```
city    | job_count | pct_of_total | avg_salary_min_sar | top_hiring_company
--------|-----------|--------------|-------------------|--------------------
Riyadh  |       823 |        58.8% |            18,500 | Saudi Aramco
Jeddah  |       312 |        22.3% |            16,200 | Almarai
Dammam  |       198 |        14.1% |            22,000 | Saudi Aramco
```

### Data Quality Report
```
============================================================
  DATA QUALITY REPORT – Saudi Jobs Silver Layer
============================================================
  ✅  not_null.job_id              100.0%  [PASS]  failed=0
  ✅  not_null.title               100.0%  [PASS]  failed=0
  ✅  not_null.company             100.0%  [PASS]  failed=0
  ✅  not_null.posted_date         100.0%  [PASS]  failed=0
  ✅  valid_city                    97.3%  [PASS]  failed=27
  ✅  skills_not_empty              94.1%  [PASS]  failed=59
  ✅  no_future_dates              100.0%  [PASS]  failed=0
  ✅  salary_range_valid            99.1%  [PASS]  failed=9
  ✅  experience_range_valid        98.7%  [PASS]  failed=13
------------------------------------------------------------
  Overall pass rate: 98.8%
============================================================
```

---

## 🛠️ Technologies Used

| Layer | Technology | Purpose |
|-------|-----------|---------|
| Ingestion | Python 3.11, requests, BeautifulSoup | Web scraping |
| Messaging | Apache Kafka 3.5, Confluent Kafka Python | Event streaming |
| Schema | Confluent Schema Registry | Message contract management |
| Processing | PySpark 3.5, Structured Streaming | Stream processing & transformations |
| Storage | Apache Parquet, Delta Lake | Columnar storage |
| Orchestration | Apache Airflow 2.8 | DAG scheduling & monitoring |
| Quality | Custom DQ Framework (GE-style) | Data validation |
| Database | PostgreSQL 15 | Metadata & Airflow backend |
| Analytics | Power BI | Business dashboards |
| Infrastructure | Docker, Docker Compose | Local development environment |

---

## 🔑 Key Design Decisions

**Why Kafka?** Kafka decouples the scraper from all downstream consumers. If Silver
processing is slow one day, messages queue up in Kafka — nothing is lost.

**Why Parquet?** Parquet is columnar: reading a single column (e.g., `salary_min`)
only scans that column, not entire rows. For analytical queries this is 10-100x faster
than CSV/JSON.

**Why Medallion Architecture?** Each layer serves a different audience:
- **Bronze** = engineers debugging ingestion issues
- **Silver** = data analysts writing SQL
- **Gold** = business stakeholders using Power BI / Tableau

**Why Arabic text handling?** Saudi Arabia has a bilingual job market. City names
like "الرياض" and "Riyadh" refer to the same place — the normalisation map unifies them.

---

## 📈 Extending the Pipeline

```bash
# Add a new data source (e.g., Bayt.com)
# 1. Add a new scraper class in scraper/scraper.py
# 2. It automatically publishes to Kafka via kafka_producer.py
# No changes needed downstream — Kafka handles the fan-out.

# Add a new Gold table
# 1. Add a new build_gold_* function in medallion/gold_aggregate.py
# 2. Add it to GOLD_TABLES dict and build_all_gold_tables()
# 3. Airflow will pick it up on the next run

# Add a new DQ check
# 1. Add a check_* function in quality/data_quality_checks.py
# 2. Add it to the checks_to_run list in run_quality_checks()
```

---

## 👤 Author

**Ibrahim Abakar** — Data Engineer  
📧 ibrahimabkar1996@gmail.com

---

*Built as a portfolio demonstration of data engineering practices
for the Saudi Arabian job market. All data is synthetic by default.*
