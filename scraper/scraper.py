"""
scraper.py – Saudi Arabia Data Engineering Job Scraper
======================================================
Scrapes public job listings for Data Engineering roles in Saudi Arabia.
Falls back to realistic synthetic data generation when live scraping is
blocked or returns no results.

Usage (standalone):
    python scraper/scraper.py

Environment variables (optional):
    SCRAPER_USE_SYNTHETIC=true   Force synthetic data (useful in CI)
    SCRAPER_MAX_PAGES=5          Max pages to scrape per source
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import re
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from typing import Generator

import requests
from bs4 import BeautifulSoup
from fake_useragent import UserAgent
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_exponential

# ── Configure structured logging ────────────────────────────────────────────
logger.remove()
logger.add(
    "logs/scraper_{time:YYYY-MM-DD}.log",
    rotation="1 day",
    retention="7 days",
    level="INFO",
    format="{time:YYYY-MM-DD HH:mm:ss} | {level} | {message}",
)
logger.add(lambda msg: print(msg, end=""), level="INFO")

# ── Constants ────────────────────────────────────────────────────────────────
USE_SYNTHETIC: bool = os.getenv("SCRAPER_USE_SYNTHETIC", "false").lower() == "true"
MAX_PAGES: int = int(os.getenv("SCRAPER_MAX_PAGES", "3"))
REQUEST_DELAY: float = float(os.getenv("SCRAPER_REQUEST_DELAY", "2.0"))

# Saudi city names (Arabic → English mapping handled downstream)
SAUDI_CITIES: list[str] = [
    "Riyadh", "Jeddah", "Dammam", "Khobar", "Mecca",
    "Medina", "Abha", "Tabuk", "Najran", "Hail",
    "الرياض", "جدة", "الدمام", "الخبر", "مكة المكرمة",
    "المدينة المنورة", "أبها", "تبوك", "نجران", "حائل",
]

# Skills pool for synthetic data + extraction regex
SKILL_KEYWORDS: list[str] = [
    "Python", "SQL", "Spark", "Kafka", "Airflow", "dbt",
    "Azure", "AWS", "GCP", "Databricks", "Snowflake", "Power BI",
    "Tableau", "Hadoop", "Hive", "Docker", "Kubernetes", "Git",
    "Scala", "Java", "PySpark", "Delta Lake", "Terraform",
    "PostgreSQL", "MySQL", "MongoDB", "Redis", "Elasticsearch",
    "Pandas", "NumPy", "scikit-learn", "TensorFlow", "MLflow",
    "Data Vault", "Dimensional Modeling", "Star Schema", "ETL", "ELT",
]

# Companies operating in Saudi Arabia
COMPANIES: list[str] = [
    "Saudi Aramco", "SABIC", "STC Group", "Mobily", "Zain KSA",
    "Riyad Bank", "Al Rajhi Bank", "SABB", "NCB", "Alinma Bank",
    "Accenture Saudi Arabia", "IBM KSA", "Oracle Saudi Arabia",
    "Microsoft Saudi Arabia", "Google Cloud KSA", "Amazon KSA",
    "Deloitte Saudi Arabia", "PwC Saudi Arabia", "McKinsey KSA",
    "NEOM", "Vision 2030 Delivery Unit", "Elm Company",
    "Takamol Holding", "Taqnia", "Al-Faisaliah Group",
    "Almarai", "Extra", "Noon Saudi Arabia", "Jarir Bookstore",
]

JOB_TITLES: list[str] = [
    "Data Engineer", "Senior Data Engineer", "Lead Data Engineer",
    "Data Engineering Manager", "Staff Data Engineer",
    "Azure Data Engineer", "AWS Data Engineer", "GCP Data Engineer",
    "Big Data Engineer", "Cloud Data Engineer",
    "Data Platform Engineer", "DataOps Engineer",
    "ETL Developer", "Data Architect", "Analytics Engineer",
    "Data Infrastructure Engineer", "Streaming Data Engineer",
    "MLOps Engineer", "Data Pipeline Engineer",
    "مهندس بيانات", "مهندس بيانات أول", "مهندس منصة البيانات",
]


# ── Data Model ───────────────────────────────────────────────────────────────


@dataclass
class JobPosting:
    """Represents a single job posting record."""

    job_id: str
    title: str
    company: str
    location: str
    description: str
    required_skills: list[str]
    experience_years_min: int
    experience_years_max: int
    salary_min: float | None
    salary_max: float | None
    currency: str
    posted_date: str        # ISO-8601
    scraped_at: str         # ISO-8601
    source_url: str
    source_name: str
    is_synthetic: bool = False
    raw_html: str = field(default="", repr=False)

    def to_json(self) -> str:
        """Serialise to JSON string for Kafka."""
        return json.dumps(asdict(self), ensure_ascii=False, default=str)

    @staticmethod
    def generate_id(title: str, company: str, posted_date: str) -> str:
        """Deterministic ID to enable deduplication."""
        key = f"{title.lower()}-{company.lower()}-{posted_date}"
        return hashlib.md5(key.encode()).hexdigest()


# ── HTTP helpers ─────────────────────────────────────────────────────────────


class HTTPClient:
    """Thin requests wrapper with rotating user-agents and retry logic."""

    def __init__(self) -> None:
        self._ua = UserAgent()
        self._session = requests.Session()

    def _headers(self) -> dict[str, str]:
        return {
            "User-Agent": self._ua.random,
            "Accept-Language": "en-US,en;q=0.9,ar;q=0.8",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        }

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        reraise=True,
    )
    def get(self, url: str, **kwargs) -> requests.Response:
        """GET with automatic retry on transient failures."""
        logger.debug(f"GET {url}")
        response = self._session.get(url, headers=self._headers(), timeout=15, **kwargs)
        response.raise_for_status()
        time.sleep(REQUEST_DELAY + random.uniform(0, 1))
        return response


# ── Parsers ──────────────────────────────────────────────────────────────────


def _extract_skills(text: str) -> list[str]:
    """Extract known skill keywords from free text (case-insensitive)."""
    found = []
    text_lower = text.lower()
    for skill in SKILL_KEYWORDS:
        if skill.lower() in text_lower:
            found.append(skill)
    return list(dict.fromkeys(found))   # preserve order, remove duplicates


def _parse_experience(text: str) -> tuple[int, int]:
    """Parse experience range like '3-5 years' or '5+ years'."""
    patterns = [
        r"(\d+)\s*[-–]\s*(\d+)\s*(?:years?|سنوات?|سنة)",
        r"(\d+)\+\s*(?:years?|سنوات?|سنة)",
        r"(\d+)\s*(?:years?|سنوات?|سنة)",
    ]
    for pat in patterns:
        m = re.search(pat, text, re.IGNORECASE)
        if m:
            lo = int(m.group(1))
            hi = int(m.group(2)) if len(m.groups()) > 1 else lo + 2
            return lo, hi
    return 0, 0


def _parse_salary(text: str) -> tuple[float | None, float | None]:
    """Extract salary range from text (SAR or USD)."""
    m = re.search(
        r"(?:SAR|ريال|USD|\$)\s*([\d,]+)\s*[-–]\s*([\d,]+)",
        text, re.IGNORECASE
    )
    if m:
        lo = float(m.group(1).replace(",", ""))
        hi = float(m.group(2).replace(",", ""))
        return lo, hi
    return None, None


# ── Live Scraper (LinkedIn-style HTML structure) ──────────────────────────────


class LinkedInScraper:
    """
    Scrapes job listings using LinkedIn's public job search pages.
    Note: LinkedIn may block scraping – synthetic fallback is used in that case.
    """

    BASE_URL = "https://www.linkedin.com/jobs/search/"

    def __init__(self, client: HTTPClient) -> None:
        self._client = client

    def search(self, keyword: str = "Data Engineer", location: str = "Saudi Arabia",
               max_pages: int = MAX_PAGES) -> Generator[JobPosting, None, None]:
        """Yield JobPosting objects from search results."""
        for page in range(max_pages):
            start = page * 25
            params = {
                "keywords": keyword,
                "location": location,
                "start": start,
                "f_TPR": "r86400",   # posted in last 24 hours
            }
            try:
                response = self._client.get(self.BASE_URL, params=params)
                soup = BeautifulSoup(response.text, "lxml")
                cards = soup.find_all("div", class_=re.compile(r"base-card"))

                if not cards:
                    logger.warning(f"No cards found on page {page + 1}. Stopping.")
                    break

                for card in cards:
                    posting = self._parse_card(card, response.url)
                    if posting:
                        yield posting

                logger.info(f"Scraped page {page + 1} — found {len(cards)} listings")

            except requests.RequestException as exc:
                logger.error(f"Request failed (page {page + 1}): {exc}")
                break

    def _parse_card(self, card, source_url: str) -> JobPosting | None:
        """Parse a single job card element."""
        try:
            title_el = card.find("h3", class_=re.compile(r"base-search-card__title"))
            company_el = card.find("h4", class_=re.compile(r"base-search-card__subtitle"))
            location_el = card.find("span", class_=re.compile(r"job-search-card__location"))
            date_el = card.find("time")

            if not (title_el and company_el):
                return None

            title = title_el.get_text(strip=True)
            company = company_el.get_text(strip=True)
            location = location_el.get_text(strip=True) if location_el else "Saudi Arabia"
            posted_date = date_el.get("datetime", datetime.utcnow().date().isoformat()) if date_el else datetime.utcnow().date().isoformat()

            # Job description not available on list view – use title for skill extraction
            skills = _extract_skills(title)
            exp_min, exp_max = _parse_experience(title)
            salary_min, salary_max = None, None

            return JobPosting(
                job_id=JobPosting.generate_id(title, company, posted_date),
                title=title,
                company=company,
                location=location,
                description="",
                required_skills=skills,
                experience_years_min=exp_min,
                experience_years_max=exp_max,
                salary_min=salary_min,
                salary_max=salary_max,
                currency="SAR",
                posted_date=posted_date,
                scraped_at=datetime.utcnow().isoformat(),
                source_url=source_url,
                source_name="LinkedIn",
                is_synthetic=False,
            )
        except Exception as exc:
            logger.warning(f"Failed to parse card: {exc}")
            return None


# ── Synthetic Data Generator ─────────────────────────────────────────────────


class SyntheticJobGenerator:
    """
    Generates realistic-looking synthetic Saudi job postings.
    Used when live scraping is blocked or unavailable.
    Distributions mirror actual KSA market trends.
    """

    SENIORITY_WEIGHTS = {
        "Junior": 0.25,
        "Mid": 0.50,
        "Senior": 0.20,
        "Lead/Manager": 0.05,
    }

    EXPERIENCE_MAP = {
        "Junior":       (0, 2),
        "Mid":          (2, 5),
        "Senior":       (5, 8),
        "Lead/Manager": (8, 15),
    }

    SALARY_MAP_SAR = {
        "Junior":       (8_000,  15_000),
        "Mid":          (15_000, 30_000),
        "Senior":       (30_000, 55_000),
        "Lead/Manager": (50_000, 90_000),
    }

    SKILL_COMBOS = [
        ["Python", "SQL", "Airflow", "dbt", "PostgreSQL"],
        ["Python", "Spark", "Kafka", "Delta Lake", "Databricks"],
        ["Azure", "Python", "Data Factory", "Synapse", "Power BI"],
        ["AWS", "Python", "Glue", "Redshift", "Athena"],
        ["GCP", "BigQuery", "Python", "Dataflow", "Looker"],
        ["Python", "SQL", "Snowflake", "dbt", "Tableau"],
        ["Spark", "Scala", "Kafka", "Hive", "Hadoop"],
        ["Python", "Docker", "Kubernetes", "Airflow", "PostgreSQL"],
        ["Python", "SQL", "ETL", "Power BI", "Azure"],
        ["Python", "Kafka", "Flink", "Elasticsearch", "Redis"],
    ]

    def generate(self, count: int = 50) -> Generator[JobPosting, None, None]:
        """Yield `count` synthetic job postings."""
        logger.info(f"Generating {count} synthetic job postings …")
        for i in range(count):
            level = random.choices(
                list(self.SENIORITY_WEIGHTS.keys()),
                weights=list(self.SENIORITY_WEIGHTS.values()),
            )[0]

            exp_min, exp_max = self.EXPERIENCE_MAP[level]
            exp_min_val = random.randint(exp_min, max(exp_min, exp_max - 1))
            exp_max_val = exp_min_val + random.randint(1, 3)

            sal_min, sal_max = self.SALARY_MAP_SAR[level]
            has_salary = random.random() < 0.55   # 55% of postings show salary
            salary_lo = round(random.uniform(sal_min, sal_max * 0.7)) if has_salary else None
            salary_hi = round(salary_lo * random.uniform(1.2, 1.6)) if salary_lo else None

            city = random.choice(SAUDI_CITIES)
            company = random.choice(COMPANIES)
            skills = random.choice(self.SKILL_COMBOS) + random.sample(
                [s for s in SKILL_KEYWORDS if s not in self.SKILL_COMBOS[0]], k=random.randint(0, 3)
            )
            skills = list(dict.fromkeys(skills))   # deduplicate

            # Title construction
            prefixes = {
                "Junior": ["Junior", "Entry-Level", "Associate"],
                "Mid": ["", "Mid-Level", ""],
                "Senior": ["Senior", "Sr.", "Principal"],
                "Lead/Manager": ["Lead", "Staff", "Data Engineering Manager"],
            }
            prefix = random.choice(prefixes[level])
            base_title = random.choice(["Data Engineer", "Analytics Engineer", "DataOps Engineer",
                                        "Data Platform Engineer", "Streaming Data Engineer"])
            title = f"{prefix} {base_title}".strip()

            # Posting date (last 30 days, weighted towards recent)
            days_ago = int(random.expovariate(0.15))
            days_ago = min(days_ago, 30)
            posted_date = (datetime.utcnow() - timedelta(days=days_ago)).date().isoformat()

            description = self._generate_description(title, company, city, skills,
                                                      exp_min_val, exp_max_val, salary_lo, salary_hi)

            yield JobPosting(
                job_id=str(uuid.uuid4()),
                title=title,
                company=company,
                location=city,
                description=description,
                required_skills=skills[:8],    # cap at 8
                experience_years_min=exp_min_val,
                experience_years_max=exp_max_val,
                salary_min=salary_lo,
                salary_max=salary_hi,
                currency="SAR",
                posted_date=posted_date,
                scraped_at=datetime.utcnow().isoformat(),
                source_url="https://synthetic.example.com/jobs",
                source_name="Synthetic",
                is_synthetic=True,
            )

    @staticmethod
    def _generate_description(title: str, company: str, city: str,
                               skills: list[str], exp_min: int, exp_max: int,
                               salary_lo: float | None, salary_hi: float | None) -> str:
        """Generate a realistic-sounding job description."""
        skills_str = ", ".join(skills[:6])
        salary_part = (
            f"Salary: SAR {int(salary_lo):,} – {int(salary_hi):,} per month."
            if salary_lo else "Salary: Competitive, based on experience."
        )
        return (
            f"{company} is looking for a talented {title} to join our Data & Analytics team "
            f"in {city}, Saudi Arabia.\n\n"
            f"Requirements:\n"
            f"- {exp_min}–{exp_max} years of experience in data engineering\n"
            f"- Strong proficiency in: {skills_str}\n"
            f"- Experience with cloud platforms (AWS/Azure/GCP)\n"
            f"- Bachelor's degree in Computer Science, Engineering, or related field\n"
            f"- Familiarity with Agile/Scrum methodologies\n\n"
            f"Responsibilities:\n"
            f"- Design and build scalable data pipelines\n"
            f"- Maintain and optimize ETL/ELT workflows\n"
            f"- Collaborate with data scientists and analysts\n"
            f"- Ensure data quality and governance\n\n"
            f"{salary_part}\n"
            f"Location: {city}, Saudi Arabia | Type: Full-time\n"
            f"Vision 2030 aligned role – Saudi nationals encouraged to apply."
        )


# ── Main entry point ─────────────────────────────────────────────────────────


def scrape_jobs(use_synthetic: bool = USE_SYNTHETIC,
                synthetic_count: int = 100) -> list[JobPosting]:
    """
    Main scraping function.
    Returns a list of JobPosting objects from live scraping or synthetic generation.
    """
    os.makedirs("logs", exist_ok=True)
    jobs: list[JobPosting] = []

    if not use_synthetic:
        logger.info("Starting live scrape from LinkedIn …")
        client = HTTPClient()
        scraper = LinkedInScraper(client)
        try:
            for job in scraper.search(max_pages=MAX_PAGES):
                jobs.append(job)
            logger.info(f"Live scrape complete: {len(jobs)} jobs collected")
        except Exception as exc:
            logger.warning(f"Live scrape failed ({exc}). Falling back to synthetic data.")
            use_synthetic = True

    if use_synthetic or len(jobs) == 0:
        logger.info(f"Using synthetic data generator (count={synthetic_count})")
        generator = SyntheticJobGenerator()
        jobs = list(generator.generate(count=synthetic_count))
        logger.info(f"Synthetic generation complete: {len(jobs)} jobs")

    logger.info(f"Total jobs ready for ingestion: {len(jobs)}")
    return jobs


if __name__ == "__main__":
    postings = scrape_jobs(use_synthetic=True, synthetic_count=50)
    for p in postings[:3]:
        print(json.dumps(json.loads(p.to_json()), indent=2, ensure_ascii=False))
    print(f"\n✅ Generated {len(postings)} job postings")
