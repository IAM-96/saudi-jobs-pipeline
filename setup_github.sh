#!/bin/bash
# ============================================================
#  setup_github.sh – Publish saudi-jobs-pipeline to GitHub
#  Run this once from your Terminal:
#    bash setup_github.sh
# ============================================================

set -e   # exit immediately on any error

PROJECT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_NAME="saudi-jobs-pipeline"
GITHUB_USER=""   # ← سيتم اكتشافه تلقائياً من gh CLI

echo ""
echo "🚀  Saudi Jobs Pipeline – GitHub Setup"
echo "======================================="
echo "📁  Project: $PROJECT_DIR"
echo ""

# ── 0. Prerequisites check ────────────────────────────────────────────────────
echo "🔍  Checking prerequisites..."

if ! command -v git &>/dev/null; then
    echo "❌  git is not installed. Install from https://git-scm.com"
    exit 1
fi

if ! command -v gh &>/dev/null; then
    echo "❌  GitHub CLI (gh) is not installed."
    echo "    Install with: brew install gh"
    echo "    Then run: gh auth login"
    exit 1
fi

if ! gh auth status &>/dev/null; then
    echo "⚠️   Not logged in to GitHub CLI. Running: gh auth login"
    gh auth login
fi

GITHUB_USER=$(gh api user --jq '.login')
echo "✅  Logged in as: $GITHUB_USER"

# ── 1. Clean any partial git state ───────────────────────────────────────────
cd "$PROJECT_DIR"

if [ -d ".git" ]; then
    echo ""
    echo "⚠️   Found existing .git directory – removing to start fresh..."
    rm -rf .git
fi

# ── 2. Init git repo ─────────────────────────────────────────────────────────
echo ""
echo "📝  Initializing git repository..."
git init -b main
git config user.name "$(gh api user --jq '.name // .login')"
git config user.email "$(gh api user --jq '.email // "ibrahimabkar1996@gmail.com"')"

# ── 3. Stage all files ────────────────────────────────────────────────────────
echo "📦  Staging files..."
git add .
echo "    Files staged:"
git status --short

# ── 4. Initial commit ─────────────────────────────────────────────────────────
echo ""
echo "💾  Creating initial commit..."
git commit -m "🚀 Initial commit – Saudi Arabia Data Engineering Job Market Intelligence Pipeline

Features:
- Web scraper with synthetic data fallback
- PySpark Structured Streaming (Kafka → Bronze)
- Medallion Architecture: Bronze / Silver / Gold layers
- Data Quality Framework with quarantine routing
- Apache Airflow DAGs with ExternalTaskSensor dependencies
- 5 business SQL analytics queries
- Power BI star schema documentation
- Docker Compose: Kafka, Zookeeper, Schema Registry, Airflow, PostgreSQL

Stack: Python 3.11 | PySpark 3.5 | Kafka 3.5 | Airflow 2.8 | Parquet | Docker
#Vision2030 #SaudiArabia #DataEngineering"

# ── 5. Create GitHub repo ─────────────────────────────────────────────────────
echo ""
echo "🌐  Creating GitHub repository: $GITHUB_USER/$REPO_NAME ..."

gh repo create "$REPO_NAME" \
    --public \
    --description "🇸🇦 Real-time Saudi Arabia Data Engineering job market intelligence pipeline: Kafka → PySpark Streaming → Medallion Lakehouse → Power BI" \
    --homepage "https://github.com/$GITHUB_USER/$REPO_NAME" \
    --source=. \
    --remote=origin \
    --push

# ── 6. Set repo topics/labels ─────────────────────────────────────────────────
echo ""
echo "🏷️   Adding topics..."
gh repo edit "$REPO_NAME" \
    --add-topic "data-engineering" \
    --add-topic "apache-kafka" \
    --add-topic "pyspark" \
    --add-topic "apache-airflow" \
    --add-topic "medallion-architecture" \
    --add-topic "saudi-arabia" \
    --add-topic "vision-2030" \
    --add-topic "python" \
    --add-topic "docker" \
    --add-topic "power-bi" 2>/dev/null || true

# ── 7. Done ───────────────────────────────────────────────────────────────────
echo ""
echo "=============================================="
echo "  ✅  Published successfully!"
echo "=============================================="
echo ""
echo "  🔗  Repository URL:"
echo "      https://github.com/$GITHUB_USER/$REPO_NAME"
echo ""
echo "  📋  Next steps:"
echo "      1. Open the URL above and verify everything looks good"
echo "      2. Add a profile README pinning this repo"
echo "      3. Share on LinkedIn with #DataEngineering #Vision2030"
echo ""
