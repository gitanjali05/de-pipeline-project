# GitHub Repository Analytics Pipeline

An end-to-end data engineering pipeline that ingests GitHub repository data, 
transforms it using dbt, and visualizes insights in Grafana.

## Architecture

GitHub API → Python ETL → PostgreSQL → dbt Models → Grafana Dashboard

Orchestrated end-to-end using Apache Airflow.

## Tech Stack

- **Orchestration:** Apache Airflow
- **Database:** PostgreSQL
- **Transformation:** dbt (data build tool)
- **Visualization:** Grafana
- **Infrastructure:** Docker, Docker Compose
- **Language:** Python, SQL

## Pipeline Overview

### 1. Extraction & Loading
- Pulls top 100 most-starred Python repositories from the GitHub API daily
- Loads raw data into PostgreSQL via a Python ETL script
- Orchestrated as an Airflow DAG with automatic retry logic

### 2. Transformation (dbt)
- Deduplicates raw ingestion layer using ROW_NUMBER() window functions
- Calculates derived metrics:
  - `fork_rate_pct` — ratio of forks to stars (community engagement signal)
  - `issue_rate_pct` — ratio of open issues to stars (maintenance health signal)

### 3. Visualization (Grafana)
- **Top 20 Repos by Stars** — bar chart showing stars vs forks by repository
- **Repos by Issue Rate %** — identifies repositories with disproportionately 
  high issue rates relative to popularity

## Key Findings
- Repositories with high fork rates (>20%) signal strong developer reuse
- `NousResearch/hermes-agent` showed a 9.47% issue rate vs category average 
  of ~1.5% — an anomaly surfaced by the dbt metrics layer that would be 
  invisible in raw data

## Setup & Running Locally

### Prerequisites
- Docker Desktop
- Python 3.8+
- dbt-core 1.5.0
- dbt-postgres 1.5.0

### Steps

1. Clone the repo
```bash
git clone https://github.com/yourusername/de_pipeline_project
cd de_pipeline_project
```

2. Start all services
```bash
docker-compose up
```

3. Access Airflow UI

http://localhost:8080
Username: admin
Password: admin

4. Trigger the pipeline
- Unpause the `github_pipeline` DAG
- Click the play button to trigger manually

5. Run dbt models
```bash
cd dbt_project/github_analytics
dbt run
```

6. Access Grafana

http://localhost:3000
Username: admin
Password: admin


## Project Structure
de_pipeline_project/
├── dags/
│   └── github_pipeline.py    # Airflow DAG definition
├── etl/
│   └── extract.py            # GitHub API extraction logic
├── dbt_project/
│   └── github_analytics/
│       └── models/
│           ├── sources.yml   # Source table definitions
│           └── top_repos.sql # Deduplication + metrics model
├── grafana/                  # Grafana configuration
└── docker-compose.yml        # Infrastructure definition
