from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import psycopg2

def create_table():
    conn = psycopg2.connect(
        host="postgres",
        database="airflow",
        user="airflow",
        password="airflow"
    )
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS github_repos (
            id SERIAL PRIMARY KEY,
            repo_name VARCHAR(255),
            stars INTEGER,
            forks INTEGER,
            open_issues INTEGER,
            language VARCHAR(100),
            created_at TIMESTAMP,
            fetched_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    conn.commit()
    cur.close()
    conn.close()

def extract_and_load():
    # Pull top Python repositories from GitHub API
    url = "https://api.github.com/search/repositories"
    params = {
        "q": "language:python stars:>1000",
        "sort": "stars",
        "order": "desc",
        "per_page": 100
    }
    response = requests.get(url, params=params)
    repos = response.json()["items"]

    # Load into PostgreSQL
    conn = psycopg2.connect(
        host="postgres",
        database="airflow",
        user="airflow",
        password="airflow"
    )
    cur = conn.cursor()
    for repo in repos:
        cur.execute("""
            INSERT INTO github_repos 
                (repo_name, stars, forks, open_issues, language, created_at)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            repo["full_name"],
            repo["stargazers_count"],
            repo["forks_count"],
            repo["open_issues_count"],
            repo["language"],
            repo["created_at"]
        ))
    conn.commit()
    cur.close()
    conn.close()
    print(f"Loaded {len(repos)} repos into PostgreSQL")

# Define the DAG
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
}

with DAG(
    dag_id="github_pipeline",
    default_args=default_args,
    description="Pulls GitHub repo data into PostgreSQL",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False
) as dag:

    task_create_table = PythonOperator(
        task_id="create_table",
        python_callable=create_table
    )

    task_extract_load = PythonOperator(
        task_id="extract_and_load",
        python_callable=extract_and_load
    )

    # Define order
    task_create_table >> task_extract_load
