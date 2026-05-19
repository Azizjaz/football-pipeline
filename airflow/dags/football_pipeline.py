from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
import psycopg2
import json
import os

# --- CONFIG ---
API_KEY = "570803bc28c1b50b30a4b872ab8ce048"
API_URL = "https://v3.football.api-sports.io"
DB_CONFIG = {
    "host": "10.255.255.254",
    "database": "football_pipeline",
    "user": "postgres",
    "password": "Zarzis92!"
}

default_args = {
    "owner": "aziz",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# --- EXTRACT ---
def extract_standings():
    headers = {"x-apisports-key": API_KEY}
    response = requests.get(f"{API_URL}/standings?league=61&season=2024", headers=headers)
    data = response.json()
    with open("/tmp/standings_raw.json", "w") as f:
        json.dump(data, f)
    print("Extraction terminée")

# --- TRANSFORM ---
def transform_standings():
    with open("/tmp/standings_raw.json", "r") as f:
        data = json.load(f)
    
    standings = data["response"][0]["league"]["standings"][0]
    rows = []
    for team in standings:
        rows.append({
            "rank": team["rank"],
            "team": team["team"]["name"],
            "played": team["all"]["played"],
            "wins": team["all"]["win"],
            "draws": team["all"]["draw"],
            "losses": team["all"]["lose"],
            "goals_for": team["all"]["goals"]["for"],
            "goals_against": team["all"]["goals"]["against"],
            "points": team["points"]
        })
    
    df = pd.DataFrame(rows)
    df.to_csv("/tmp/standings_clean.csv", index=False)
    print("Transformation terminée")
    print(df)

# --- LOAD ---
def load_standings():
    df = pd.read_csv("/tmp/standings_clean.csv")
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    
    cur.execute("""
        CREATE TABLE IF NOT EXISTS standings (
            rank INT,
            team VARCHAR(100),
            played INT,
            wins INT,
            draws INT,
            losses INT,
            goals_for INT,
            goals_against INT,
            points INT,
            updated_at TIMESTAMP DEFAULT NOW()
        )
    """)
    
    cur.execute("DELETE FROM standings")
    
    for _, row in df.iterrows():
        cur.execute("""
            INSERT INTO standings (rank, team, played, wins, draws, losses, goals_for, goals_against, points)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, tuple(row))
    
    conn.commit()
    cur.close()
    conn.close()
    print("Chargement PostgreSQL terminé")

# --- DAG ---
with DAG(
    "football_standings_pipeline",
    default_args=default_args,
    description="Pipeline ETL classement Ligue 1",
    schedule=timedelta(hours=24),
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as dag:

    extract = PythonOperator(task_id="extract", python_callable=extract_standings)
    transform = PythonOperator(task_id="transform", python_callable=transform_standings)
    load = PythonOperator(task_id="load", python_callable=load_standings)

    extract >> transform >> load
