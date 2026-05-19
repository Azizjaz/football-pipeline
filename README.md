# Football Data Pipeline

Pipeline ETL automatisé orchestré avec Apache Airflow collectant les données du classement de Ligue 1 via l'API Football.

## Architecture
API Football → Extract → Transform (Pandas) → Load → PostgreSQL

Orchestré avec Apache Airflow (DAG planifié toutes les 24h)

## Stack Technique

- **Orchestration** : Apache Airflow 3.2
- **Transformation** : Python 3.14, Pandas
- **Stockage** : PostgreSQL 18
- **Source** : API-Football (v3)
- **Infrastructure** : WSL2 Ubuntu, Windows 11

## Pipeline ETL

- **Extract** : Collecte les données de classement Ligue 1 via REST API
- **Transform** : Nettoyage et structuration avec Pandas
- **Load** : Insertion dans PostgreSQL avec gestion des doublons

## Structure
football-pipeline/
├── airflow/
│   └── dags/
│       └── football_pipeline.py
├── .env.example
├── .gitignore
└── README.md

## Installation

```bash
git clone https://github.com/Azizjaz/football-pipeline.git
cd football-pipeline
python3 -m venv venv
source venv/bin/activate
pip install apache-airflow pandas requests psycopg2-binary python-dotenv
cp .env.example .env
# Remplir les variables dans .env
airflow standalone
```

## Variables d'environnement
POSTGRES_HOST=
POSTGRES_DB=football_pipeline
POSTGRES_USER=postgres
POSTGRES_PASSWORD=
API_KEY=

Sauvegarde Ctrl+O puis Ctrl+X.
Ensuite crée le fichier .env.example :
bashnano ~/football-pipeline/.env.example
POSTGRES_HOST=
POSTGRES_DB=football_pipeline
POSTGRES_USER=postgres
POSTGRES_PASSWORD=
API_KEY=

