# Electronics Store — Pipeline ETL orchestré avec Airflow

## About
A complete data engineering project simulating a fictitious French
e-commerce electronics store. The pipeline generates realistic sales
data, transforms it, and loads it into PostgreSQL — all orchestrated by Airflow
and containerized with Docker Compose.

## Architecture

```
[Data Generator] → [Extract] → [Transform] → [Load] → [PostgreSQL]
     (fake orders)     (read JSON)   (clean/enrich)  (insert)    (analytics-ready)
                              ↑
                     Orchestrated by Airflow
                     Containerized with Docker Compose
```

## What the pipeline does (every run)

1. **Generate** — Creates new fake customers, orders, and order lines (simulates
   a source system producing data)
2. **Extract** — Reads the generated JSON files from the staging area
3. **Transform** — Cleans data, calculates totals, adds tax (TVA 20%), flags
   high-value orders, categorizes customers
4. **Load** — Inserts the transformed data into PostgreSQL tables

## Tech Stack
- **Python 3** — ETL logic and data generation
- **Apache Airflow** — Orchestration (DAG scheduling)
- **PostgreSQL** — Data warehouse
- **Docker Compose** — Containerization

## Project Structure

```
electronics_store/
├── dags/
│   └── electronics_dag.py          # Airflow DAG definition
├── scripts/
│   ├── data_generator.py        # Generates fake business data
│   └── etl.py                   # Extract, Transform, Load functions
├── sql/
│   └── init.sql                 # Database schema creation
├── config/
│   └── airflow.cfg              # (optional) Airflow overrides
├── docker-compose.yaml          # All services
├── Dockerfile                   # Custom Airflow image
├── .env                         # Environment variables
├── requirements.txt             # Python dependencies
└── README.md                    # This file
```

## Quick Start

### 1. Clone and enter the project
```bash
cd electronics_store
```

### 2. Create necessary directories
```bash
mkdir -p ./data/staging ./logs ./plugins
```

### 3. Set Airflow UID (important on Linux/WSL)
```bash
echo "AIRFLOW_UID=$(id -u)" >> .env
```

### 4. Start everything
```bash
docker compose up -d
```

### 5. Wait ~30 seconds, then open Airflow
- URL: http://localhost:8080
- Username: airflow
- Password: airflow

### 6. Enable the DAG
Toggle ON the `electronics_store_etl` DAG and trigger it manually.

### 7. Check the data
```bash
docker compose exec postgres psql -U electronics -d electronics_db -c "SELECT * FROM orders LIMIT 10;"
```

## Stopping
```bash
docker compose down        # Stop containers
docker compose down -v     # Stop and delete all data (fresh start)
```
