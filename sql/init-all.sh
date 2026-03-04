#!/bin/bash
# ==========================================================================
# This script runs when the PostgreSQL container starts for the first time.
# It creates the electronics_db database and user, then runs our schema.
# (The default 'airflow' database is created automatically by POSTGRES_DB)
# ==========================================================================

set -e

echo "→ Creating electronics_db database and user..."

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE USER electronics WITH PASSWORD 'electronics2024';
    CREATE DATABASE electronics_db OWNER electronics;
EOSQL

echo "→ Running schema initialization on electronics_db..."

psql -v ON_ERROR_STOP=1 --username "electronics" --dbname "electronics_db" -f /docker-entrypoint-initdb.d/init.sql

echo "✓ Database initialization complete!"
