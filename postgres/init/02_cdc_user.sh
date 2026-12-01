#!/bin/bash
# =====================================================================
# 02_cdc_user.sh
# Runs automatically after 01_schema.sql on the first container start.
# Creates a least-privilege user for Debezium and the logical replication slot. 
# Written as a shell script so credentials are read from environment variables instead of being hardcoded in SQL.
# =====================================================================
set -e  # Stops immediately if any command fails

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    -- REPLICATION lets this user read the WAL. It is not a superuser.
    CREATE ROLE ${CDC_USER} WITH LOGIN REPLICATION PASSWORD '${CDC_PASSWORD}';

    -- Grant only what Debezium needs: connect, use the schema, and read the table
    -- (SELECT is required for the initial snapshot).
    GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO ${CDC_USER};
    GRANT USAGE ON SCHEMA public TO ${CDC_USER};
    GRANT SELECT ON public.customers TO ${CDC_USER};

    -- The replication slot will tracks how far the consumer has read in the WAL.
    SELECT pg_create_logical_replication_slot('debezium_slot', 'pgoutput');
EOSQL