#!/bin/bash
set -e
psql -U app -d clinic -c "CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'repl'"
echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
