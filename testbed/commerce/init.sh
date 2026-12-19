#!/bin/bash
set -eu
psql -v ON_ERROR_STOP=1 -U postgres -v observer="$OBSERVER" <<'SQL'
CREATE ROLE observer LOGIN REPLICATION PASSWORD :'observer';
GRANT pg_read_all_data TO observer;
ALTER ROLE observer SET default_transaction_read_only = on;
SQL
for svc in identity orders inventory wallet ledger tickets mailbox loyalty sales audit; do
  key="PW_$svc"
  psql -v ON_ERROR_STOP=1 -U postgres -v svc="$svc" -v password="${!key}" <<'SQL'
CREATE ROLE :"svc" LOGIN PASSWORD :'password';
CREATE DATABASE :"svc" OWNER :"svc";
REVOKE CONNECT ON DATABASE :"svc" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"svc" TO :"svc", observer;
SQL
done
psql -v ON_ERROR_STOP=1 -U postgres -d orders -c "SELECT pg_create_logical_replication_slot('commerce_orders','wal2json')"
