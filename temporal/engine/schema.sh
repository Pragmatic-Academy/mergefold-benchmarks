#!/bin/sh
# Creates Temporal's two databases on an empty Postgres and loads their
# schemas at the latest version this release ships, with Temporal's own tool.
set -eu
sql() { temporal-sql-tool --plugin postgres12_pgx --ep postgres -p 5432 -u postgres --pw postgres "$@"; }
dir=/etc/temporal/schema/postgresql/v12
for db in temporal temporal_visibility; do
  case $db in temporal) schema=temporal ;; *) schema=visibility ;; esac
  sql --db "$db" create
  sql --db "$db" setup-schema -v 0.0
  sql --db "$db" update-schema -d "$dir/$schema/versioned"
done
echo "[bench] schemas ready"
