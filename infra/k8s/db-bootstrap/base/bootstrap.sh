#!/bin/sh

# Author: Animesh Kumar Dubey

# Creates each project's login role and database (when CREATE_DATABASES=true, as on RDS) and enables
# pgvector in it. Idempotent: safe to run after every terraform apply. test/bootstrap_test.sh runs it against
# a throwaway PostgreSQL 16.
#
# Environment (from the db-bootstrap Secret that External Secrets Operator syncs):
#   PGHOST PGPORT PGUSER PGPASSWORD PGDATABASE PGSSLMODE   admin connection (libpq variables)
#   PROJECTS          one line per project: "<database> <role> <password>"
#   CREATE_DATABASES  "true" to create missing databases (RDS); "false" when Terraform created them
set -eu

: "${PROJECTS:?PROJECTS is not set}"
CREATE_DATABASES="${CREATE_DATABASES:-false}"
ADMIN_DB="${PGDATABASE:-postgres}"

until pg_isready -q -d "$ADMIN_DB"; do
  echo "waiting for PostgreSQL at ${PGHOST:-localhost}:${PGPORT:-5432}"
  sleep 5
done

printf '%s\n' "$PROJECTS" | while read -r db role password; do
  [ -n "$db" ] || continue
  echo "bootstrapping database ${db} for role ${role}"

  psql -X -q -v ON_ERROR_STOP=1 -d "$ADMIN_DB" \
    -v db="$db" -v role="$role" -v pw="$password" -v create_db="$CREATE_DATABASES" <<'SQL'
SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'role') AS role_exists,
       EXISTS (SELECT 1 FROM pg_roles
                WHERE rolname = :'role'
                  AND pg_has_role(CURRENT_USER, oid, 'MEMBER WITH ADMIN OPTION')) AS may_change \gset

\if :may_change
-- An existing role gets the password of the secret again: Terraform makes a new one when a project was taken
-- out of the list and put back, or when its password resource is replaced.
SELECT format('ALTER ROLE %I LOGIN PASSWORD %L', :'role', :'pw') \gexec
\elif :role_exists
-- Made by someone else, as the Cloud SQL API did for earlier versions: PostgreSQL refuses to let the admin change it.
\warn WARNING: role :role was not made by this Job and the admin may not change it, so its password stays as it is
\else
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'role', :'pw') \gexec
\endif

-- PostgreSQL 16: CREATEROLE gives the admin ADMIN OPTION on the new role but not SET, and CREATE DATABASE
-- ... OWNER needs SET ROLE to the owner, so the admin grants itself membership first.
SELECT format('GRANT %I TO CURRENT_USER WITH INHERIT TRUE, SET TRUE', :'role')
 WHERE :'create_db' = 'true'
   AND NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'db')
   AND NOT pg_has_role(CURRENT_USER, :'role', 'SET') \gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'db', :'role')
 WHERE :'create_db' = 'true'
   AND NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'db') \gexec

-- Fails with "database ... does not exist" when CREATE_DATABASES is false and Terraform did not create it.
SELECT format('GRANT ALL PRIVILEGES ON DATABASE %I TO %I', :'db', :'role') \gexec

-- Only the project's role (and the admin) may connect: other projects' roles are kept out.
SELECT format('REVOKE CONNECT, TEMPORARY ON DATABASE %I FROM PUBLIC', :'db') \gexec
SQL

  # pgvector needs a privileged role on managed PostgreSQL (rds_superuser, azure_pg_admin,
  # cloudsqlsuperuser), so the admin creates it; the project role then uses it.
  psql -X -q -v ON_ERROR_STOP=1 -d "$db" -v role="$role" <<'SQL'
CREATE EXTENSION IF NOT EXISTS vector;
SELECT format('GRANT USAGE, CREATE ON SCHEMA public TO %I', :'role') \gexec
SQL
done

echo "database bootstrap complete"
