#!/bin/sh

# Author: Animesh Kumar Dubey

# Runs base/bootstrap.sh against a throwaway PostgreSQL 16 with pgvector and checks what the guides promise:
# every project role reaches its own database and no other one, with the databases made by the Job (as on RDS)
# or beforehand (as on Azure and Google Cloud), a second run applies a changed password, and a role that the admin
# may not change (made by the Cloud SQL API for earlier versions) does not stop the others.
#
# Connect as a superuser with the libpq variables; the server must check passwords (scram-sha-256):
#   PGHOST=localhost PGUSER=postgres PGPASSWORD=... sh infra/k8s/db-bootstrap/test/bootstrap_test.sh
# It drops and creates the databases and roles named bt_*, and adds pgvector to template1.
set -eu

script="${BOOTSTRAP_SCRIPT:-$(dirname "$0")/../base/bootstrap.sh}"
failed=0

su_sql() { PGOPTIONS='-c client_min_messages=warning' psql -X -q -v ON_ERROR_STOP=1 -d "${2:-postgres}" -Atc "$1"; }

# as <role> <password> <database> <sql>
as() { PGUSER="$1" PGPASSWORD="$2" psql -X -q -v ON_ERROR_STOP=1 -d "$3" -Atc "$4" >/dev/null 2>&1; }

check() { # check <text> <expected: yes|no> <command...>
  text="$1"; expected="$2"; shift 2
  if "$@"; then got=yes; else got=no; fi
  if [ "$got" = "$expected" ]; then echo "ok    $text"; else echo "FAIL  $text"; failed=1; fi
}

clean() {
  for db in bt_alpha bt_beta; do su_sql "DROP DATABASE IF EXISTS $db"; done
  for role in bt_alpha_app bt_beta_app bt_admin bt_cloudsuperuser; do su_sql "DROP ROLE IF EXISTS $role"; done
}

# bootstrap <create databases> <password of alpha> <password of beta>
bootstrap() {
  PGUSER=bt_admin PGPASSWORD=admin-pw PGDATABASE=postgres CREATE_DATABASES="$1" \
    PROJECTS="$(printf 'bt_alpha bt_alpha_app %s\nbt_beta bt_beta_app %s' "$2" "$3")" sh "$script" >/dev/null
}

checks() { # checks <where> <password of alpha> <password of beta> <suffix for new objects>
  check "$1: alpha uses vector columns in its own database" yes \
    as bt_alpha_app "$2" bt_alpha "CREATE TABLE t_$4 (v vector(3)); INSERT INTO t_$4 VALUES ('[1,2,3]'); CREATE SCHEMA s_$4"
  check "$1: beta logs in to its own database" yes as bt_beta_app "$3" bt_beta "SELECT 1"
  check "$1: beta may not open alpha's database" no as bt_beta_app "$3" bt_alpha "SELECT 1"
  check "$1: beta may not drop alpha's database" no as bt_beta_app "$3" bt_beta "DROP DATABASE bt_alpha"
  check "$1: beta may not become alpha" no as bt_beta_app "$3" bt_beta "SET ROLE bt_alpha_app"
}

# A managed server lets its admin create the extension; here every new database gets it from template1.
su_sql "CREATE EXTENSION IF NOT EXISTS vector" template1

clean
su_sql "CREATE ROLE bt_admin LOGIN CREATEROLE CREATEDB PASSWORD 'admin-pw'"
check "the server checks passwords" no as bt_admin wrong-pw postgres "SELECT 1"
bootstrap true pw-a pw-b
checks "databases made by the Job" pw-a pw-b 1
bootstrap true pw-a2 pw-b
checks "second run with a new password" pw-a2 pw-b 2
check "second run with a new password: the old one is refused" no as bt_alpha_app pw-a bt_alpha "SELECT 1"

# Google Cloud: databases belong to a role that the admin is a member of; no project role is.
clean
su_sql "CREATE ROLE bt_cloudsuperuser NOLOGIN CREATEROLE CREATEDB"
su_sql "CREATE ROLE bt_admin LOGIN CREATEROLE CREATEDB PASSWORD 'admin-pw' IN ROLE bt_cloudsuperuser"
for db in bt_alpha bt_beta; do su_sql "CREATE DATABASE $db OWNER bt_cloudsuperuser"; done
bootstrap false pw-a pw-b
checks "databases made by Terraform" pw-a pw-b 1

# An environment from an earlier version on Google Cloud: alpha's role came from the Cloud SQL API, so it is a member of
# the role that owns the databases, and the admin has no ADMIN OPTION on it.
clean
su_sql "CREATE ROLE bt_cloudsuperuser NOLOGIN CREATEROLE CREATEDB"
su_sql "CREATE ROLE bt_admin LOGIN CREATEROLE CREATEDB PASSWORD 'admin-pw' IN ROLE bt_cloudsuperuser"
su_sql "CREATE ROLE bt_alpha_app LOGIN PASSWORD 'pw-old' IN ROLE bt_cloudsuperuser"
for db in bt_alpha bt_beta; do su_sql "CREATE DATABASE $db OWNER bt_cloudsuperuser"; done
warnings="$(mktemp)"
old_role_run() { bootstrap false pw-new pw-b 2>"$warnings"; }
check "role from an earlier version: the Job finishes" yes old_role_run
check "role from an earlier version: the Job says that it left the role alone" yes \
  grep -q "WARNING: role bt_alpha_app was not made by this Job" "$warnings"
check "role from an earlier version: only that role is named" no grep -q bt_beta_app "$warnings"
rm -f "$warnings"
# The step of the guide: take away the membership that opens every database.
su_sql "REVOKE bt_cloudsuperuser FROM bt_alpha_app"
check "role from an earlier version, membership revoked: alpha may not open beta's database" no \
  as bt_alpha_app pw-old bt_beta "SELECT 1"
checks "role from an earlier version, membership revoked" pw-old pw-b 1

clean
[ "$failed" -eq 0 ] && echo "database bootstrap test passed"
exit "$failed"
