# Author: Animesh Kumar Dubey

"""The reader login: the PostgreSQL user that generated SQL runs as.

``SET ROLE`` is not a wall: the session still belongs to the login that opened it, so any SQL
that reaches ``set_config('role', ...)`` switches back to it. Generated SQL therefore runs in
connections of its own, opened by a login that may SELECT from the warehouse schema and
nothing else. Whatever a query does, there is no stronger role to go back to.

Its connection is ``WAREHOUSE_DATABASE_URL``. Without that variable it is ``DATABASE_URL`` with
the user ``WAREHOUSE_READER_ROLE`` and a password derived from the application's own (HMAC), so
a single-URL setup needs no second secret. ``migrate`` and ``load-warehouse`` create that login
when the application login may create roles; on managed servers an administrator creates it.
A role belongs to the whole server, so the login is marked with the application login it was
made for, and another installation gets an error instead of changing the first one's password.

``check_reader`` runs on every new reader connection and refuses a login that could do more.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
from typing import Any

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from ..pgpool import with_timeouts

logger = logging.getLogger(__name__)

# the application tables a reader must never see (sqlagent/migrations)
APP_TABLES = ["query_log", "feedback", "example_candidates", "eval_runs", "schema_docs"]


class ReaderError(RuntimeError):
    """The reader login is missing, cannot connect or has more rights than reading the warehouse."""


def _derived_password(app_password: str, role: str) -> str:
    return hmac.new(app_password.encode(), f"sqlagent-reader:{role}".encode(), hashlib.sha256).hexdigest()


def reader_conninfo(app_conninfo: str | None, role: str, explicit: str | None = None) -> str:
    if explicit:
        return explicit
    app = conninfo_to_dict(app_conninfo or "")
    if not app.get("password"):
        raise ReaderError(
            "DATABASE_URL has no password to derive the reader's from; set WAREHOUSE_DATABASE_URL to a "
            "login that may only read the warehouse"
        )
    if app.get("user") == role:
        raise ReaderError(f"WAREHOUSE_READER_ROLE must not be the application login {role}")
    return make_conninfo(app_conninfo or "", user=role, password=_derived_password(str(app["password"]), role))


def reader_name(conninfo: str) -> str:
    return str(conninfo_to_dict(conninfo).get("user") or "")


def admin_statement(conninfo: str) -> str:
    role, database = reader_name(conninfo), conninfo_to_dict(conninfo).get("dbname") or "<database>"
    return (
        f"CREATE ROLE {role} LOGIN PASSWORD '<reader password>'; GRANT CONNECT ON DATABASE {database} TO {role}; "
        f"(ALTER ROLE if it exists) and set WAREHOUSE_DATABASE_URL to that login"
    )


def _login_error(conninfo: str) -> str | None:
    try:
        psycopg.connect(with_timeouts(conninfo), autocommit=True).close()
        return None
    except psycopg.OperationalError as exc:
        return (str(exc).strip().splitlines() or ["no connection"])[-1][:300]


def ensure_reader_login(app_conninfo: str, reader: str) -> None:
    """Make the reader login work, creating or repairing the role if the application login may.

    Idempotent, and safe when several replicas start together: they all set the same password,
    and one that loses the race finds that the login works.
    """
    role = reader_name(reader)
    if role == reader_name(app_conninfo):
        raise ReaderError(f"the reader login must not be the application login {role}")
    error = _login_error(reader)
    for _ in range(5):
        if error is None:
            return
        try:
            with psycopg.connect(with_timeouts(app_conninfo), autocommit=True) as conn:
                password = str(conninfo_to_dict(reader).get("password") or "")
                derived = password == _derived_password(str(conninfo_to_dict(app_conninfo).get("password") or ""), role)
                _repair(conn, role, password, derived)
        except psycopg.errors.InsufficientPrivilege as exc:
            raise ReaderError(
                f"the reader login {role} cannot connect ({error}) and this login may not create it; as an "
                f"administrator run: {admin_statement(reader)}"
            ) from exc
        except (psycopg.errors.DuplicateObject, psycopg.errors.UniqueViolation, psycopg.errors.InternalError_):
            pass  # another replica is doing the same
        error = _login_error(reader)
    if error is not None:
        raise ReaderError(f"the reader login {role} cannot connect: {error}")


def _repair(conn: psycopg.Connection, role: str, password: str, derived: bool) -> None:
    ident = sql.Identifier(role)
    row = conn.execute(
        "SELECT rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls, rolcanlogin, mark, "
        "EXISTS (SELECT 1 FROM pg_roles o WHERE mark = 'sqlagent reader of ' || o.rolname) "
        "FROM pg_roles, COALESCE(shobj_description(oid, 'pg_authid'), '') AS mark WHERE rolname = %s",
        (role,),
    ).fetchone()
    if row is not None and row[0]:
        raise ReaderError(f"{role} is an administrative role; the reader login must be one of its own")
    app, mark = conn.info.user, "sqlagent reader of "
    if row is not None and row[2].startswith(mark) and row[2] != mark + app and row[3]:
        raise ReaderError(
            f"the reader login {role} belongs to another installation on this server ({row[2].removeprefix(mark)}); "
            f"give this one a name of its own with WAREHOUSE_READER_ROLE"
        )
    if row is not None and row[1] and not derived:
        pass  # somebody else's login with its own password: WAREHOUSE_DATABASE_URL has to match it
    elif password:
        # the server gets the SCRAM verifier, so the password never shows in its statement log
        verifier = conn.pgconn.encrypt_password(password.encode(), role.encode(), b"scram-sha-256").decode()
        verb = "ALTER" if row is not None else "CREATE"
        with conn.transaction():
            conn.execute(sql.SQL("{} ROLE {} LOGIN PASSWORD {}").format(sql.SQL(verb), ident, sql.Literal(verifier)))
            if derived:
                conn.execute(sql.SQL("COMMENT ON ROLE {} IS {}").format(ident, sql.Literal(mark + app)))
    elif row is None:
        conn.execute(sql.SQL("CREATE ROLE {} LOGIN").format(ident))
    database = conn.info.dbname
    if not conn.execute("SELECT has_database_privilege(%s, %s, 'CONNECT')", (role, database)).fetchone()[0]:
        conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(sql.Identifier(database), ident))


def grant_reader(conn: psycopg.Connection, schema: str, role: str) -> None:
    """Let the reader read this schema, and only read it."""
    names = {"s": sql.Identifier(schema), "r": sql.Identifier(role)}
    conn.execute(sql.SQL("GRANT USAGE ON SCHEMA {s} TO {r}").format(**names))
    conn.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {s} TO {r}").format(**names))


# Every role the session can become (its own and, through SET ROLE, those it is a member of),
# with what makes it more than a reader.
_CHECK = """
SELECT r.rolname,
       r.rolsuper OR r.rolcreaterole OR r.rolcreatedb OR r.rolreplication OR r.rolbypassrls,
       r.rolname LIKE 'pg\\_%%',
       EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
               WHERE n.nspname = %(app)s AND c.relname = ANY(%(tables)s)
                 AND has_table_privilege(r.oid, c.oid, 'SELECT, INSERT, UPDATE, DELETE')),
       EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
               WHERE n.nspname = %(warehouse)s AND c.relkind IN ('r', 'p')
                 AND has_table_privilege(r.oid, c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE'))
FROM pg_roles r WHERE pg_has_role(session_user, r.oid, 'MEMBER')
"""


def check_reader(conn: psycopg.Connection, warehouse_schema: str, app_schema: str) -> None:
    params: dict[str, Any] = {"app": app_schema, "warehouse": warehouse_schema, "tables": APP_TABLES}
    for role, administrative, predefined, reads_app, writes in conn.execute(_CHECK, params).fetchall():
        why = (
            "an administrative role"
            if administrative
            else "a predefined role"
            if predefined
            else "a role with rights on the application tables"
            if reads_app
            else "a role that may change the warehouse"
            if writes
            else None
        )
        if why:
            raise ReaderError(
                f"generated SQL must run as a login that may only read the warehouse, but "
                f"{conn.info.user} is or can become {role}, {why}"
            )
