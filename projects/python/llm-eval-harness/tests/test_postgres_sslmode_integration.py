# Author: Animesh Kumar Dubey

"""The sslmode in DATABASE_URL reaches libpq unchanged through open_pool (the Terraform URLs use
sslmode=require). Skipped unless DATABASE_URL is set; the local server may or may not have TLS."""

import pytest

from evalh.store.db import DbSettings, StoreError, open_pool
from tests.conftest import DATABASE_URL

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.skipif(not DATABASE_URL, reason="needs PostgreSQL: set DATABASE_URL"),
]


def _with(option: str) -> str:
    return f"{DATABASE_URL}{'&' if '?' in DATABASE_URL else '?'}{option}"


def test_sslmode_disable_connects_without_tls():
    settings = DbSettings.from_env({"DATABASE_URL": _with("sslmode=disable")})
    assert settings.sslmode == "disable"
    pool = open_pool(settings)
    try:
        with pool.connection() as conn:
            server = conn.execute("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()").fetchone()[0]
            assert (conn.pgconn.ssl_in_use, server) == (False, False)
    finally:
        pool.close()


def test_sslmode_require_uses_tls_or_refuses_a_server_without_it():
    settings = DbSettings.from_env({"DATABASE_URL": _with("sslmode=require"), "EVALH_DB_CONNECT_TIMEOUT_S": "5"})
    try:
        pool = open_pool(settings)
    except StoreError as exc:  # a local server without TLS: libpq refuses, as sslmode=require asks
        assert "SSL" in str(exc)
        return
    try:
        with pool.connection() as conn:
            assert conn.pgconn.ssl_in_use
    finally:
        pool.close()
