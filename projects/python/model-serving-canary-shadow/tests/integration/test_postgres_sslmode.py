# Author: Animesh Kumar Dubey

"""The sslmode in DATABASE_URL reaches libpq unchanged (the Terraform URLs use
sslmode=require; the local server here may or may not have TLS)."""

from __future__ import annotations

import pytest

from app.db import make_pool
from tests.conftest import INTEGRATION_ENV

pytestmark = pytest.mark.postgres


def _with(url: str, option: str) -> str:
    return f"{url}{'&' if '?' in url else '?'}{option}"


def _ssl_in_use(url: str) -> tuple[bool, bool]:
    """(what the client reports, what the server reports in pg_stat_ssl)."""
    pool = make_pool(url, max_size=1, application_name="model-serving-sslmode-test")
    try:
        with pool.connection() as conn:
            server = conn.execute(
                "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()").fetchone()[0]
            return bool(conn.pgconn.ssl_in_use), bool(server)
    finally:
        pool.close()


def test_sslmode_disable_connects_without_tls():
    assert _ssl_in_use(_with(INTEGRATION_ENV["DATABASE_URL"], "sslmode=disable")) == (False, False)


def test_sslmode_require_uses_tls_or_refuses_a_server_without_it():
    import psycopg

    url = _with(INTEGRATION_ENV["DATABASE_URL"], "sslmode=require&connect_timeout=5")
    try:
        with psycopg.connect(url) as conn:
            assert conn.pgconn.ssl_in_use
    except psycopg.OperationalError as exc:  # a local server without TLS
        assert "SSL" in str(exc)
