# Command line entry point that applies the SQL migrations to DATABASE_URL.
#
# Author: Animesh Kumar Dubey

"""Apply the SQL migrations in migrations/ to DATABASE_URL.

Usage:
    DATABASE_URL=postgresql://... python -m ledger.migrate
"""

from __future__ import annotations

import argparse
import logging
import os

from .db import applied_versions, make_pool, migrate


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url", default=os.getenv("DATABASE_URL"))
    args = parser.parse_args(argv)
    if not args.database_url:
        parser.error("set DATABASE_URL or pass --database-url")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    pool = make_pool(args.database_url, max_size=1, application_name="ledger-py-migrate")
    try:
        applied = migrate(pool)
        print("applied:", ", ".join(applied) if applied else "nothing (up to date)")
        print("schema version:", max(applied_versions(pool), default=0))
    finally:
        pool.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
