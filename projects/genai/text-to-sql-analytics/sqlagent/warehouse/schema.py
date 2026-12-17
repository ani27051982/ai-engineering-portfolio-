# Author: Animesh Kumar Dubey

"""Physical layout of the warehouse: tables, column types, keys and indexes.

The same definitions create the tables in PostgreSQL (schema ``warehouse``) and in the
offline DuckDB file; both accept these types. Foreign keys are added after the bulk
load in PostgreSQL (faster load, and they document the joins for EXPLAIN and humans).
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Table:
    name: str
    columns: tuple[tuple[str, str], ...]
    primary_key: str
    foreign_keys: tuple[tuple[str, str, str], ...] = ()  # (column, table, column)
    indexes: tuple[str, ...] = ()

    @property
    def column_names(self) -> list[str]:
        return [c for c, _ in self.columns]


TABLES: tuple[Table, ...] = (
    Table(
        "calendar",
        (
            ("date", "DATE NOT NULL"),
            ("year", "INTEGER NOT NULL"),
            ("quarter", "INTEGER NOT NULL"),
            ("month", "INTEGER NOT NULL"),
            ("month_name", "TEXT NOT NULL"),
            ("week_of_year", "INTEGER NOT NULL"),
            ("day_of_week", "INTEGER NOT NULL"),
            ("day_name", "TEXT NOT NULL"),
            ("is_weekend", "BOOLEAN NOT NULL"),
            ("fiscal_year", "INTEGER NOT NULL"),
            ("fiscal_quarter", "INTEGER NOT NULL"),
            ("fiscal_month", "INTEGER NOT NULL"),
        ),
        "date",
    ),
    Table(
        "stores",
        (
            ("store_id", "INTEGER NOT NULL"),
            ("store_name", "TEXT NOT NULL"),
            ("city", "TEXT NOT NULL"),
            ("store_region", "TEXT NOT NULL"),
            ("format", "TEXT NOT NULL"),
            ("opened_date", "DATE NOT NULL"),
            ("square_feet", "INTEGER NOT NULL"),
        ),
        "store_id",
    ),
    Table(
        "customers",
        (
            ("customer_id", "INTEGER NOT NULL"),
            ("first_name", "TEXT NOT NULL"),
            ("last_name", "TEXT NOT NULL"),
            ("city", "TEXT NOT NULL"),
            ("region", "TEXT NOT NULL"),
            ("segment", "TEXT NOT NULL"),
            ("loyalty_tier", "TEXT NOT NULL"),
            ("signup_date", "DATE NOT NULL"),
        ),
        "customer_id",
    ),
    Table(
        "products",
        (
            ("product_id", "INTEGER NOT NULL"),
            ("product_name", "TEXT NOT NULL"),
            ("category", "TEXT NOT NULL"),
            ("subcategory", "TEXT NOT NULL"),
            ("brand", "TEXT NOT NULL"),
            ("unit_price", "NUMERIC(10,2) NOT NULL"),
            ("unit_cost", "NUMERIC(10,2) NOT NULL"),
            ("launch_date", "DATE NOT NULL"),
        ),
        "product_id",
    ),
    Table(
        "promotions",
        (
            ("promotion_id", "INTEGER NOT NULL"),
            ("promotion_name", "TEXT NOT NULL"),
            ("promo_type", "TEXT NOT NULL"),
            ("discount_pct", "NUMERIC(5,2) NOT NULL"),
            ("channel", "TEXT NOT NULL"),
            ("start_date", "DATE NOT NULL"),
            ("end_date", "DATE NOT NULL"),
        ),
        "promotion_id",
    ),
    Table(
        "orders",
        (
            ("order_id", "INTEGER NOT NULL"),
            ("customer_id", "INTEGER NOT NULL"),
            ("store_id", "INTEGER NOT NULL"),
            ("order_date", "DATE NOT NULL"),
            ("channel", "TEXT NOT NULL"),
            ("payment_method", "TEXT NOT NULL"),
            ("status", "TEXT NOT NULL"),
            ("promotion_id", "INTEGER"),
        ),
        "order_id",
        (
            ("customer_id", "customers", "customer_id"),
            ("store_id", "stores", "store_id"),
            ("order_date", "calendar", "date"),
            ("promotion_id", "promotions", "promotion_id"),
        ),
        ("customer_id", "store_id", "order_date"),
    ),
    Table(
        "order_items",
        (
            ("order_item_id", "INTEGER NOT NULL"),
            ("order_id", "INTEGER NOT NULL"),
            ("product_id", "INTEGER NOT NULL"),
            ("quantity", "INTEGER NOT NULL"),
            ("unit_price", "NUMERIC(10,2) NOT NULL"),
            ("discount_amount", "NUMERIC(10,2) NOT NULL"),
        ),
        "order_item_id",
        (("order_id", "orders", "order_id"), ("product_id", "products", "product_id")),
        ("order_id", "product_id"),
    ),
    Table(
        "returns",
        (
            ("return_id", "INTEGER NOT NULL"),
            ("order_item_id", "INTEGER NOT NULL"),
            ("return_date", "DATE NOT NULL"),
            ("quantity_returned", "INTEGER NOT NULL"),
            ("refund_amount", "NUMERIC(10,2) NOT NULL"),
            ("reason", "TEXT NOT NULL"),
        ),
        "return_id",
        (("order_item_id", "order_items", "order_item_id"),),
        ("order_item_id",),
    ),
)

TABLE_BY_NAME = {t.name: t for t in TABLES}
TABLE_NAMES = tuple(t.name for t in TABLES)


def create_table_sql(table: Table, schema: str) -> str:
    cols = ",\n  ".join(f"{name} {kind}" for name, kind in table.columns)
    return f"CREATE TABLE {schema}.{table.name} (\n  {cols},\n  PRIMARY KEY ({table.primary_key})\n)"


def foreign_key_sql(table: Table, schema: str) -> list[str]:
    return [
        f"ALTER TABLE {schema}.{table.name} ADD CONSTRAINT {table.name}_{col}_fk "
        f"FOREIGN KEY ({col}) REFERENCES {schema}.{ref_table} ({ref_col})"
        for col, ref_table, ref_col in table.foreign_keys
    ]


def index_sql(table: Table, schema: str) -> list[str]:
    return [f"CREATE INDEX {table.name}_{col}_idx ON {schema}.{table.name} ({col})" for col in table.indexes]
