"""Helpers for comparing picodata SQL results with a sqlite oracle."""

import decimal
import re
import sqlite3
import uuid

from conftest import Instance


def normalize(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return normalize(int(value))
    if isinstance(value, (int, float, decimal.Decimal)):
        return str(decimal.Decimal(str(value)).normalize())
    return str(value)


def multiset(rows):
    return sorted((tuple(normalize(v) for v in row) for row in rows), key=repr)


def to_sqlite(sql: str, user: str) -> str:
    s = sql.replace("::decimal", "").replace("::uuid", "").replace("int '1'", "1")
    s = re.sub(r"\$(\d)", r"?\1", s)
    s = re.sub(r"\bcurrent_user\b", f"'{user}'", s)
    return s


def sqlite_params(values) -> tuple:
    """Values of picodata as sqlite takes them: DECIMAL as REAL, UUID as TEXT."""
    return tuple(
        float(v) if isinstance(v, decimal.Decimal) else str(v) if isinstance(v, uuid.UUID) else v for v in values
    )


def sqlite_copy(i1: Instance, tables: dict[str, list[str]]) -> sqlite3.Connection:
    """An in-memory sqlite database with the rows of `tables` (name -> columns)."""
    db = sqlite3.connect(":memory:")
    for table, cols in tables.items():
        db.execute(f"CREATE TABLE {table} ({', '.join(cols)})")
        for row in i1.sql(f"SELECT {', '.join(cols)} FROM {table}"):
            db.execute(f"INSERT INTO {table} VALUES ({', '.join('?' * len(cols))})", sqlite_params(row))
    return db


def rows_or_error(router: Instance, sql: str, params=()):
    """The multiset of rows of `sql`, or the error as a string: an error is a
    mismatch with the oracle as well."""
    try:
        return multiset(router.sql(sql, *params))
    except Exception as e:
        return f"ERROR {str(e)[:300]}"
