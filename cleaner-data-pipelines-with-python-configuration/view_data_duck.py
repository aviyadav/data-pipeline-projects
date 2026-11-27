#!/usr/bin/env python3
"""Display the contents of the DuckDB sales database on screen.

Reads the DuckDB database in the data folder (``data/sales.duckdb`` by
default) and prints the rows of a table (``sales_summary`` by default),
limited to 20 rows per run.

The query runs in DuckDB; results are materialised through PyArrow and
rendered with Polars.

Examples:
    python view_data_duck.py
    python view_data_duck.py --limit 5
    python view_data_duck.py --columns Order_ID Region Net_Sales Profit
    python view_data_duck.py --table sales_summary --db data/sales.duckdb
"""

from __future__ import annotations

import argparse
import os
import sys

import duckdb
import polars as pl

DEFAULT_DB = "data/sales.duckdb"
DEFAULT_TABLE = "sales_summary"
DEFAULT_LIMIT = 20


def _quote_ident(name: str) -> str:
    return f'"{name.replace(chr(34), chr(34) * 2)}"'


def main() -> int:
    ap = argparse.ArgumentParser(
        description="Display rows from the sales DuckDB database on screen."
    )
    ap.add_argument(
        "--db", default=DEFAULT_DB,
        help=f"path to the DuckDB database (default: {DEFAULT_DB})",
    )
    ap.add_argument(
        "--table", default=DEFAULT_TABLE,
        help=f"table to display (default: {DEFAULT_TABLE})",
    )
    ap.add_argument(
        "--limit", type=int, default=DEFAULT_LIMIT,
        help=f"maximum number of rows to show (default: {DEFAULT_LIMIT})",
    )
    ap.add_argument(
        "--columns", nargs="*", default=None, metavar="COL",
        help="optional subset of columns to display (default: all)",
    )
    args = ap.parse_args()

    if not os.path.exists(args.db):
        print(f"error: database not found: {args.db}", file=sys.stderr)
        return 1
    if args.limit < 0:
        print("error: --limit must be >= 0", file=sys.stderr)
        return 1

    with duckdb.connect(args.db, read_only=True) as conn:
        tables = [
            row[0]
            for row in conn.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main' ORDER BY table_name"
            ).fetchall()
        ]
        if args.table not in tables:
            print(
                f"error: table {args.table!r} not found in {args.db}",
                file=sys.stderr,
            )
            if tables:
                print(f"available tables: {', '.join(tables)}", file=sys.stderr)
            else:
                print("the database contains no tables", file=sys.stderr)
            return 1

        all_columns = [
            row[0]
            for row in conn.execute(
                f"DESCRIBE {_quote_ident(args.table)}"
            ).fetchall()
        ]

        columns = all_columns
        if args.columns:
            declared = {c.lower(): c for c in all_columns}
            resolved = []
            for col in args.columns:
                actual = declared.get(col.lower())
                if actual is None:
                    print(
                        f"error: no such column {col!r} in table {args.table!r}",
                        file=sys.stderr,
                    )
                    return 1
                resolved.append(actual)
            columns = resolved

        select_cols = ", ".join(_quote_ident(c) for c in columns)
        table = _quote_ident(args.table)
        # DuckDB -> PyArrow -> Polars
        arrow_table = conn.sql(
            f"SELECT {select_cols} FROM {table} LIMIT ?", params=[args.limit]
        ).to_arrow_table()
        df = pl.from_arrow(arrow_table)
        assert isinstance(df, pl.DataFrame)
        row = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
        total = int(row[0]) if row else 0

    print(df)
    print()
    print(f"{df.height} of {total:,} rows from '{args.table}' (limit {args.limit})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
