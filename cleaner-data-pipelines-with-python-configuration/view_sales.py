#!/usr/bin/env python3
"""Display the contents of the sales database on screen.

Reads the SQLite database in the data folder (``data/sales.db`` by default)
and prints the rows of a table (``sales_summary`` by default) as a formatted
text table, limited to 20 rows per run.

Examples:
    python view_sales.py
    python view_sales.py --limit 5
    python view_sales.py --columns Order_ID Region Net_Sales Profit
    python view_sales.py --table sales_summary --db data/sales.db
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import sys

DEFAULT_DB = "data/sales.db"
DEFAULT_TABLE = "sales_summary"
DEFAULT_LIMIT = 20

# Cap the display width of a single column; longer values are truncated.
MAX_COL_WIDTH = 20


def list_tables(conn: sqlite3.Connection) -> list[str]:
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"
    ).fetchall()
    return [name for (name,) in rows]


def table_columns(conn: sqlite3.Connection, table: str) -> list[str]:
    rows = conn.execute(
        "SELECT name FROM pragma_table_info(?) ORDER BY cid", (table,)
    ).fetchall()
    return [name for (name,) in rows]


def _quote_ident(name: str) -> str:
    return f'"{name.replace(chr(34), chr(34) * 2)}"'


def _cell(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, float):
        # 12 significant digits: keeps money readable (trims float noise
        # like -266.5100000000002) without losing precision on large values.
        return format(value, ".12g")
    return str(value)


def _truncate(text: str, width: int) -> str:
    if len(text) <= width:
        return text
    return text[: width - 3] + "..."


def display_table(
    conn: sqlite3.Connection,
    table: str,
    limit: int,
    columns: list[str] | None,
) -> None:
    all_columns = table_columns(conn, table)
    if not columns:
        columns = all_columns

    select_cols = ", ".join(_quote_ident(c) for c in columns)
    rows = conn.execute(
        f"SELECT {select_cols} FROM {_quote_ident(table)} LIMIT ?", (limit,)
    ).fetchall()
    total = conn.execute(
        f"SELECT COUNT(*) FROM {_quote_ident(table)}"
    ).fetchone()[0]

    # Right-align columns whose values are all numeric.
    numeric = [True] * len(columns)
    for row in rows:
        for i, value in enumerate(row):
            if value is not None and not isinstance(value, (int, float)):
                numeric[i] = False
    if not rows:
        numeric = [False] * len(columns)

    header = [_truncate(c, MAX_COL_WIDTH) for c in columns]
    cells = [[_truncate(_cell(v), MAX_COL_WIDTH) for v in row] for row in rows]

    widths = [len(h) for h in header]
    for row_cells in cells:
        for i, text in enumerate(row_cells):
            widths[i] = max(widths[i], len(text))

    def fmt(parts: list[str]) -> str:
        aligned = (
            text.rjust(width) if is_num else text.ljust(width)
            for text, width, is_num in zip(parts, widths, numeric)
        )
        return " | ".join(aligned)

    print(fmt(header))
    print("-+-".join("-" * w for w in widths))
    for row_cells in cells:
        print(fmt(row_cells))

    print()
    print(f"{len(cells)} of {total:,} rows from '{table}' (limit {limit})")


def main() -> int:
    ap = argparse.ArgumentParser(
        description="Display rows from the sales SQLite database on screen."
    )
    ap.add_argument(
        "--db", default=DEFAULT_DB,
        help=f"path to the SQLite database (default: {DEFAULT_DB})",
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

    with sqlite3.connect(args.db) as conn:
        tables = list_tables(conn)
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

        if args.columns:
            declared = {c.lower(): c for c in table_columns(conn, args.table)}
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
            args.columns = resolved

        display_table(conn, args.table, args.limit, args.columns)

    return 0


if __name__ == "__main__":
    sys.exit(main())
