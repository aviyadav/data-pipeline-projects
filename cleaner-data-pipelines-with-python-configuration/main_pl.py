"""Sales data pipeline using Polars.

Polars variant of ``main.py``. It loads the generated CSV into a polars
``DataFrame``, adds a derived ``Gross_profit`` column, and persists the result
to SQLite. The pipeline is driven by a ``PipelineConfig`` dataclass, matching
the pandas version.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass

import polars as pl


@dataclass
class PipelineConfig:
    input_path: str
    db_path: str
    target_table: str


def load_data(config: PipelineConfig) -> pl.DataFrame:
    # returns a polars dataframe
    return pl.read_csv(config.input_path)


def transform_data(df: pl.DataFrame) -> pl.DataFrame:
    # Gross profit is the difference between net and gross sales
    return df.with_columns(
        (pl.col("Net_Sales") - pl.col("Gross_Sales")).alias("Gross_profit")
    )


def save_data(df: pl.DataFrame, config: PipelineConfig) -> None:
    # saves data to the database, replacing any existing table
    columns = ", ".join(f'"{c}"' for c in df.columns)
    placeholders = ", ".join("?" for _ in df.columns)
    with sqlite3.connect(config.db_path) as conn:
        conn.execute(f'DROP TABLE IF EXISTS "{config.target_table}"')
        conn.execute(f'CREATE TABLE "{config.target_table}" ({columns})')
        conn.executemany(
            f'INSERT INTO "{config.target_table}" ({columns}) VALUES ({placeholders})',
            df.rows(),
        )


# Configuration settings
config = PipelineConfig(
    input_path="data/sales.csv",
    db_path="data/sales.db",
    target_table="sales_summary",
)


def run_pipeline(config: PipelineConfig) -> pl.DataFrame:
    """Orchestrates the pipeline through function composition."""
    data = load_data(config)
    transformed = transform_data(data)
    save_data(transformed, config)

    return transformed


def main() -> None:
    run_pipeline(config)


if __name__ == "__main__":
    main()
