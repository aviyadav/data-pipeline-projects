"""Sales data pipeline using Polars and DuckDB.

DuckDB variant of ``main_pl.py``. It loads the generated CSV into a polars
``DataFrame``, adds a derived ``Gross_profit`` column, and persists the result
to a DuckDB database file. The pipeline is driven by the same
``PipelineConfig`` dataclass as the pandas and Polars/SQLite versions.
"""

from __future__ import annotations

from dataclasses import dataclass

import duckdb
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
    table = config.target_table.replace('"', '""')
    with duckdb.connect(config.db_path) as conn:
        # Register the polars frame as a DuckDB view (zero-copy via Arrow)
        # and materialise it as the target table.
        conn.register("pipeline_df", df)
        conn.execute(
            f'CREATE OR REPLACE TABLE "{table}" AS SELECT * FROM pipeline_df'
        )
        conn.unregister("pipeline_df")


# Configuration settings
config = PipelineConfig(
    input_path="data/sales.csv",
    db_path="data/sales.duckdb",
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
