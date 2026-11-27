import pandas as pd
import _sqlite3

from dataclasses import dataclass

@dataclass
class PipelineConfig:
    input_path: str
    db_path: str
    target_table: str

def load_data(config: PipelineConfig) -> pd.DataFrame:
    # retuens a pandas dataframe
    return pd.read_csv(config.input_path)

def transform_data(df: pd.DataFrame) -> pd.DataFrame:
    # Calculates the gross profit by substracting gross from net
    df["Gross_profit"] = df["Net_Sales"] - df["Gross_Sales"]
    return df

def save_data(df: pd.DataFrame, config: PipelineConfig) -> None:
    # saves data to the database
    with _sqlite3.connect(config.db_path) as conn:
        df.to_sql(
            config.target_table,
            conn,
            if_exists="replace",
            index=False
        )

# Configuration settings
config = PipelineConfig(
    input_path="data/sales.csv",
    db_path="data/sales.db",
    target_table="sales_summary"
)

def run_pipeline(config: PipelineConfig) -> pd.DataFrame:
    """ Orchestrates the pipeline through function composition """
    data = load_data(config)
    transformed = transform_data(data)
    save_data(transformed, config)

    return transformed

def main():
    run_pipeline(config)


if __name__ == "__main__":
    main()
