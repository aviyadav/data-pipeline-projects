# Cleaner Data Pipelines with Python Configuration

A small, configuration-driven sales data pipeline. It generates a realistic
synthetic sales dataset, then loads, transforms, and persists it to an
embedded database (SQLite or DuckDB).

The repository ships **three interchangeable implementations** of the same
pipeline:

| Step | pandas + SQLite | Polars + SQLite | Polars + DuckDB |
| ---- | --------------- | --------------- | --------------- |
| Generate data | `gen_sales.py` | `gen_sales_pl.py` | `gen_sales_pl.py` |
| Run pipeline | `main.py` | `main_pl.py` | `main_pl_duckdb.py` |

All pipelines use the same `PipelineConfig` dataclass and read the same input
CSV, so the outputs are directly comparable.

## Project layout

```
.
├── gen_sales.py      # Synthetic data generator (streams CSV, no dataframe deps)
├── gen_sales_pl.py   # Same generator, building polars DataFrames
├── main.py           # Load -> transform -> save pipeline (pandas -> SQLite)
├── main_pl.py        # Load -> transform -> save pipeline (Polars -> SQLite)
├── main_pl_duckdb.py # Load -> transform -> save pipeline (Polars -> DuckDB)
├── view_sales.py     # Print rows from data/sales.db (SQLite) on screen
├── view_data_duck.py # Print rows from data/sales.duckdb on screen
├── data/
│   ├── sales.csv     # Generated dataset (input to the pipelines)
│   ├── sales.db      # SQLite database written by the pipelines
│   └── sales.duckdb  # DuckDB database written by main_pl_duckdb.py
├── pyproject.toml    # Dependencies (pandas, polars, pyarrow, pysqlite3, duckdb)
└── README.md
```

## Requirements

- Python **3.14+**
- [uv](https://docs.astral.sh/uv/) for dependency management (recommended)

Dependencies are declared in `pyproject.toml`. With `uv`, create the environment
and install them with:

```bash
uv sync
```

On Windows this creates `.venv\Scripts\python.exe`, which is used in the
commands below. (On macOS/Linux it would be `.venv/bin/python`.)

## Dataset schema

Each row is an order with the following columns:

| Column | Description |
| ------ | ----------- |
| `Order_ID` | Unique order id (`ORD-##########`) |
| `Order_Date`, `Ship_Date` | ISO dates (`YYYY-MM-DD`) |
| `Customer_ID` | Customer id (`CUST-#######`) |
| `Customer_Segment` | Consumer / SMB / Enterprise / Government |
| `Region`, `Country` | Geography (region implies currency) |
| `Channel` | Online / Retail / Partner / Wholesale |
| `Product_Category`, `Product_Name` | Catalog item sold |
| `Sales_Rep` | Sales representative |
| `Payment_Method` | Credit Card / Bank Transfer / PayPal / Invoice / Debit Card |
| `Currency` | USD / EUR / JPY / BRL / AED |
| `Units_Sold`, `Unit_Price`, `Discount_Pct` | Order quantities and pricing |
| `Gross_Sales`, `Discount_Amount`, `Net_Sales` | Derived revenue |
| `Unit_Cost`, `COGS` | Cost figures |
| `Profit` | Net sales minus cost of goods sold |
| `Order_Status` | Completed / Shipped / Pending / Cancelled / Returned |

### Enforced invariants

Every generated row is internally consistent:

```
Gross_Sales     = Units_Sold * Unit_Price
Discount_Amount = Gross_Sales * Discount_Pct / 100
Net_Sales       = Gross_Sales - Discount_Amount
COGS            = Units_Sold * Unit_Cost
Profit          = Net_Sales - COGS
```

`main.py` / `main_pl.py` / `main_pl_duckdb.py` additionally derive:

```
Gross_profit = Net_Sales - Gross_Sales
```

## Generating data

The generators write the CSV in parallel part files that are concatenated into a
single file with one header row.

```bash
# pandas-era generator (streams CSV strings directly)
uv run python gen_sales.py --rows 100000 --out data/sales.csv

# polars generator (builds polars DataFrames per worker)
uv run python gen_sales_pl.py --rows 100000 --out data/sales.csv
```

Common options:

| Flag | Default | Meaning |
| ---- | ------- | ------- |
| `--rows` | `1000` | Number of rows to generate |
| `--workers` | `min(16, cpu_count)` | Parallel worker processes |
| `--out` | `data/sales.csv` | Output CSV path |
| `--seed` | `20261128` | Base random seed (reproducible output) |
| `--keep-parts` | off | Keep the intermediate `_parts/` files |

Example output:

```
done: data/sales.csv | rows=100,000 | bytes=20,012,345 (0.02 GiB) | 1.1s | 92,123 rows/s
totals: gross=372,987,654.32 net=332,876,543.21 units=612,345
```

## Running the pipeline

All pipelines read `data/sales.csv`, add the `Gross_profit` column, and write
the result to the `sales_summary` table, replacing any existing table.

```bash
# pandas -> SQLite (data/sales.db)
uv run python main.py

# Polars -> SQLite (data/sales.db)
uv run python main_pl.py

# Polars -> DuckDB (data/sales.duckdb)
uv run python main_pl_duckdb.py
```

## Inspecting the data

`view_sales.py` reads the SQLite database and prints the contents of a table
on screen, limited to 20 rows by default:

```bash
uv run python view_sales.py
uv run python view_sales.py --limit 5 --columns Order_ID Region Net_Sales Profit
```

`view_sales.py` uses only the standard library (`sqlite3`), formats numeric
columns right-aligned, and caps each column at 20 characters (longer values are
truncated with `...`).

| Flag | Default | Meaning |
| ---- | ------- | ------- |
| `--db` | `data/sales.db` | Database to read |
| `--table` | `sales_summary` | Table to display |
| `--limit` | `20` | Maximum rows to show |
| `--columns` | all columns | Optional subset of columns (case-insensitive) |

If the table or database does not exist, the script prints a helpful error
(and lists the available tables) instead of a traceback.

`view_data_duck.py` is the equivalent viewer for the DuckDB database. It
queries with DuckDB, materialises results through PyArrow, and renders them
with Polars. It accepts the same `--db` / `--table` / `--limit` / `--columns`
flags (defaults: `data/sales.duckdb`, `sales_summary`, 20 rows):

```bash
uv run python view_data_duck.py
uv run python view_data_duck.py --limit 5 --columns Order_ID Region Net_Sales Gross_profit
```

### Configuration

All implementations are driven by a `PipelineConfig` dataclass:

```python
config = PipelineConfig(
    input_path="data/sales.csv",
    db_path="data/sales.db",        # data/sales.duckdb for the DuckDB variant
    target_table="sales_summary",
)
```

`run_pipeline(config)` composes the three steps and returns the transformed
frame:

1. `load_data` – read the CSV (`pd.read_csv` / `pl.read_csv`)
2. `transform_data` – add the `Gross_profit` column
3. `save_data` – write to SQLite (`to_sql` / stdlib `sqlite3`) or to DuckDB
   (`CREATE OR REPLACE TABLE ... AS SELECT`)

You can call `run_pipeline` with a different config from your own script to
point the pipeline at another file or database.

## Notes on the Polars implementation

- **Generation** (`gen_sales_pl.py`): random base attributes are collected per
  worker, then the five financial columns are computed with vectorised polars
  expressions. Each worker writes its part with `DataFrame.write_csv(...,
  include_header=...)`, and parts are concatenated byte-for-byte (same strategy
  as `gen_sales.py`). Numeric columns are written as real numbers rather than
  fixed two-decimal strings, which is the usual polars CSV behaviour.
- **Pipeline** (`main_pl.py`): loading and the derived-column transform use
  polars expressions. Persistence writes through the standard-library
  `sqlite3` module using `DataFrame.rows()`, so no SQLAlchemy/ADBC driver is
  required (polars' `write_database` needs one of those).
- **DuckDB pipeline** (`main_pl_duckdb.py`): identical load/transform steps, but
  `save_data` connects to a DuckDB file, registers the polars frame as a view
  (zero-copy via the Arrow interface), and materialises it with
  `CREATE OR REPLACE TABLE ... AS SELECT`. DuckDB is an embedded analytical
  engine, so `data/sales.duckdb` can be queried with full SQL (aggregations,
  window functions, joins) without running a server.
