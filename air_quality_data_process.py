import duckdb
from pathlib import Path

# Configuration
DB_PATH = r"D:\BigData\db"      # Path to your DuckDB file
DATA_DIR = r"D:\BigData\AirQualityData\data_files"      # Directory with CSV / Parquet input files
EXPORT_DIR = r"D:\BigData\AirQualityData\exports"        # Directory for output files


POLLUTANTS_MAP = {
    5: "PM10",
    7: "O3",
    8: "NO2",
    10: "CO",
    6001: "PM2.5"
}

# Columns used to determine uniqueness / deduplication
_UNIQUE_KEY_COLUMNS = ["Samplingpoint", "Pollutant", "Start", "End"]


def init_db():
    """Initialize DuckDB file and create pollutants reference table if missing."""
    con = duckdb.connect(DB_PATH)
    con.execute("""
        CREATE TABLE IF NOT EXISTS pollutants (
            pollutant_id INTEGER PRIMARY KEY,
            pollutant_name VARCHAR
        );
    """)

    for id, name in POLLUTANTS_MAP.items():
        con.execute("""
            INSERT INTO pollutants (pollutant_id, pollutant_name)
            VALUES (?, ?)
            ON CONFLICT (pollutant_id) DO UPDATE SET pollutant_name=excluded.pollutant_name;
        """, [id, name])
    con.execute("DROP TABLE IF EXISTS csv_data;")
    con.execute("DROP TABLE IF EXISTS parquet_data;")

    con.close()
    print("Pollutants table initialized.")


def _get_table_columns(con, table_name: str):
    # Ordered target columns
    return [r[0] for r in con.execute(f"""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_name = '{table_name}'
        ORDER BY ordinal_position
    """).fetchall()]

def _get_source_columns_csv(con, file_path: str):
    # Column names DuckDB infers for this CSV
    return [r[0] for r in con.execute(f"""
        DESCRIBE SELECT * FROM read_csv_auto('{file_path}', header=True)
    """).fetchall()]

def _get_source_columns_parquet(con, file_path: str):
    return [r[0] for r in con.execute(f"""
        DESCRIBE SELECT * FROM read_parquet('{file_path}')
    """).fetchall()]

def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def load_csv_to_db(file_path, table_name="csv_data"):
    """Append CSV data to a DuckDB table (create table if it doesn't exist)."""
    con = duckdb.connect(DB_PATH)
    print(f"Loading CSV: {file_path}")

    table_exists = con.execute(f"""
        SELECT COUNT(*) FROM information_schema.tables
        WHERE table_name = '{table_name}'
    """).fetchone()[0] > 0

    if not table_exists:
        con.execute(f"""
            CREATE TABLE {table_name} AS
            SELECT * FROM read_csv_auto('{file_path}', header=True);
        """)
        print(f"Table '{table_name}' created.")
    else:
        target_cols = _get_table_columns(con, table_name)
        source_cols = set(_get_source_columns_csv(con, file_path))

        select_list = []
        for col in target_cols:
            if col in source_cols:
                select_list.append(_quote_ident(col))
            else:
                select_list.append(f"NULL AS {_quote_ident(col)}")

        select_expr = ", ".join(select_list)

        con.execute(f"""
            INSERT INTO {table_name}
            SELECT {select_expr}
            FROM read_csv_auto('{file_path}', header=True);
        """)
        print(f"Appended data from: {file_path}")

    con.close()


def load_parquet_to_db(file_path, table_name="parquet_data"):
    """Append Parquet data to a DuckDB table (create table if it doesn't exist)."""
    con = duckdb.connect(DB_PATH)
    print(f"Loading Parquet: {file_path}")

    table_exists = con.execute(f"""
        SELECT COUNT(*) FROM information_schema.tables
        WHERE table_name = '{table_name}'
    """).fetchone()[0] > 0

    if not table_exists:
        con.execute(f"""
            CREATE TABLE {table_name} AS
            SELECT * FROM read_parquet('{file_path}');
        """)
        print(f"Table '{table_name}' created.")
    else:
        target_cols = _get_table_columns(con, table_name)
        source_cols = set(_get_source_columns_parquet(con, file_path))

        select_list = []
        for col in target_cols:
            if col in source_cols:
                select_list.append(_quote_ident(col))
            else:
                select_list.append(f"NULL AS {_quote_ident(col)}")

        select_expr = ", ".join(select_list)

        con.execute(f"""
            INSERT INTO {table_name}
            SELECT {select_expr}
            FROM read_parquet('{file_path}');
        """)
        print(f"Appended data from: {file_path}")

    con.close()


def clean_data(input_table, output_table="output_data"):
    """
    Clean air-quality data:
      - Drop AggType, Validity, Verification, DataCapture, FkObservationLog
      - Remove rows with Validity < 0
      - Keep only selected pollutants (from POLLUTANT_MAP)
      - Join pollutant names from the reference table
    """
    con = duckdb.connect(DB_PATH)

    # Columns to keep in the output
    # drop_cols = {"AggType", "Validity", "Verification", "DataCapture", "FkObservationLog"}
    keep_cols = ["Samplingpoint", "Pollutant", "Start", "End", "Value", "Unit", "ResultTime"]

    all_cols = [r[0] for r in con.execute(f"DESCRIBE {input_table}").fetchall()]

    if "pollutant_id" in all_cols:
        pollutant_key = "pollutant_id"
    elif "Pollutant" in all_cols:
        pollutant_key = "Pollutant"
    else:
        con.close()
        raise ValueError(
            f"Could not find pollutant id column in {input_table}. "
            "Expected one of: 'pollutant_id' or 'Pollutant'."
        )

    select_items = []
    for col in all_cols:
        if col not in keep_cols:
            continue
        low = col.lower()
        if low == "end":
            select_items.append('"End" AS End_time')
        elif low == "start":
            select_items.append('"Start" AS Start_time')
        else:
            select_items.append(f'"{col}"')

    select_expr = ", ".join(select_items)

    pollutant_ids = ", ".join(str(x) for x in POLLUTANTS_MAP.keys())

    con.execute(f"""
            CREATE OR REPLACE TABLE "{output_table}" AS
            SELECT {select_expr}, p.pollutant_name AS Pollutant_name
            FROM "{input_table}" AS t
            LEFT JOIN pollutants AS p
              ON t."{pollutant_key}" = p.pollutant_id
            WHERE t."{pollutant_key}" IN ({pollutant_ids})
              AND t.Validity >= 0;
        """)

    con.close()


def export_table(table_name="output_data", format="parquet"):
    con = duckdb.connect(DB_PATH)
    export_path = Path(EXPORT_DIR)
    export_path.mkdir(parents=True, exist_ok=True)

    output_file = export_path / f"{table_name}.{format.lower()}"

    if format.lower() == "csv":
        con.execute(f"COPY {table_name} TO '{output_file}' (FORMAT CSV, HEADER, DELIMITER ',');")
    elif format.lower() == "parquet":
        con.execute(f"COPY {table_name} TO '{output_file}' (FORMAT PARQUET);")
    else:
        raise ValueError("Unsupported export format. Use 'csv' or 'parquet'.")

    con.close()
    print(f"Exported {table_name} → {output_file}")


def process_files(file_type="csv"):
    """Load, clean, and export all CSV and Parquet files from DATA_DIR."""
    for file in Path(DATA_DIR).glob("*"):
        if file.suffix.lower() == ".csv" and file_type == "csv":
            load_csv_to_db(file)
        elif file.suffix.lower() == ".parquet" and file_type == "parquet":
            load_parquet_to_db(file)
    clean_data("csv_data" if file_type == "csv" else "parquet_data")
    export_table(table_name="output_data", format="parquet")


if __name__ == "__main__":
    init_db()
    # process_files("csv")
    process_files("parquet")
