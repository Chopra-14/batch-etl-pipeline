import os
import pandas as pd
from sqlalchemy import create_engine
import pyarrow.parquet as pq

# Environment variables for PostgreSQL connection
POSTGRES_HOST = os.getenv('POSTGRES_HOST', 'postgres')
POSTGRES_PORT = os.getenv('POSTGRES_PORT', '5432')
POSTGRES_DB = os.getenv('POSTGRES_DB', 'analytics')
POSTGRES_USER = os.getenv('POSTGRES_USER', 'admin')
POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD', 'admin')

engine = create_engine(
    f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

def load_parquet_to_table(parquet_path: str, table_name: str):
    # Read Parquet into pandas DataFrame
    df = pd.read_parquet(parquet_path)
    # Write to PostgreSQL, replace existing data for idempotency
    df.to_sql(table_name, engine, if_exists='replace', index=False)
    print(f"Loaded {len(df)} rows into {table_name}")

def main():
    import sys
    if len(sys.argv) != 3:
        print("Usage: load_to_postgres.py <gold_path> <execution_date>")
        sys.exit(1)
    gold_path = sys.argv[1]  # e.g., s3a://gold/2023-01-01/
    execution_date = sys.argv[2]
    # Load DAU
    dau_path = os.path.join(gold_path, 'dau')
    load_parquet_to_table(dau_path, f"dau_{execution_date.replace('-', '_')}")
    # Load top products
    top_path = os.path.join(gold_path, 'top_products')
    load_parquet_to_table(top_path, f"top_products_{execution_date.replace('-', '_')}")

if __name__ == "__main__":
    main()
