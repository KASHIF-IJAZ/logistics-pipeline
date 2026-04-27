"""
Loads silver layer Parquet files into PostgreSQL warehouse.
Reads local Parquet files using DuckDB then inserts into PostgreSQL.

Why DuckDB here?
DuckDB reads Parquet files natively and can stream rows to PostgreSQL
much faster than pandas for large files.
In production this would be Redshift COPY from S3.
The concept is identical — bulk load from files into warehouse.
"""
import psycopg2
import duckdb
import os
import pandas as pd
from pathlib import Path
from dotenv import load_dotenv
from datetime import datetime

load_dotenv()

PROJECT_ROOT = Path(__file__).parent.parent
BRONZE_DIR   = PROJECT_ROOT / "data" / "bronze"
SILVER_DIR   = PROJECT_ROOT / "data" / "silver"

def get_connection():
    return psycopg2.connect(
        host=os.getenv("PG_HOST"),
        port=os.getenv("PG_PORT"),
        dbname=os.getenv("PG_DB"),
        user=os.getenv("PG_USER"),
        password=os.getenv("PG_PASSWORD"),
    )

def load_parquet_to_pg(df: pd.DataFrame,
                       table: str,
                       con) -> int:
    """
    Loads a DataFrame into PostgreSQL using executemany.
    Handles NULL values and type conversions automatically.
    """
    if df.empty:
        return 0

    cur = con.cursor()

    # Truncate existing data
    cur.execute(f"TRUNCATE TABLE {table} CASCADE")
    con.commit()

    # Build INSERT statement
    cols        = list(df.columns)
    placeholders = ", ".join(["%s"] * len(cols))
    col_names    = ", ".join(cols)
    insert_sql   = f"""
        INSERT INTO {table} ({col_names})
        VALUES ({placeholders})
        ON CONFLICT DO NOTHING
    """

    # Convert DataFrame to list of tuples
    # Replace NaN with None for PostgreSQL NULL
    rows = []
    for _, row in df.iterrows():
        values = []
        for val in row:
            if pd.isna(val) if not isinstance(val, (list, dict)) else False:
                values.append(None)
            else:
                values.append(val)
        rows.append(tuple(values))

    # Batch insert
    batch_size = 1000
    inserted   = 0
    for i in range(0, len(rows), batch_size):
        batch = rows[i:i + batch_size]
        cur.executemany(insert_sql, batch)
        con.commit()
        inserted += len(batch)

    cur.close()
    return inserted

def load_all_tables():
    print("\n" + "="*55)
    print("  Loading Data into PostgreSQL Warehouse")
    print(f"  {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("="*55)

    con = get_connection()
    duck = duckdb.connect()

    # ── Dimension tables (from bronze) ─────────────────────────
    dim_tables = [
        ("warehouse.dim_warehouses",
         BRONZE_DIR / "dim" / "warehouses" / "warehouses_snapshot.parquet"),
        ("warehouse.dim_vehicles",
         BRONZE_DIR / "dim" / "vehicles"   / "vehicles_snapshot.parquet"),
        ("warehouse.dim_products",
         BRONZE_DIR / "dim" / "products"   / "products_snapshot.parquet"),
        ("warehouse.dim_routes",
         BRONZE_DIR / "dim" / "routes"     / "routes_snapshot.parquet"),
    ]

    print("\n  Loading dimension tables...")
    for table, path in dim_tables:
        if not path.exists():
            print(f"  SKIP {table}: file not found")
            continue
        df = duck.execute(
            f"SELECT * FROM read_parquet('{path}')"
        ).df()
        # Fix datetime columns
        # Fix boolean columns
        # Fix boolean columns
        for col in df.select_dtypes(include=["bool"]).columns:
            df[col] = df[col].astype(object).where(df[col].notna(), None)

        # Drop Hive partition columns not in PostgreSQL schema
        hive_cols = ["year", "month", "day"]
        df = df.drop(columns=[c for c in hive_cols if c in df.columns])

        count = load_parquet_to_pg(df, table, con)

        # Drop Hive partition columns not in PostgreSQL schema
        hive_cols = ["year", "month", "day"]
        df = df.drop(columns=[c for c in hive_cols if c in df.columns])

        count = load_parquet_to_pg(df, table, con)
        print(f"  OK  {table}: {count:,} rows")

    # ── Fact tables (from silver if exists, else bronze) ───────
    fact_tables = [
        ("warehouse.fact_shipments",
         SILVER_DIR,
         BRONZE_DIR / "shipments"),
        ("warehouse.fact_deliveries",
         SILVER_DIR,
         BRONZE_DIR / "deliveries"),
        ("warehouse.fact_costs",
         SILVER_DIR,
         BRONZE_DIR / "costs"),
        ("warehouse.fact_inventory",
         None,
         BRONZE_DIR / "inventory"),
    ]

    print("\n  Loading fact tables...")
    for table, silver_path, bronze_path in fact_tables:
        table_name = table.split(".")[1].replace("fact_", "")

        # Try silver first, fall back to bronze
        silver_file = None
        if silver_path:
            silver_file = silver_path / table_name
            silver_parquets = list(silver_file.glob("**/*.parquet")) \
                if silver_file.exists() else []
        else:
            silver_parquets = []

        if silver_parquets:
            path_str = str(silver_file).replace("\\", "/")
            df = duck.execute(f"""
                SELECT * FROM read_parquet(
                    '{path_str}/**/*.parquet',
                    union_by_name=true
                )
            """).df()
            source = "silver"
        elif bronze_path.exists():
            path_str = str(bronze_path).replace("\\", "/")
            df = duck.execute(f"""
                SELECT * FROM read_parquet(
                    '{path_str}/**/*.parquet',
                    union_by_name=true
                )
            """).df()
            source = "bronze"
        else:
            print(f"  SKIP {table}: no data found")
            continue

        # Fix datetime columns
        for col in df.select_dtypes(include=["datetime64"]).columns:
            df[col] = df[col].astype(str).replace("NaT", None)

        # Fix boolean columns
        # Fix boolean columns
        for col in df.select_dtypes(include=["bool"]).columns:
            df[col] = df[col].astype(object).where(df[col].notna(), None)

        # Drop Hive partition columns not in PostgreSQL schema
        hive_cols = ["year", "month", "day"]
        df = df.drop(columns=[c for c in hive_cols if c in df.columns])

        

        count = load_parquet_to_pg(df, table, con)
        print(f"  OK  {table}: {count:,} rows ({source})")

    con.close()
    duck.close()

def verify_warehouse():
    print("\n" + "="*55)
    print("  Verifying PostgreSQL Warehouse")
    print("="*55)

    con = get_connection()
    cur = con.cursor()

    # Row counts
    print("\n  Table row counts:")
    tables = [
        "warehouse.dim_warehouses",
        "warehouse.dim_vehicles",
        "warehouse.dim_products",
        "warehouse.dim_routes",
        "warehouse.fact_shipments",
        "warehouse.fact_deliveries",
        "warehouse.fact_costs",
        "warehouse.fact_inventory",
    ]
    for t in tables:
        cur.execute(f"SELECT COUNT(*) FROM {t}")
        count = cur.fetchone()[0]
        name  = t.split(".")[1]
        print(f"  {name:<25} {count:>8,} rows")

    # On-time delivery rate
    print("\n  On-time delivery rate by priority:")
    cur.execute("""
        SELECT
            priority,
            COUNT(*)                                        AS total,
            SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END)    AS on_time,
            ROUND(100.0 *
                SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END)
                / NULLIF(COUNT(*), 0), 1)                   AS pct
        FROM warehouse.fact_shipments
        WHERE status = 'delivered'
        GROUP BY priority
        ORDER BY pct DESC
    """)
    rows = cur.fetchall()
    print(f"  {'Priority':<15} {'Total':>8} {'On-time':>8} {'Pct':>6}")
    print(f"  {'-'*42}")
    for row in rows:
        print(f"  {str(row[0]):<15} {row[1]:>8,} "
              f"{row[2]:>8,} {float(row[3]):>5.1f}%")

    # Cost by carrier
    print("\n  Average shipping cost by carrier:")
    cur.execute("""
        SELECT
            v.carrier,
            COUNT(*)                         AS shipments,
            ROUND(AVG(c.total_cost_usd)::numeric, 2)  AS avg_cost,
            ROUND(AVG(c.cost_per_kg_usd)::numeric, 4) AS avg_per_kg
        FROM warehouse.fact_costs c
        JOIN warehouse.dim_vehicles v ON c.vehicle_id = v.vehicle_id
        GROUP BY v.carrier
        ORDER BY avg_cost DESC
    """)
    rows = cur.fetchall()
    print(f"  {'Carrier':<20} {'Shipments':>10} {'Avg Cost':>10}")
    print(f"  {'-'*44}")
    for row in rows:
        print(f"  {str(row[0]):<20} {row[1]:>10,} "
              f"${float(row[2]):>9,.2f}")

    # Warehouse utilization
    print("\n  Top 5 warehouses by utilization:")
    cur.execute("""
        SELECT
            w.warehouse_name,
            w.city,
            ROUND(AVG(i.utilization_pct)::numeric, 1) AS avg_util
        FROM warehouse.fact_inventory i
        JOIN warehouse.dim_warehouses w
          ON i.warehouse_id = w.warehouse_id
        GROUP BY w.warehouse_name, w.city
        ORDER BY avg_util DESC
        LIMIT 5
    """)
    rows = cur.fetchall()
    for row in rows:
        print(f"  {str(row[0]):<35} {str(row[1]):<15} {row[2]}%")

    cur.close()
    con.close()
    print("\n  ✅ PostgreSQL warehouse verified")

if __name__ == "__main__":
    load_all_tables()
    verify_warehouse()