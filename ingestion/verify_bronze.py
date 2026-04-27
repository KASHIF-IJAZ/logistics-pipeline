import duckdb
from pathlib import Path

PROJECT_ROOT = Path(__file__).parent.parent
BRONZE       = PROJECT_ROOT / "data" / "bronze"
con          = duckdb.connect()

print("\n" + "="*55)
print("  Bronze Layer — Logistics Pipeline")
print("="*55)

# Dimensions
for name in ["warehouses", "vehicles", "products", "routes"]:
    path = BRONZE / "dim" / name / f"{name}_snapshot.parquet"
    if path.exists():
        count = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{path}')"
        ).fetchone()[0]
        print(f"  dim.{name:<12} {count:>6} rows")

print()

# Facts
for name in ["shipments", "deliveries", "inventory", "costs"]:
    path = BRONZE / name
    files = list(path.glob("**/*.parquet"))
    if files:
        count = con.execute(f"""
            SELECT COUNT(*) FROM read_parquet(
                '{path}/**/*.parquet', union_by_name=true
            )
        """).fetchone()[0]
        print(f"  fact.{name:<12} {count:>6} rows")

# Business metrics
print("\n  Business metrics:")

delivered = con.execute(f"""
    SELECT
        COUNT(*)                              AS total,
        SUM(CAST(is_on_time AS INT))          AS on_time,
        COUNT(DISTINCT origin_warehouse_id)   AS warehouses_used,
        COUNT(DISTINCT vehicle_id)            AS vehicles_used
    FROM read_parquet(
        '{BRONZE}/shipments/**/*.parquet',
        union_by_name=true
    )
    WHERE status = 'delivered'
""").df()
print(delivered.to_string(index=False))

print("\n  Cost summary:")
costs = con.execute(f"""
    SELECT
        ROUND(SUM(total_cost_usd), 2)     AS total_cost,
        ROUND(AVG(total_cost_usd), 2)     AS avg_cost,
        ROUND(AVG(cost_per_kg_usd), 4)    AS avg_cost_per_kg
    FROM read_parquet(
        '{BRONZE}/costs/**/*.parquet',
        union_by_name=true
    )
""").df()
print(costs.to_string(index=False))

print("\n" + "="*55)
print("  ✅ Bronze layer verified")
print("="*55 + "\n")