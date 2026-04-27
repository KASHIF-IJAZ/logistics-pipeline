import json
import uuid
import random
import pandas as pd
from datetime import datetime, timedelta
from pathlib import Path
from faker import Faker
import duckdb

fake   = Faker()
random.seed(99)

PROJECT_ROOT   = Path(__file__).parent.parent
BRONZE_DIR     = PROJECT_ROOT / "data" / "bronze"
DIM_DIR        = BRONZE_DIR / "dim"

# ── Load dimensions ────────────────────────────────────────────
def load_dimensions():
    con = duckdb.connect()
    wh = con.execute(f"""
        SELECT * FROM read_parquet(
            '{DIM_DIR}/warehouses/warehouses_snapshot.parquet'
        )
    """).df()
    vh = con.execute(f"""
        SELECT * FROM read_parquet(
            '{DIM_DIR}/vehicles/vehicles_snapshot.parquet'
        ) WHERE is_active = true
    """).df()
    pr = con.execute(f"""
        SELECT * FROM read_parquet(
            '{DIM_DIR}/products/products_snapshot.parquet'
        )
    """).df()
    rt = con.execute(f"""
        SELECT * FROM read_parquet(
            '{DIM_DIR}/routes/routes_snapshot.parquet'
        ) WHERE is_active = true
    """).df()
    return wh, vh, pr, rt

# ── Shipments ──────────────────────────────────────────────────
SHIPMENT_STATUSES = [
    "delivered", "delivered", "delivered",
    "in_transit", "pending", "delayed", "failed", "returned"
]
PRIORITIES = ["standard", "standard", "standard", "express", "overnight"]

def generate_shipments(wh, vh, pr, rt, n=5000) -> pd.DataFrame:
    """
    Central fact table. One row per shipment.

    Key design decisions:
    - actual_delivery_date is NULL if not yet delivered (realistic)
    - is_on_time derived from SLA vs actual delivery
    - total_weight drives cost calculation
    - priority affects which vehicle type is chosen
    """
    rows = []
    wh_ids = wh["warehouse_id"].tolist()
    vh_ids = vh["vehicle_id"].tolist()
    pr_ids = pr["product_id"].tolist()
    rt_ids = rt["route_id"].tolist()

    # Map route to warehouses for consistency
    rt_map = {r["route_id"]: r
              for _, r in rt.iterrows()}

    for _ in range(n):
        route_id   = random.choice(rt_ids)
        route      = rt_map[route_id]
        priority   = random.choice(PRIORITIES)
        status     = random.choice(SHIPMENT_STATUSES)

        # Shipment created in last 90 days
        created_at = datetime.now() - timedelta(
            days=random.randint(0, 90),
            hours=random.randint(0, 23)
        )

        # SLA based on route transit days and priority
        sla_days = route["standard_transit_days"]
        if priority == "express":
            sla_days = max(1, sla_days - 1)
        elif priority == "overnight":
            sla_days = 1

        sla_date = created_at + timedelta(days=sla_days)

        # Actual delivery date only if delivered
        actual_delivery = None
        is_on_time      = None
        if status == "delivered":
            delay_days     = random.choices(
                [-1, 0, 0, 0, 1, 2, 5],
                weights=[5, 30, 30, 20, 8, 5, 2]
            )[0]
            actual_delivery = sla_date + timedelta(days=delay_days)
            if actual_delivery > datetime.now():
                actual_delivery = datetime.now() - timedelta(hours=1)
            is_on_time = actual_delivery <= sla_date

        # Number of items and total weight
        num_items    = random.randint(1, 20)
        product_id   = random.choice(pr_ids)
        product_row  = pr[pr["product_id"] == product_id].iloc[0]
        total_weight = round(product_row["weight_kg"] * num_items, 2)
        total_value  = round(product_row["value_usd"]  * num_items, 2)

        rows.append({
            "shipment_id":          str(uuid.uuid4()),
            "route_id":             route_id,
            "origin_warehouse_id":  route["origin_warehouse_id"],
            "dest_warehouse_id":    route["destination_warehouse_id"],
            "vehicle_id":           random.choice(vh_ids),
            "product_id":           product_id,
            "customer_id":          str(uuid.uuid4())[:8],
            "customer_name":        fake.name(),
            "customer_email":       fake.email(),

            "num_items":            num_items,
            "total_weight_kg":      total_weight,
            "total_value_usd":      total_value,
            "priority":             priority,
            "status":               status,

            "created_at":           created_at.strftime("%Y-%m-%dT%H:%M:%S"),
            "sla_date":             sla_date.strftime("%Y-%m-%dT%H:%M:%S"),
            "actual_delivery_date": actual_delivery.strftime(
                                        "%Y-%m-%dT%H:%M:%S"
                                    ) if actual_delivery else None,
            "is_on_time":           is_on_time,
            "transit_days_actual":  (actual_delivery - created_at).days
                                    if actual_delivery else None,
            "transit_days_sla":     sla_days,

            "ingested_at":          datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
            "source_system":        "shipment_service_v2",
        })

    return pd.DataFrame(rows)

# ── Deliveries (attempts) ──────────────────────────────────────
DELIVERY_STATUSES = [
    "success", "success", "success",
    "failed_not_home", "failed_address", "rescheduled"
]

def generate_deliveries(shipments_df: pd.DataFrame,
                        n_attempts=8000) -> pd.DataFrame:
    """
    Every shipment has one or more delivery attempts.
    Failed attempts lead to rescheduling — common in real logistics.
    This table drives the delivery success rate KPI.
    """
    rows        = []
    ship_sample = shipments_df.sample(
        min(n_attempts, len(shipments_df)),
        replace=True
    )

    for _, ship in ship_sample.iterrows():
        created = datetime.strptime(
            ship["created_at"], "%Y-%m-%dT%H:%M:%S"
        )
        attempt_date = created + timedelta(
            days=random.randint(1, 5),
            hours=random.randint(8, 18)
        )
        if attempt_date > datetime.now():
            attempt_date = datetime.now() - timedelta(hours=1)

        status = random.choice(DELIVERY_STATUSES)

        rows.append({
            "delivery_id":      str(uuid.uuid4()),
            "shipment_id":      ship["shipment_id"],
            "attempt_number":   random.randint(1, 3),
            "status":           status,
            "driver_id":        f"DRV{random.randint(1, 100):04d}",
            "attempted_at":     attempt_date.strftime("%Y-%m-%dT%H:%M:%S"),
            "failure_reason":   status if status != "success" else None,
            "delivery_notes":   fake.sentence(nb_words=5)
                                if random.random() < 0.3 else None,
            "recipient_name":   fake.name()
                                if status == "success" else None,
            "ingested_at":      datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
            "source_system":    "delivery_service_v1",
        })

    return pd.DataFrame(rows)

# ── Inventory ──────────────────────────────────────────────────
def generate_inventory(wh, pr, days=30) -> pd.DataFrame:
    """
    Daily snapshot of stock levels per warehouse per product.
    utilization_pct = how full the warehouse is.
    This drives the warehouse utilization KPI.
    """
    rows   = []
    wh_ids = wh["warehouse_id"].tolist()
    pr_sample = pr.sample(min(30, len(pr)))["product_id"].tolist()

    for day_offset in range(days):
        snapshot_date = (
            datetime.now() - timedelta(days=day_offset)
        ).strftime("%Y-%m-%d")

        for wh_id in wh_ids:
            wh_row   = wh[wh["warehouse_id"] == wh_id].iloc[0]
            capacity = wh_row["capacity_pallets"]

            for prod_id in random.sample(
                pr_sample, random.randint(5, min(15, len(pr_sample)))
            ):
                quantity = random.randint(0, 200)
                rows.append({
                    "inventory_id":     str(uuid.uuid4()),
                    "warehouse_id":     wh_id,
                    "product_id":       prod_id,
                    "snapshot_date":    snapshot_date,
                    "quantity_units":   quantity,
                    "quantity_pallets": max(1, quantity // 20),
                    "utilization_pct":  round(
                        random.uniform(0.3, 0.95) * 100, 1
                    ),
                    "reorder_triggered": quantity < 20,
                    "ingested_at":      datetime.now().strftime(
                                            "%Y-%m-%dT%H:%M:%S"
                                        ),
                })

    return pd.DataFrame(rows)

# ── Costs ──────────────────────────────────────────────────────
def generate_costs(shipments_df: pd.DataFrame,
                   rt: pd.DataFrame,
                   vh: pd.DataFrame) -> pd.DataFrame:
    """
    One cost record per shipment — joins to routes and vehicles.
    fuel_surcharge and customs_fee add realism.
    This drives the cost per shipment KPI.
    """
    rows   = []
    rt_map = {r["route_id"]: r for _, r in rt.iterrows()}
    vh_map = {v["vehicle_id"]: v for _, v in vh.iterrows()}

    for _, ship in shipments_df.iterrows():
        route   = rt_map.get(ship["route_id"])
        vehicle = vh_map.get(ship["vehicle_id"])
        if route is None or vehicle is None:
            continue

        distance     = float(route["distance_km"])
        cost_per_km  = float(vehicle["cost_per_km_usd"])
        base_cost    = round(distance * cost_per_km, 2)
        fuel_surcharge = round(base_cost * random.uniform(0.05, 0.15), 2)
        handling_fee   = round(random.uniform(5, 50), 2)
        customs_fee    = round(
            random.uniform(20, 200), 2
        ) if route["is_international"] else 0.0
        total_cost     = round(
            base_cost + fuel_surcharge + handling_fee + customs_fee, 2
        )

        rows.append({
            "cost_id":          str(uuid.uuid4()),
            "shipment_id":      ship["shipment_id"],
            "route_id":         ship["route_id"],
            "vehicle_id":       ship["vehicle_id"],
            "base_cost_usd":    base_cost,
            "fuel_surcharge_usd": fuel_surcharge,
            "handling_fee_usd": handling_fee,
            "customs_fee_usd":  customs_fee,
            "total_cost_usd":   total_cost,
            "cost_per_kg_usd":  round(
                total_cost / max(ship["total_weight_kg"], 0.1), 4
            ),
            "billed_at":        ship["created_at"],
            "ingested_at":      datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
            "source_system":    "billing_service_v1",
        })

    return pd.DataFrame(rows)

# ── Save fact table ────────────────────────────────────────────
def save_fact(df: pd.DataFrame, name: str) -> Path:
    now  = datetime.now()
    path = (
        BRONZE_DIR / name
        / f"year={now.year}"
        / f"month={now.month:02d}"
        / f"day={now.day:02d}"
    )
    path.mkdir(parents=True, exist_ok=True)

    batch = str(uuid.uuid4())[:8]
    df.to_parquet(
        path / f"batch_{batch}.parquet",
        index=False, engine="pyarrow"
    )
    return path / f"batch_{batch}.parquet"

# ── Main ───────────────────────────────────────────────────────
def generate_all_facts():
    print("\n" + "="*55)
    print("  Generating Fact Tables")
    print("="*55)

    print("\n  Loading dimensions...")
    wh, vh, pr, rt = load_dimensions()
    print(f"  {len(wh)} warehouses, {len(vh)} vehicles, "
          f"{len(pr)} products, {len(rt)} routes")

    print("\n  Generating shipments (5000)...")
    shipments = generate_shipments(wh, vh, pr, rt, n=5000)
    save_fact(shipments, "shipments")
    on_time = shipments[shipments["is_on_time"] == True]
    print(f"  shipments  : {len(shipments)} rows")
    print(f"  on-time    : {len(on_time)} ({len(on_time)/len(shipments[shipments['status']=='delivered'])*100:.1f}%)")

    print("\n  Generating delivery attempts (8000)...")
    deliveries = generate_deliveries(shipments, n_attempts=8000)
    save_fact(deliveries, "deliveries")
    success = deliveries[deliveries["status"] == "success"]
    print(f"  deliveries : {len(deliveries)} rows")
    print(f"  success    : {len(success)} ({len(success)/len(deliveries)*100:.1f}%)")

    print("\n  Generating inventory snapshots (30 days)...")
    inventory = generate_inventory(wh, pr, days=30)
    save_fact(inventory, "inventory")
    print(f"  inventory  : {len(inventory)} rows")

    print("\n  Generating shipping costs...")
    costs = generate_costs(shipments, rt, vh)
    save_fact(costs, "costs")
    print(f"  costs      : {len(costs)} rows")
    print(f"  total cost : ${costs['total_cost_usd'].sum():,.2f}")

    print("\n" + "="*55)
    print("  ✅ All fact tables saved to bronze/")
    print("="*55 + "\n")

    return shipments, deliveries, inventory, costs


if __name__ == "__main__":
    generate_all_facts()