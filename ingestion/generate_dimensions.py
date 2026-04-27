import json
import random
import pandas as pd
from pathlib import Path
from datetime import datetime
from faker import Faker

fake   = Faker()
random.seed(42)

PROJECT_ROOT = Path(__file__).parent.parent
DIM_DIR      = PROJECT_ROOT / "data" / "bronze" / "dim"

# ── Warehouses ─────────────────────────────────────────────────
CITIES = [
    ("Karachi",   "South", "Pakistan",  24.8607,  67.0011),
    ("Lahore",    "North", "Pakistan",  31.5204,  74.3587),
    ("Islamabad", "North", "Pakistan",  33.6844,  73.0479),
    ("Dubai",     "Gulf",  "UAE",       25.2048,  55.2708),
    ("Riyadh",    "Gulf",  "Saudi Arabia", 24.7136, 46.6753),
    ("Istanbul",  "West",  "Turkey",    41.0082,  28.9784),
    ("London",    "EU",    "UK",        51.5074,  -0.1278),
    ("Frankfurt", "EU",    "Germany",   50.1109,   8.6821),
    ("Singapore", "Asia",  "Singapore",  1.3521, 103.8198),
    ("Shanghai",  "Asia",  "China",     31.2304, 121.4737),
]

WAREHOUSE_TYPES = ["distribution_center", "fulfillment_center",
                   "cross_dock", "cold_storage"]

def generate_warehouses() -> pd.DataFrame:
    """
    Warehouses are the nodes in our logistics network.
    Each has a capacity (max pallets), type, and operating costs.
    SLA hours = promised delivery time from this warehouse.
    """
    rows = []
    for i, (city, region, country, lat, lon) in enumerate(CITIES, 1):
        rows.append({
            "warehouse_id":     f"WH{i:03d}",
            "warehouse_name":   f"{city} {random.choice(WAREHOUSE_TYPES).replace('_',' ').title()}",
            "city":             city,
            "region":           region,
            "country":          country,
            "latitude":         lat,
            "longitude":        lon,
            "warehouse_type":   random.choice(WAREHOUSE_TYPES),
            "capacity_pallets": random.choice([500, 1000, 2000, 5000]),
            "operating_cost_usd_day": random.randint(2000, 15000),
            "sla_hours":        random.choice([24, 48, 72]),
            "is_active":        True,
            "opened_date":      fake.date_between(
                                    start_date="-10y",
                                    end_date="-1y"
                                ).strftime("%Y-%m-%d"),
            "ingested_at":      datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
        })
    return pd.DataFrame(rows)

# ── Vehicles ───────────────────────────────────────────────────
CARRIERS = ["DHL", "FedEx", "Aramex", "UPS", "Local Courier"]
VEHICLE_TYPES = [
    ("motorcycle",  50,    0.08),
    ("van",         500,   0.15),
    ("truck",       5000,  0.25),
    ("container",   25000, 0.40),
    ("air_freight", 2000,  1.20),
]

def generate_vehicles() -> pd.DataFrame:
    """
    Vehicles are the edges in our logistics network.
    cost_per_km is key for the cost fact table.
    air_freight is fastest but most expensive.
    """
    rows = []
    for i in range(1, 51):
        vtype, capacity, cost_km = random.choice(VEHICLE_TYPES)
        rows.append({
            "vehicle_id":       f"VH{i:04d}",
            "vehicle_type":     vtype,
            "carrier":          random.choice(CARRIERS),
            "capacity_kg":      capacity,
            "cost_per_km_usd":  round(cost_km + random.uniform(-0.02, 0.02), 3),
            "avg_speed_kmh":    {
                                    "motorcycle":  60,
                                    "van":         80,
                                    "truck":       70,
                                    "container":   60,
                                    "air_freight": 800,
                                }[vtype],
            "registration":     fake.license_plate(),
            "is_active":        random.random() > 0.1,
            "ingested_at":      datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
        })
    return pd.DataFrame(rows)

# ── Products ───────────────────────────────────────────────────
CATEGORIES = {
    "Electronics":   (0.5,  3.0,   200, 2000),
    "Clothing":      (0.2,  1.5,   20,  200),
    "Food":          (0.3,  10.0,  5,   50),
    "Furniture":     (10.0, 80.0,  50,  500),
    "Pharmaceuticals":(0.1, 2.0,   50,  500),
    "Automotive":    (2.0,  20.0,  30,  300),
    "Books":         (0.3,  2.0,   5,   40),
    "Machinery":     (20.0, 200.0, 100, 5000),
}

def generate_products() -> pd.DataFrame:
    """
    Products have weight, value, and special handling requirements.
    is_hazardous and requires_cold_chain affect routing choices.
    """
    rows = []
    for i in range(1, 201):
        category = random.choice(list(CATEGORIES.keys()))
        min_w, max_w, min_v, max_v = CATEGORIES[category]
        rows.append({
            "product_id":        f"PRD{i:04d}",
            "product_name":      f"{fake.word().title()} {category[:-1] if category.endswith('s') else category}",
            "sku":               fake.bothify("??-####-??").upper(),
            "category":          category,
            "weight_kg":         round(random.uniform(min_w, max_w), 2),
            "value_usd":         round(random.uniform(min_v, max_v), 2),
            "is_hazardous":      category in ["Pharmaceuticals", "Automotive"]
                                 and random.random() < 0.2,
            "requires_cold_chain": category == "Food" and random.random() < 0.4,
            "dimensions_cm":     f"{random.randint(10,100)}x{random.randint(10,100)}x{random.randint(5,50)}",
            "ingested_at":       datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
        })
    return pd.DataFrame(rows)

# ── Routes ─────────────────────────────────────────────────────
def generate_routes(warehouses_df: pd.DataFrame) -> pd.DataFrame:
    """
    Routes connect pairs of warehouses.
    distance_km is used to calculate actual shipping cost.
    standard_transit_days is the SLA for this route.
    Not all warehouse pairs have a direct route — realistic.
    """
    wh_ids = warehouses_df["warehouse_id"].tolist()
    rows   = []
    route_num = 1

    for i, origin in enumerate(wh_ids):
        for dest in wh_ids[i+1:]:
            if random.random() < 0.6:
                origin_row = warehouses_df[
                    warehouses_df["warehouse_id"] == origin
                ].iloc[0]
                dest_row = warehouses_df[
                    warehouses_df["warehouse_id"] == dest
                ].iloc[0]

                # Approximate distance using lat/lon difference
                lat_diff = abs(origin_row["latitude"] - dest_row["latitude"])
                lon_diff = abs(origin_row["longitude"] - dest_row["longitude"])
                distance = round((lat_diff**2 + lon_diff**2)**0.5 * 111, 0)

                rows.append({
                    "route_id":               f"RT{route_num:04d}",
                    "origin_warehouse_id":    origin,
                    "destination_warehouse_id": dest,
                    "origin_city":            origin_row["city"],
                    "destination_city":       dest_row["city"],
                    "distance_km":            max(50, distance),
                    "standard_transit_days":  1 if distance < 500
                                              else 2 if distance < 2000
                                              else 5,
                    "is_international":       origin_row["country"]
                                              != dest_row["country"],
                    "route_type":             "air" if distance > 3000
                                              else "ground",
                    "is_active":              True,
                    "ingested_at":            datetime.now().strftime(
                                                  "%Y-%m-%dT%H:%M:%S"
                                              ),
                })
                route_num += 1

    return pd.DataFrame(rows)

# ── Save all dimensions ────────────────────────────────────────
def save_dimension(df: pd.DataFrame, name: str) -> Path:
    path = DIM_DIR / name
    path.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path / f"{name}_snapshot.parquet",
                  index=False, engine="pyarrow")
    df.to_json(path / f"{name}_snapshot.jsonl",
               orient="records", lines=True)
    return path / f"{name}_snapshot.parquet"

def generate_all_dimensions():
    print("\n" + "="*55)
    print("  Generating Dimension Tables")
    print("="*55)

    wh = generate_warehouses()
    save_dimension(wh, "warehouses")
    print(f"  warehouses : {len(wh)} rows")

    vh = generate_vehicles()
    save_dimension(vh, "vehicles")
    print(f"  vehicles   : {len(vh)} rows")

    pr = generate_products()
    save_dimension(pr, "products")
    print(f"  products   : {len(pr)} rows")

    rt = generate_routes(wh)
    save_dimension(rt, "routes")
    print(f"  routes     : {len(rt)} rows")

    print("\n  ✅ All dimension tables saved to bronze/dim/")
    return wh, vh, pr, rt


if __name__ == "__main__":
    generate_all_dimensions()