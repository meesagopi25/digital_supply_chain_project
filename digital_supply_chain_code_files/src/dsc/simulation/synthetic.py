"""Synthetic fallback generators that mimic the three Kaggle datasets.

Only used when you cannot download the Kaggle files. Output files have the SAME
file names and column headers, so every downstream notebook/pipeline is unchanged.
Pure pandas/numpy -> runs on serverless and locally.
"""
from __future__ import annotations

from datetime import datetime, timedelta

import numpy as np
import pandas as pd

MARKETS = {
    "Europe": ["Western Europe", "Northern Europe", "Southern Europe", "Eastern Europe"],
    "LATAM": ["Central America", "South America", "Caribbean"],
    "Pacific Asia": ["Southeast Asia", "South Asia", "Oceania", "Eastern Asia"],
    "USCA": ["US Center", "East of USA", "West of USA", "Canada"],
    "Africa": ["West Africa", "North Africa", "East Africa"],
}
SHIPPING = {  # mode -> scheduled days
    "Standard Class": 4, "Second Class": 2, "First Class": 1, "Same Day": 0,
}
CATEGORIES = [
    (1, "Laptops", 2, "Client Computing"), (2, "Desktops", 2, "Client Computing"),
    (3, "Monitors", 3, "Peripherals"), (4, "Docking Stations", 3, "Peripherals"),
    (5, "Rack Servers", 4, "Infrastructure"), (6, "Storage Arrays", 4, "Infrastructure"),
    (7, "Keyboards & Mice", 3, "Peripherals"), (8, "Workstations", 2, "Client Computing"),
]
DATACO_COLUMNS = [
    "Type", "Days for shipping (real)", "Days for shipment (scheduled)", "Benefit per order",
    "Sales per customer", "Delivery Status", "Late_delivery_risk", "Category Id", "Category Name",
    "Customer City", "Customer Country", "Customer Email", "Customer Fname", "Customer Id",
    "Customer Lname", "Customer Password", "Customer Segment", "Customer State", "Customer Street",
    "Customer Zipcode", "Department Id", "Department Name", "Latitude", "Longitude", "Market",
    "Order City", "Order Country", "Order Customer Id", "order date (DateOrders)", "Order Id",
    "Order Item Cardprod Id", "Order Item Discount", "Order Item Discount Rate", "Order Item Id",
    "Order Item Product Price", "Order Item Profit Ratio", "Order Item Quantity", "Sales",
    "Order Item Total", "Order Profit Per Order", "Order Region", "Order State", "Order Status",
    "Order Zipcode", "Product Card Id", "Product Category Id", "Product Description",
    "Product Image", "Product Name", "Product Price", "Product Status",
    "shipping date (DateOrders)", "Shipping Mode",
]


def _fmt(ts: datetime) -> str:
    return f"{ts.month}/{ts.day}/{ts.year} {ts.hour}:{ts.minute:02d}"


def generate_dataco(n_orders: int = 8000, start: str = "2017-01-01", days: int = 365,
                    n_customers: int = 1500, n_products: int = 120, seed: int = 42) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    start_dt = datetime.fromisoformat(start)
    products = []
    for pid in range(1, n_products + 1):
        cat = CATEGORIES[pid % len(CATEGORIES)]
        products.append((pid, cat, round(float(rng.uniform(20, 2500)), 2)))
    segments = ["Consumer", "Corporate", "Home Office"]
    customers = {
        cid: (f"First{cid}", f"Last{cid}", segments[cid % 3], f"City{cid % 50}", "EE. UU.", f"ST{cid % 20}")
        for cid in range(1, n_customers + 1)
    }
    rows, item_id = [], 1
    for oid in range(1, n_orders + 1):
        order_ts = start_dt + timedelta(minutes=int(rng.integers(0, days * 24 * 60)))
        cid = int(rng.integers(1, n_customers + 1))
        market = list(MARKETS)[int(rng.integers(0, len(MARKETS)))]
        region = MARKETS[market][int(rng.integers(0, len(MARKETS[market])))]
        mode = list(SHIPPING)[int(rng.choice(4, p=[0.6, 0.2, 0.15, 0.05]))]
        sched = SHIPPING[mode]
        real = max(0, sched + int(rng.choice([-1, 0, 0, 1, 2, 3])))
        status = "Late delivery" if real > sched else ("Advance shipping" if real < sched else "Shipping on time")
        if rng.random() < 0.04:
            status = "Shipping canceled"
        open_statuses = ["COMPLETE", "PENDING", "PROCESSING", "CLOSED"]
        order_status = "CANCELED" if status == "Shipping canceled" else str(rng.choice(open_statuses))
        ship_ts = order_ts + timedelta(days=real)
        fn, ln, seg, city, country, state = customers[cid]
        for _ in range(int(rng.integers(1, 5))):
            pid, (cat_id, cat_name, dep_id, dep_name), price = products[int(rng.integers(0, n_products))]
            qty = int(rng.integers(1, 6))
            disc_rate = float(rng.choice([0, 0.05, 0.1, 0.15, 0.2]))
            gross = round(price * qty, 2)
            disc = round(gross * disc_rate, 2)
            total = round(gross - disc, 2)
            ratio = round(float(rng.uniform(-0.2, 0.45)), 2)
            profit = round(total * ratio, 2)
            rows.append([
                str(rng.choice(["DEBIT", "TRANSFER", "PAYMENT", "CASH"])), real, sched, profit, total,
                status, int(real > sched), cat_id, cat_name, city, country, "XXXXXXXXX", fn, cid, ln,
                "XXXXXXXXX", seg, state, f"{cid} Main St", f"{10000 + cid}", dep_id, dep_name,
                round(float(rng.uniform(18, 45)), 6), round(float(rng.uniform(-120, -70)), 6), market,
                f"OrderCity{oid % 80}", f"Country{oid % 30}", cid, _fmt(order_ts), oid, pid, disc,
                disc_rate, item_id, price, ratio, qty, gross, total, profit, region, f"State{oid % 25}",
                order_status, "", pid, cat_id, "", "", f"Product {pid} {cat_name}", price, 0,
                _fmt(ship_ts), mode,
            ])
            item_id += 1
    return pd.DataFrame(rows, columns=DATACO_COLUMNS)


def generate_supply_chain(n_skus: int = 100, seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    types = ["haircare", "skincare", "cosmetics"]
    locations = ["Mumbai", "Kolkata", "Delhi", "Bangalore", "Chennai"]
    rows = []
    for i in range(n_skus):
        rows.append({
            "Product type": types[i % 3], "SKU": f"SKU{i}", "Price": round(float(rng.uniform(1, 100)), 2),
            "Availability": int(rng.integers(1, 100)), "Number of products sold": int(rng.integers(8, 1000)),
            "Revenue generated": round(float(rng.uniform(1000, 10000)), 2),
            "Customer demographics": str(rng.choice(["Male", "Female", "Non-binary", "Unknown"])),
            "Stock levels": int(rng.integers(0, 100)), "Lead times": int(rng.integers(1, 30)),
            "Order quantities": int(rng.integers(1, 96)), "Shipping times": int(rng.integers(1, 10)),
            "Shipping carriers": str(rng.choice(["Carrier A", "Carrier B", "Carrier C"])),
            "Shipping costs": round(float(rng.uniform(1, 10)), 2),
            "Supplier name": f"Supplier {int(rng.integers(1, 6))}", "Location": locations[i % 5],
            "Lead time": int(rng.integers(1, 30)), "Production volumes": int(rng.integers(100, 1000)),
            "Manufacturing lead time": int(rng.integers(1, 30)),
            "Manufacturing costs": round(float(rng.uniform(1, 100)), 2),
            "Inspection results": str(rng.choice(["Pass", "Fail", "Pending"])),
            "Defect rates": round(float(rng.uniform(0, 5)), 2),
            "Transportation modes": str(rng.choice(["Road", "Air", "Rail", "Sea"])),
            "Routes": str(rng.choice(["Route A", "Route B", "Route C"])),
            "Costs": round(float(rng.uniform(100, 1000)), 2),
        })
    return pd.DataFrame(rows)


def generate_pdm(n_machines: int = 100, start: str = "2015-01-01", hours: int = 24 * 14,
                 seed: int = 11) -> dict[str, pd.DataFrame]:
    rng = np.random.default_rng(seed)
    start_dt = datetime.fromisoformat(start)
    stamps = [start_dt + timedelta(hours=h) for h in range(hours)]
    tel = []
    for m in range(1, n_machines + 1):
        for ts in stamps:
            tel.append((ts.strftime("%Y-%m-%d %H:%M:%S"), m, rng.normal(170, 15), rng.normal(446, 50),
                        rng.normal(100, 10), rng.normal(40, 5)))
    telemetry = pd.DataFrame(tel, columns=["datetime", "machineID", "volt", "rotate", "pressure", "vibration"])
    n_err = max(1, len(telemetry) // 400)
    errs = telemetry.sample(n=n_err, random_state=seed)[["datetime", "machineID"]].copy()
    errs["errorID"] = [f"error{int(x)}" for x in rng.integers(1, 6, len(errs))]
    fails = telemetry.sample(n=max(1, n_err // 8), random_state=seed + 1)[["datetime", "machineID"]].copy()
    fails["failure"] = [f"comp{int(x)}" for x in rng.integers(1, 5, len(fails))]
    machines = pd.DataFrame({"machineID": range(1, n_machines + 1),
                             "model": [f"model{(m % 4) + 1}" for m in range(1, n_machines + 1)],
                             "age": rng.integers(0, 21, n_machines)})
    return {"PdM_telemetry.csv": telemetry, "PdM_errors.csv": errs,
            "PdM_failures.csv": fails, "PdM_machines.csv": machines}
