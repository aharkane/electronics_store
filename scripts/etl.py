"""
Electronics Store — ETL Pipeline
================================
Extract:   Read JSON files from staging directory
Transform: Clean, calculate totals, add TVA, categorize
Load:      Insert into PostgreSQL tables
"""

import json
import os
import glob
import psycopg2
from datetime import datetime

# ---------------------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------------------
STAGING_DIR = os.environ.get("STAGING_DIR", "/opt/airflow/data/staging")

DB_CONFIG = {
    "host": os.environ.get("POSTGRES_HOST", "postgres"),
    "port": os.environ.get("POSTGRES_PORT", "5432"),
    "dbname": os.environ.get("POSTGRES_DB", "electronics_db"),
    "user": os.environ.get("POSTGRES_USER", "electronics"),
    "password": os.environ.get("POSTGRES_PASSWORD", "electronics2024"),
}

TVA_RATE = 0.20  # 20% French VAT


# ===========================================================================
# EXTRACT
# ===========================================================================
def extract():
    """
    Read the most recent batch of JSON files from the staging directory.
    Returns a dict with customers, orders, and order_lines lists.
    """
    print("=" * 60)
    print("EXTRACT — Reading from staging directory")
    print("=" * 60)

    data = {"customers": [], "orders": [], "order_lines": []}

    for data_type in data.keys():
        pattern = os.path.join(STAGING_DIR, f"{data_type}_*.json")
        files = sorted(glob.glob(pattern))

        if not files:
            print(f"  ⚠ No {data_type} files found")
            continue

        # Read the most recent file
        latest_file = files[-1]
        with open(latest_file, "r", encoding="utf-8") as f:
            records = json.load(f)
            data[data_type] = records
            print(f"  ✓ {data_type}: {len(records)} records from {os.path.basename(latest_file)}")

    total = sum(len(v) for v in data.values())
    print(f"\n→ Total extracted: {total} records")
    return data


# ===========================================================================
# TRANSFORM
# ===========================================================================
def transform(raw_data):
    """
    Transform raw data:
    - Clean and validate fields
    - Calculate line totals (with discounts)
    - Calculate order totals
    - Add TVA (20%)
    - Categorize orders by value (petit/moyen/gros)
    - Flag premium customers
    """
    print("\n" + "=" * 60)
    print("TRANSFORM — Cleaning and enriching data")
    print("=" * 60)

    customers = raw_data["customers"]
    orders = raw_data["orders"]
    order_lines = raw_data["order_lines"]

    # --- Transform order lines: calculate line totals ---
    transformed_lines = []
    for line in order_lines:
        unit_price = float(line["unit_price"])
        quantity = int(line["quantity"])
        discount_pct = float(line.get("discount_percent", 0))

        subtotal_ht = unit_price * quantity
        discount_amount = subtotal_ht * (discount_pct / 100)
        total_ht = subtotal_ht - discount_amount
        total_tva = total_ht * TVA_RATE
        total_ttc = total_ht + total_tva

        transformed_line = {
            **line,
            "subtotal_ht": round(subtotal_ht, 2),
            "discount_amount": round(discount_amount, 2),
            "total_ht": round(total_ht, 2),
            "total_tva": round(total_tva, 2),
            "total_ttc": round(total_ttc, 2),
        }
        transformed_lines.append(transformed_line)

    print(f"  ✓ Calculated totals for {len(transformed_lines)} order lines")

    # --- Transform orders: aggregate line totals ---
    order_totals = {}
    order_item_counts = {}
    for line in transformed_lines:
        oid = line["order_id"]
        order_totals[oid] = order_totals.get(oid, 0) + line["total_ttc"]
        order_item_counts[oid] = order_item_counts.get(oid, 0) + line["quantity"]

    transformed_orders = []
    for order in orders:
        oid = order["order_id"]
        total = round(order_totals.get(oid, 0), 2)

        # Categorize by value
        if total < 50:
            value_category = "petit"
        elif total < 200:
            value_category = "moyen"
        else:
            value_category = "gros"

        transformed_order = {
            **order,
            "total_ttc": total,
            "item_count": order_item_counts.get(oid, 0),
            "value_category": value_category,
            "processed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        transformed_orders.append(transformed_order)

    print(f"  ✓ Enriched {len(transformed_orders)} orders with totals and categories")

    # --- Transform customers: clean and standardize ---
    transformed_customers = []
    for cust in customers:
        transformed_customer = {
            **cust,
            "first_name": cust["first_name"].strip().title(),
            "last_name": cust["last_name"].strip().upper(),
            "email": cust["email"].strip().lower(),
            "full_name": f"{cust['first_name'].strip().title()} {cust['last_name'].strip().upper()}",
        }
        transformed_customers.append(transformed_customer)

    print(f"  ✓ Cleaned {len(transformed_customers)} customer records")

    # --- Summary stats ---
    if transformed_orders:
        total_revenue = sum(o["total_ttc"] for o in transformed_orders)
        avg_order = total_revenue / len(transformed_orders)
        cancelled = sum(1 for o in transformed_orders if o["status"] == "annulée")
        print(f"\n  📊 Batch summary:")
        print(f"     Revenue TTC:     {total_revenue:>10.2f} €")
        print(f"     Avg order value: {avg_order:>10.2f} €")
        print(f"     Orders cancelled: {cancelled}")

    return {
        "customers": transformed_customers,
        "orders": transformed_orders,
        "order_lines": transformed_lines,
    }


# ===========================================================================
# LOAD
# ===========================================================================
def load(transformed_data):
    """
    Load transformed data into PostgreSQL.
    Uses INSERT ... ON CONFLICT to handle re-runs safely (idempotent).
    """
    print("\n" + "=" * 60)
    print("LOAD — Writing to PostgreSQL")
    print("=" * 60)

    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    try:
        # --- Load products FIRST (other tables reference this) ---
        from data_generator import PRODUCTS
        for p in PRODUCTS:
            cur.execute("""
                INSERT INTO products (product_id, name, category, unit_price)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (product_id) DO NOTHING;
            """, (p["product_id"], p["name"], p["category"], p["unit_price"]))
        print(f"  ✓ Loaded {len(PRODUCTS)} products (reference)")

        # --- Load customers (orders reference this) ---
        customers = transformed_data["customers"]
        for c in customers:
            cur.execute("""
                INSERT INTO customers (customer_id, first_name, last_name, email,
                                       city, postal_code, region, signup_date, is_premium)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (customer_id) DO UPDATE SET
                    email = EXCLUDED.email,
                    is_premium = EXCLUDED.is_premium;
            """, (
                c["customer_id"], c["first_name"], c["last_name"], c["email"],
                c["city"], c["postal_code"], c["region"], c["signup_date"],
                c["is_premium"],
            ))
        print(f"  ✓ Loaded {len(customers)} customers")

        # --- Load orders (order_lines reference this) ---
        orders = transformed_data["orders"]
        for o in orders:
            cur.execute("""
                INSERT INTO orders (order_id, customer_id, order_date, status,
                                    payment_method, shipping_city, shipping_postal_code,
                                    total_ttc, item_count, value_category, processed_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (order_id) DO UPDATE SET
                    status = EXCLUDED.status,
                    total_ttc = EXCLUDED.total_ttc,
                    processed_at = EXCLUDED.processed_at;
            """, (
                o["order_id"], o["customer_id"], o["order_date"], o["status"],
                o["payment_method"], o["shipping_city"], o["shipping_postal_code"],
                o["total_ttc"], o["item_count"], o["value_category"], o["processed_at"],
            ))
        print(f"  ✓ Loaded {len(orders)} orders")

        # --- Load order lines (last, since it references both products and orders) ---
        order_lines = transformed_data["order_lines"]
        for l in order_lines:
            cur.execute("""
                INSERT INTO order_lines (order_id, line_number, product_id, product_name,
                                         category, quantity, unit_price, discount_percent,
                                         subtotal_ht, discount_amount, total_ht,
                                         total_tva, total_ttc)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (order_id, line_number) DO UPDATE SET
                    total_ttc = EXCLUDED.total_ttc;
            """, (
                l["order_id"], l["line_number"], l["product_id"], l["product_name"],
                l["category"], l["quantity"], l["unit_price"], l["discount_percent"],
                l["subtotal_ht"], l["discount_amount"], l["total_ht"],
                l["total_tva"], l["total_ttc"],
            ))
        print(f"  ✓ Loaded {len(order_lines)} order lines")

        conn.commit()
        print(f"\n✓ All data committed to PostgreSQL!")

    except Exception as e:
        conn.rollback()
        print(f"\n✗ ERROR: {e}")
        raise
    finally:
        cur.close()
        conn.close()


# ===========================================================================
# CLEANUP
# ===========================================================================
def cleanup_staging():
    """Remove processed files from staging to avoid re-processing."""
    print("\n→ Cleaning up staging directory...")
    files = glob.glob(os.path.join(STAGING_DIR, "*.json"))
    for f in files:
        os.remove(f)
        print(f"  ✓ Removed {os.path.basename(f)}")
    print(f"→ Cleanup complete ({len(files)} files removed)")


# ===========================================================================
# MAIN — for testing outside Airflow
# ===========================================================================
if __name__ == "__main__":
    from data_generator import run_generator

    print("\n🚀 Running full ETL pipeline manually...\n")

    # Generate data
    run_generator()

    # Run ETL
    raw = extract()
    transformed = transform(raw)
    load(transformed)
    cleanup_staging()

    print("\n🎉 Pipeline complete!")
