"""
Electronics Store — Data Generator
==================================
Simulates a realistic French e-commerce business generating:
- New customers
- New orders with order lines
- Product catalog (static, loaded once)

Each run produces a batch of JSON files in /opt/airflow/data/staging/
simulating what a real source system would produce.
"""

import json
import random
import os
from datetime import datetime, timedelta
from pathlib import Path

# ---------------------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------------------
STAGING_DIR = os.environ.get("STAGING_DIR", "/opt/airflow/data/staging")

# ---------------------------------------------------------------------------
# REFERENCE DATA — Products catalog of Electronics Store
# ---------------------------------------------------------------------------
PRODUCTS = [
    {"product_id": "PROD-001", "name": "Clavier mécanique RGB",       "category": "Informatique",   "unit_price": 89.99},
    {"product_id": "PROD-002", "name": "Souris sans fil ergonomique",  "category": "Informatique",   "unit_price": 45.50},
    {"product_id": "PROD-003", "name": "Écran 27 pouces 4K",          "category": "Informatique",   "unit_price": 349.00},
    {"product_id": "PROD-004", "name": "Casque Bluetooth ANC",        "category": "Audio",          "unit_price": 129.99},
    {"product_id": "PROD-005", "name": "Enceinte portable",           "category": "Audio",          "unit_price": 59.90},
    {"product_id": "PROD-006", "name": "Webcam HD 1080p",             "category": "Informatique",   "unit_price": 69.00},
    {"product_id": "PROD-007", "name": "Hub USB-C 7 ports",           "category": "Accessoires",    "unit_price": 34.99},
    {"product_id": "PROD-008", "name": "Tapis de souris XXL",         "category": "Accessoires",    "unit_price": 19.90},
    {"product_id": "PROD-009", "name": "Support écran réglable",      "category": "Mobilier",       "unit_price": 79.00},
    {"product_id": "PROD-010", "name": "Lampe de bureau LED",         "category": "Mobilier",       "unit_price": 42.50},
    {"product_id": "PROD-011", "name": "Câble HDMI 2.1 3m",           "category": "Accessoires",    "unit_price": 14.99},
    {"product_id": "PROD-012", "name": "Batterie externe 20000mAh",   "category": "Mobile",         "unit_price": 39.90},
    {"product_id": "PROD-013", "name": "Coque smartphone premium",    "category": "Mobile",         "unit_price": 24.99},
    {"product_id": "PROD-014", "name": "Chargeur rapide USB-C 65W",   "category": "Mobile",         "unit_price": 29.90},
    {"product_id": "PROD-015", "name": "Disque SSD externe 1To",      "category": "Stockage",       "unit_price": 89.00},
]

# French first names and last names for generating customers
FIRST_NAMES = [
    "Lucas", "Emma", "Louis", "Jade", "Hugo", "Léa", "Gabriel", "Manon",
    "Arthur", "Chloé", "Raphaël", "Alice", "Jules", "Lina", "Adam",
    "Camille", "Maël", "Sarah", "Noé", "Inès", "Nathan", "Zoé",
    "Tom", "Louise", "Théo", "Juliette", "Ethan", "Anna", "Sacha", "Mila",
]

LAST_NAMES = [
    "Martin", "Bernard", "Dubois", "Thomas", "Robert", "Richard", "Petit",
    "Durand", "Leroy", "Moreau", "Simon", "Laurent", "Lefebvre", "Michel",
    "Garcia", "David", "Bertrand", "Roux", "Vincent", "Fournier",
    "Morel", "Girard", "André", "Mercier", "Dupont", "Lambert", "Bonnet",
    "François", "Martinez", "Legrand",
]

# Cities in the Grand Est region and across France
CITIES = [
    {"city": "Metz",         "postal_code": "57000", "region": "Grand Est"},
    {"city": "Nancy",        "postal_code": "54000", "region": "Grand Est"},
    {"city": "Strasbourg",   "postal_code": "67000", "region": "Grand Est"},
    {"city": "Reims",        "postal_code": "51100", "region": "Grand Est"},
    {"city": "Mulhouse",     "postal_code": "68100", "region": "Grand Est"},
    {"city": "Thionville",   "postal_code": "57100", "region": "Grand Est"},
    {"city": "Colmar",       "postal_code": "68000", "region": "Grand Est"},
    {"city": "Paris",        "postal_code": "75001", "region": "Île-de-France"},
    {"city": "Lyon",         "postal_code": "69001", "region": "Auvergne-Rhône-Alpes"},
    {"city": "Marseille",    "postal_code": "13001", "region": "Provence-Alpes-Côte d'Azur"},
    {"city": "Toulouse",     "postal_code": "31000", "region": "Occitanie"},
    {"city": "Bordeaux",     "postal_code": "33000", "region": "Nouvelle-Aquitaine"},
    {"city": "Lille",        "postal_code": "59000", "region": "Hauts-de-France"},
    {"city": "Nantes",       "postal_code": "44000", "region": "Pays de la Loire"},
]

PAYMENT_METHODS = ["carte_bancaire", "paypal", "virement", "apple_pay"]
ORDER_STATUSES = ["confirmée", "en_préparation", "expédiée", "livrée", "annulée"]

# Weighted probabilities for order status (most orders are confirmed/shipped)
STATUS_WEIGHTS = [0.30, 0.25, 0.25, 0.15, 0.05]


def generate_customer_id():
    """Generate a unique customer ID."""
    return f"CLI-{random.randint(10000, 99999)}"


def generate_order_id():
    """Generate a unique order ID."""
    return f"CMD-{datetime.now().strftime('%Y%m%d')}-{random.randint(1000, 9999)}"


def generate_customers(n=None):
    """Generate a batch of new customers."""
    if n is None:
        n = random.randint(2, 8)  # 2 to 8 new customers per run

    customers = []
    for _ in range(n):
        city_info = random.choice(CITIES)
        first = random.choice(FIRST_NAMES)
        last = random.choice(LAST_NAMES)

        customer = {
            "customer_id": generate_customer_id(),
            "first_name": first,
            "last_name": last,
            "email": f"{first.lower()}.{last.lower()}@{random.choice(['gmail.com', 'orange.fr', 'free.fr', 'outlook.fr'])}",
            "city": city_info["city"],
            "postal_code": city_info["postal_code"],
            "region": city_info["region"],
            "signup_date": (datetime.now() - timedelta(days=random.randint(0, 365))).strftime("%Y-%m-%d"),
            "is_premium": random.random() < 0.2,  # 20% chance of premium
        }
        customers.append(customer)

    return customers


def generate_order_lines(order_id):
    """Generate 1 to 5 order lines for a given order."""
    n_lines = random.randint(1, 5)
    selected_products = random.sample(PRODUCTS, n_lines)

    lines = []
    for i, product in enumerate(selected_products, 1):
        quantity = random.randint(1, 4)
        # Occasional discount (15% chance)
        discount_pct = random.choice([0, 0, 0, 0, 5, 10, 15, 20]) if random.random() < 0.15 else 0

        line = {
            "order_id": order_id,
            "line_number": i,
            "product_id": product["product_id"],
            "product_name": product["name"],
            "category": product["category"],
            "quantity": quantity,
            "unit_price": product["unit_price"],
            "discount_percent": discount_pct,
        }
        lines.append(line)

    return lines


def generate_orders(customers, n=None):
    """Generate a batch of orders for given customers."""
    if n is None:
        n = random.randint(5, 20)  # 5 to 20 orders per run

    orders = []
    all_order_lines = []

    for _ in range(n):
        customer = random.choice(customers)
        order_id = generate_order_id()

        # Order date: sometime in the last 7 days
        order_date = datetime.now() - timedelta(
            days=random.randint(0, 6),
            hours=random.randint(0, 23),
            minutes=random.randint(0, 59),
        )

        status = random.choices(ORDER_STATUSES, weights=STATUS_WEIGHTS, k=1)[0]

        order = {
            "order_id": order_id,
            "customer_id": customer["customer_id"],
            "order_date": order_date.strftime("%Y-%m-%d %H:%M:%S"),
            "status": status,
            "payment_method": random.choice(PAYMENT_METHODS),
            "shipping_city": customer["city"],
            "shipping_postal_code": customer["postal_code"],
        }
        orders.append(order)

        # Generate lines for this order
        lines = generate_order_lines(order_id)
        all_order_lines.extend(lines)

    return orders, all_order_lines


def save_to_staging(customers, orders, order_lines):
    """Save generated data as JSON files in the staging directory."""
    Path(STAGING_DIR).mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    files = {
        f"customers_{timestamp}.json": customers,
        f"orders_{timestamp}.json": orders,
        f"order_lines_{timestamp}.json": order_lines,
    }

    saved_files = {}
    for filename, data in files.items():
        filepath = os.path.join(STAGING_DIR, filename)
        with open(filepath, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        saved_files[filename] = len(data)
        print(f"  ✓ {filename}: {len(data)} records")

    return saved_files


def run_generator():
    """Main entry point: generate a full batch of business data."""
    print("=" * 60)
    print("Electronics Store — Data Generator")
    print(f"Run time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 60)

    # Step 1: Generate customers
    customers = generate_customers()
    print(f"\n→ Generated {len(customers)} new customers")

    # Step 2: Generate orders (using these customers)
    orders, order_lines = generate_orders(customers)
    print(f"→ Generated {len(orders)} orders with {len(order_lines)} order lines")

    # Step 3: Save to staging
    print(f"\n→ Saving to {STAGING_DIR}...")
    saved = save_to_staging(customers, orders, order_lines)

    print(f"\n✓ Data generation complete!")
    return saved


if __name__ == "__main__":
    run_generator()
