"""
data_generator.py
==================
Generates a synthetic real-time e-commerce order stream dataset for the
"Real-Time E-Commerce Order Fraud Detection & Analytics" case study
(Jimmy Group - Big Data Essentials Course Project, May 2026).

The generator embeds REAL, learnable fraud patterns (not pure noise) so that
the MLlib model trained on this data has genuine predictive signal:
  - Very high order amounts increase fraud probability
  - New customers (few/no prior orders) increase fraud probability
  - "Crypto" and "gift_card" payment methods increase fraud probability
  - Orders placed in the 1am-5am window increase fraud probability
  - Very large shipping distances (cross-border) increase fraud probability
  - "unknown" device type increases fraud probability

Usage:
    python data_generator.py --rows 500000 --out ecommerce_orders.csv
    python data_generator.py --target-gb 1.0 --out ecommerce_orders_1gb.csv
"""

import argparse
import csv
import random
from datetime import datetime, timedelta

from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)

PRODUCT_CATEGORIES = [
    "Electronics", "Fashion", "Home & Kitchen", "Beauty", "Sports",
    "Books", "Toys", "Groceries", "Automotive", "Jewelry",
]
PAYMENT_METHODS = ["credit_card", "debit_card", "mobile_money", "paypal", "gift_card", "crypto"]
DEVICE_TYPES = ["mobile", "desktop", "tablet", "unknown"]
COUNTRIES = ["Rwanda", "Kenya", "Uganda", "Tanzania", "USA", "UK", "Germany", "Nigeria", "China", "India"]

BASE_START = datetime(2025, 1, 1)
BASE_END = datetime(2026, 5, 1)
TOTAL_SECONDS = int((BASE_END - BASE_START).total_seconds())

HEADER = [
    "order_id", "customer_id", "customer_age", "customer_country",
    "product_category", "product_price", "quantity", "total_amount",
    "payment_method", "device_type", "shipping_distance_km",
    "num_previous_orders", "is_new_customer", "order_timestamp",
    "hour_of_day", "day_of_week", "is_fraud",
]


def gen_row(order_id, n_customers):
    customer_id = random.randint(1, n_customers)
    customer_age = max(18, min(75, int(random.gauss(35, 12))))
    customer_country = random.choice(COUNTRIES)

    category = random.choice(PRODUCT_CATEGORIES)
    base_price = {
        "Electronics": 350, "Fashion": 60, "Home & Kitchen": 90, "Beauty": 40,
        "Sports": 70, "Books": 20, "Toys": 30, "Groceries": 25,
        "Automotive": 200, "Jewelry": 500,
    }[category]
    product_price = round(max(5, random.gauss(base_price, base_price * 0.4)), 2)
    quantity = random.choices([1, 2, 3, 4, 5], weights=[55, 25, 10, 6, 4])[0]
    total_amount = round(product_price * quantity, 2)

    payment_method = random.choices(
        PAYMENT_METHODS, weights=[35, 25, 20, 12, 5, 3]
    )[0]
    device_type = random.choices(DEVICE_TYPES, weights=[55, 35, 8, 2])[0]

    shipping_distance_km = round(max(1, random.gauss(300, 400)), 1)
    num_previous_orders = max(0, int(random.expovariate(1 / 6)))
    is_new_customer = 1 if num_previous_orders == 0 else 0

    offset_seconds = random.randint(0, TOTAL_SECONDS)
    order_ts = BASE_START + timedelta(seconds=offset_seconds)
    hour_of_day = order_ts.hour
    day_of_week = order_ts.weekday()  # 0=Monday

    # ---- Embedded fraud signal (logistic-ish score -> probability) ----
    score = -4.0
    if total_amount > 800:
        score += 2.0
    elif total_amount > 400:
        score += 0.8
    if is_new_customer:
        score += 1.3
    if payment_method in ("crypto", "gift_card"):
        score += 1.6
    if 1 <= hour_of_day <= 5:
        score += 1.1
    if shipping_distance_km > 900:
        score += 1.0
    if device_type == "unknown":
        score += 1.2
    score += random.gauss(0, 0.6)  # noise so it's not perfectly separable

    prob_fraud = 1 / (1 + pow(2.71828, -score))
    is_fraud = 1 if random.random() < prob_fraud else 0

    return [
        order_id, customer_id, customer_age, customer_country,
        category, product_price, quantity, total_amount,
        payment_method, device_type, shipping_distance_km,
        num_previous_orders, is_new_customer, order_ts.isoformat(),
        hour_of_day, day_of_week, is_fraud,
    ]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=None, help="Exact number of rows to generate")
    parser.add_argument("--target-gb", type=float, default=None, help="Target file size in GB (approx.)")
    parser.add_argument("--out", type=str, default="ecommerce_orders.csv")
    parser.add_argument("--n-customers", type=int, default=50000)
    args = parser.parse_args()

    if args.target_gb:
        # Empirically ~110 bytes/row for this schema -> estimate row count
        rows = int(args.target_gb * (1024 ** 3) / 110)
    elif args.rows:
        rows = args.rows
    else:
        rows = 200_000

    print(f"Generating {rows:,} rows -> {args.out}")
    with open(args.out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(HEADER)
        for i in range(1, rows + 1):
            writer.writerow(gen_row(i, args.n_customers))
            if i % 200_000 == 0:
                print(f"  ... {i:,} rows written")

    print("Done.")


if __name__ == "__main__":
    main()
