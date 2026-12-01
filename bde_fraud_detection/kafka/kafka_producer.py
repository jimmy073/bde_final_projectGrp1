"""
kafka_producer.py
==================
Big Data Essentials Course Project - Jimmy Group
Real-Time E-Commerce Order Fraud Detection & Analytics

Reads the historical order dataset (from HDFS, or a local copy for testing)
row by row and publishes each row as a JSON message to the Kafka topic
"ecommerce-orders", simulating a real-time stream of incoming orders.

In production this script would be replaced by (or run alongside) a genuine
live event source; here it "replays" historical data at a configurable rate
to simulate real-time arrival, as permitted by the assignment brief
("Simulate or consume real-time data").

Usage:
    python kafka_producer.py --source hdfs --path /user/jimmy_group/ecommerce_project/raw/ecommerce_orders.csv
    python kafka_producer.py --source local --path ../data/ecommerce_orders.csv --rate 50
"""

import argparse
import csv
import json
import time

from kafka import KafkaProducer


def read_rows_local(path):
    with open(path, newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            yield row


def read_rows_hdfs(path):
    """Reads rows from HDFS using the `hdfs` CLI's `cat` command via subprocess,
    avoiding a heavyweight HDFS client dependency for this simple use case."""
    import subprocess
    proc = subprocess.Popen(["hdfs", "dfs", "-cat", path], stdout=subprocess.PIPE, text=True)
    reader = csv.DictReader(proc.stdout)
    for row in reader:
        yield row


def cast_row(row):
    """Cast the CSV string fields to their proper types before sending as JSON."""
    return {
        "order_id": int(row["order_id"]),
        "customer_id": int(row["customer_id"]),
        "customer_age": int(row["customer_age"]),
        "customer_country": row["customer_country"],
        "product_category": row["product_category"],
        "product_price": float(row["product_price"]),
        "quantity": int(row["quantity"]),
        "total_amount": float(row["total_amount"]),
        "payment_method": row["payment_method"],
        "device_type": row["device_type"],
        "shipping_distance_km": float(row["shipping_distance_km"]),
        "num_previous_orders": int(row["num_previous_orders"]),
        "is_new_customer": int(row["is_new_customer"]),
        "order_timestamp": row["order_timestamp"],
        "hour_of_day": int(row["hour_of_day"]),
        "day_of_week": int(row["day_of_week"]),
        # NOTE: is_fraud is deliberately NOT sent -- in a real system the label
        # is unknown at prediction time. It is only used offline for training.
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=["hdfs", "local"], default="local")
    parser.add_argument("--path", type=str, required=True)
    parser.add_argument("--topic", type=str, default="ecommerce-orders")
    parser.add_argument("--broker", type=str, default="localhost:9092")
    parser.add_argument("--rate", type=float, default=20.0, help="Messages per second")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
    )

    row_iter = read_rows_hdfs(args.path) if args.source == "hdfs" else read_rows_local(args.path)

    delay = 1.0 / args.rate if args.rate > 0 else 0
    sent = 0
    for row in row_iter:
        event = cast_row(row)
        producer.send(args.topic, key=event["order_id"], value=event)
        sent += 1
        if sent % 500 == 0:
            producer.flush()
            print(f"  ... {sent:,} events sent")
        if delay:
            time.sleep(delay)

    producer.flush()
    print(f"Done. Total events sent: {sent:,}")


if __name__ == "__main__":
    main()
