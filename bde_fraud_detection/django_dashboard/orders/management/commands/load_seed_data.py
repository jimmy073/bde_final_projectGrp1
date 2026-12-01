"""
Management command: load_seed_data

Loads dashboard_seed_data.csv (predictions produced by the trained MLlib
model, see spark/generate_predictions_for_dashboard.py) into the
OrderPrediction table, so the dashboard has realistic data to display
without needing a live Kafka/Spark/MySQL pipeline running.

In production, this table is populated continuously by
spark/streaming_consumer.py writing via JDBC -- this command is only for
local development / demo / grading purposes.

Usage:
    python manage.py load_seed_data
"""
import csv
from datetime import datetime

from django.core.management.base import BaseCommand
from orders.models import OrderPrediction


class Command(BaseCommand):
    help = "Loads dashboard_seed_data.csv into the OrderPrediction table."

    def add_arguments(self, parser):
        parser.add_argument(
            "--file", type=str, default="dashboard_seed_data.csv",
            help="Path to the seed CSV file",
        )

    def handle(self, *args, **options):
        path = options["file"]
        created = 0
        skipped = 0

        with open(path, newline="") as f:
            reader = csv.DictReader(f)
            objs = []
            for row in reader:
                ts = row["order_timestamp"].replace("Z", "")
                try:
                    order_ts = datetime.fromisoformat(ts)
                except ValueError:
                    order_ts = datetime.strptime(ts[:19], "%Y-%m-%dT%H:%M:%S")

                objs.append(OrderPrediction(
                    order_id=int(row["order_id"]),
                    customer_id=int(row["customer_id"]),
                    customer_age=int(row["customer_age"]),
                    customer_country=row["customer_country"],
                    product_category=row["product_category"],
                    total_amount=float(row["total_amount"]),
                    payment_method=row["payment_method"],
                    device_type=row["device_type"],
                    shipping_distance_km=float(row["shipping_distance_km"]),
                    is_new_customer=int(row["is_new_customer"]),
                    order_timestamp=order_ts,
                    hour_of_day=int(row["hour_of_day"]),
                    day_of_week=int(row["day_of_week"]),
                    is_fraud=int(row["is_fraud"]),
                    fraud_probability=float(row["fraud_probability"]),
                    is_predicted_fraud=int(row["is_predicted_fraud"]),
                ))

        OrderPrediction.objects.all().delete()
        OrderPrediction.objects.bulk_create(objs, batch_size=1000, ignore_conflicts=True)
        created = len(objs)

        self.stdout.write(self.style.SUCCESS(
            f"Loaded {created} order predictions into the database."
        ))
