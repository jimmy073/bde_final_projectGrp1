"""
Django models for the Jimmy Group Big Data Project dashboard.

`OrderPrediction` mirrors exactly the table that streaming_consumer.py
(the PySpark Structured Streaming job) writes to via JDBC in the live
system -- so this Django app can point at the SAME MySQL/AWS RDS table
and display real-time predictions as they arrive.
"""
from django.db import models


class OrderPrediction(models.Model):
    order_id = models.IntegerField(unique=True)
    customer_id = models.IntegerField()
    customer_age = models.IntegerField(null=True, blank=True)
    customer_country = models.CharField(max_length=64)
    product_category = models.CharField(max_length=64)
    total_amount = models.FloatField()
    payment_method = models.CharField(max_length=32)
    device_type = models.CharField(max_length=32)
    shipping_distance_km = models.FloatField(null=True, blank=True)
    is_new_customer = models.IntegerField(default=0)
    order_timestamp = models.DateTimeField()
    hour_of_day = models.IntegerField()
    day_of_week = models.IntegerField()

    # Ground-truth label (only available for historical/backfilled data used
    # for dashboard evaluation charts; real-time events won't have this yet)
    is_fraud = models.IntegerField(null=True, blank=True)

    # Model output, written by the Spark Structured Streaming job
    fraud_probability = models.FloatField()
    is_predicted_fraud = models.IntegerField()

    event_received_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        ordering = ["-order_timestamp"]
        indexes = [
            models.Index(fields=["is_predicted_fraud"]),
            models.Index(fields=["order_timestamp"]),
        ]

    def __str__(self):
        return f"Order {self.order_id} - {self.product_category} (${self.total_amount})"
