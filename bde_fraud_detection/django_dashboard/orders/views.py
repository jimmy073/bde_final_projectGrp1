"""
Views for the Jimmy Group real-time e-commerce fraud dashboard.

`dashboard` renders the main page: KPI cards, charts (built with Chart.js on
the client side, fed by JSON computed here), and a live-updating recent
orders table. `recent_orders_api` is polled by the page's JavaScript every
few seconds to simulate a "real-time" dashboard reading from the same
MySQL/AWS RDS table that the Spark Structured Streaming job writes to.
"""
import json

from django.db.models import Count, Avg, Sum, Q
from django.http import JsonResponse
from django.shortcuts import render

from .models import OrderPrediction


def dashboard(request):
    qs = OrderPrediction.objects.all()

    total_orders = qs.count()
    total_flagged = qs.filter(is_predicted_fraud=1).count()
    total_revenue = qs.aggregate(s=Sum("total_amount"))["s"] or 0
    avg_fraud_prob = qs.aggregate(a=Avg("fraud_probability"))["a"] or 0

    flagged_pct = round((total_flagged / total_orders) * 100, 2) if total_orders else 0

    # --- Orders & flagged-fraud count by product category ---
    by_category = (
        qs.values("product_category")
        .annotate(
            total=Count("id"),
            flagged=Count("id", filter=Q(is_predicted_fraud=1)),
        )
        .order_by("-total")
    )
    category_labels = [c["product_category"] for c in by_category]
    category_totals = [c["total"] for c in by_category]
    category_flagged = [c["flagged"] for c in by_category]

    # --- Flagged-fraud rate by payment method ---
    by_payment = (
        qs.values("payment_method")
        .annotate(total=Count("id"), flagged=Count("id", filter=Q(is_predicted_fraud=1)))
        .order_by("-total")
    )
    payment_labels = [p["payment_method"] for p in by_payment]
    payment_rates = [
        round((p["flagged"] / p["total"]) * 100, 2) if p["total"] else 0 for p in by_payment
    ]

    # --- Orders by hour of day (traffic pattern) ---
    by_hour = (
        qs.values("hour_of_day")
        .annotate(total=Count("id"), flagged=Count("id", filter=Q(is_predicted_fraud=1)))
        .order_by("hour_of_day")
    )
    hour_labels = [h["hour_of_day"] for h in by_hour]
    hour_totals = [h["total"] for h in by_hour]
    hour_flagged = [h["flagged"] for h in by_hour]

    # --- Top 10 highest fraud-probability orders (needing review) ---
    top_risk_orders = qs.order_by("-fraud_probability")[:10]

    context = {
        "total_orders": total_orders,
        "total_flagged": total_flagged,
        "flagged_pct": flagged_pct,
        "total_revenue": round(total_revenue, 2),
        "avg_fraud_prob": round(avg_fraud_prob * 100, 2),
        "top_risk_orders": top_risk_orders,
        "category_labels": json.dumps(category_labels),
        "category_totals": json.dumps(category_totals),
        "category_flagged": json.dumps(category_flagged),
        "payment_labels": json.dumps(payment_labels),
        "payment_rates": json.dumps(payment_rates),
        "hour_labels": json.dumps(hour_labels),
        "hour_totals": json.dumps(hour_totals),
        "hour_flagged": json.dumps(hour_flagged),
    }
    return render(request, "orders/dashboard.html", context)


def recent_orders_api(request):
    """JSON endpoint polled by the dashboard's JavaScript to refresh the
    'live' recent-orders feed, simulating real-time updates as the Spark
    streaming job appends new scored rows to the database."""
    recent = OrderPrediction.objects.order_by("-order_timestamp")[:15]
    data = [
        {
            "order_id": o.order_id,
            "product_category": o.product_category,
            "total_amount": o.total_amount,
            "payment_method": o.payment_method,
            "fraud_probability": round(o.fraud_probability * 100, 1),
            "is_predicted_fraud": bool(o.is_predicted_fraud),
            "order_timestamp": o.order_timestamp.strftime("%Y-%m-%d %H:%M"),
        }
        for o in recent
    ]
    return JsonResponse({"orders": data})
