from django.contrib import admin
from .models import OrderPrediction


@admin.register(OrderPrediction)
class OrderPredictionAdmin(admin.ModelAdmin):
    list_display = (
        "order_id", "product_category", "total_amount", "payment_method",
        "fraud_probability", "is_predicted_fraud", "order_timestamp",
    )
    list_filter = ("is_predicted_fraud", "payment_method", "product_category", "customer_country")
    search_fields = ("order_id", "customer_id")
    ordering = ("-order_timestamp",)
