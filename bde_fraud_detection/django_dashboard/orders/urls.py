from django.urls import path
from . import views

app_name = "orders"

urlpatterns = [
    path("", views.dashboard, name="dashboard"),
    path("api/recent-orders/", views.recent_orders_api, name="recent_orders_api"),
]
