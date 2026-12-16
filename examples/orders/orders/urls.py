"""URL configuration for the orders app."""

from django.urls import path

from . import shop_views, views

app_name = "orders"

urlpatterns = [
    path("", views.index, name="index"),
    path("info/", views.info, name="info"),
    path("live/", views.live_index, name="live"),
    path("live/data/", views.live_data, name="live_data"),
    path("live/submit/", views.live_submit, name="live_submit"),
    path("shop/", shop_views.shop_page, name="shop"),
    path("shop/state/", shop_views.shop_state, name="shop_state"),
    path("shop/do/<slug:action>/", shop_views.shop_action, name="shop_action"),
]
