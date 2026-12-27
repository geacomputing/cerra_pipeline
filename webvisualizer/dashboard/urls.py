"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

from django.conf import settings
from django.http import FileResponse, JsonResponse
from django.shortcuts import render
from django.urls import path
from django.views.decorators.cache import never_cache
from django.views.decorators.gzip import gzip_page
from django.views.decorators.http import require_safe

from .snapshot import get_snapshot


@never_cache
@require_safe
def dashboard(request):
    return render(request, "dashboard/index.html", {"snapshot": get_snapshot()})


@never_cache
@require_safe
def monitoring(request):
    return render(request, "dashboard/refresh.html", {"snapshot": get_snapshot()})


@never_cache
@require_safe
def health(request):
    return JsonResponse({"status": "ok"})


@never_cache
@require_safe
def summary_api(request):
    return JsonResponse(get_snapshot())


@require_safe
@gzip_page
def dashboard_asset(request, filename):
    # Serve the dashboard's fixed assets when runserver has debug disabled.
    path = settings.BASE_DIR / "dashboard" / "static" / "dashboard" / filename
    return FileResponse(path.open("rb"))


urlpatterns = [
    path("", dashboard, name="dashboard"),
    path("health", health, name="health"),
    path("monitor/", monitoring, name="monitor"),
    path("api/v1/snapshot/", summary_api, name="snapshot"),
    path("static/dashboard/style.css", dashboard_asset, {"filename": "style.css"}),
    path("static/dashboard/dashboard.js", dashboard_asset, {"filename": "dashboard.js"}),
    path("map/countries-50m-regional.geojson", dashboard_asset, {"filename": "countries.geojson"}, name="basemap"),
]
