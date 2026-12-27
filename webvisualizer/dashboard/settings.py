"""Tools for downloading and processing hourly CERRA blocks.

Marco Miani - The Cyprus Institute - 2026
"""

import os
import sys
from pathlib import Path
from secrets import token_urlsafe

BASE_DIR = Path(__file__).resolve().parents[1]
# Reuse the pipeline grid calculation when Django starts from webvisualizer/.
sys.path.append(str(BASE_DIR.parent))
CONFIG_PATH = Path(os.environ.get("CERRA_CONFIG", BASE_DIR.parent / "config.json"))

SECRET_KEY = os.environ.get("DJANGO_SECRET_KEY") or token_urlsafe(48)
DEBUG = os.environ.get("DJANGO_DEBUG") == "1"
ALLOWED_HOSTS = os.environ.get("DJANGO_ALLOWED_HOSTS", "localhost,127.0.0.1,[::1]").split(",")
ROOT_URLCONF = "dashboard.urls"
WSGI_APPLICATION = "dashboard.wsgi.application"
INSTALLED_APPS = ["django.contrib.staticfiles", "dashboard"]
MIDDLEWARE = ["django.middleware.security.SecurityMiddleware", "django.middleware.clickjacking.XFrameOptionsMiddleware"]
TEMPLATES = [{
    "BACKEND": "django.template.backends.django.DjangoTemplates",
    "APP_DIRS": True,
}]
STATIC_URL = "/static/"
STATIC_ROOT = BASE_DIR / "staticfiles"
TIME_ZONE = "Asia/Nicosia"
USE_TZ = True
