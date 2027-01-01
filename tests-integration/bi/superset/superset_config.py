"""Minimal config for a disposable, single-process Superset used by the BI tests."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["META_DB"]
DATABASE_URI = os.environ["DATABASE_URI"]
TALISMAN_ENABLED = False
WTF_CSRF_ENABLED = False
# Requests authenticate with the admin's JWT, as Superset's own front end does.
# Making the public role an Admin would run requests as an anonymous user that
# Superset's metadata layer cannot persist.
CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
FILTER_STATE_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
EXPLORE_FORM_DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
# A single-process, single-worker test server; SQLite (the metadata DB here)
# rejects pool_size/max_overflow, so scope them to SQLAlchemy's defaults only.
SUPERSET_WEBSERVER_TIMEOUT = 120
