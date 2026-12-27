"""Local API entry point and existing dispatcher interface."""

# Importing the route modules registers their endpoints on the shared app.
from .web_api import cases, monitoring, queue  # noqa: F401
from .web_api.service import investigation_case, run_investigation
from .web_api.shared import app, db_connect

__all__ = ["app", "db_connect", "investigation_case", "run_investigation"]
