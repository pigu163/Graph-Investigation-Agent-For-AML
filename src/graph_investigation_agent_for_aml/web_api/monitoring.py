"""Monitoring, model and alert endpoints."""

import asyncio
import json
import os
import threading
import time
import urllib.parse
import urllib.request
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Literal

import psycopg
from fastapi import Depends, HTTPException, Query
from fastapi.encoders import jsonable_encoder
from fastapi.responses import StreamingResponse
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field

from .alert_groups import DEFAULT_POLICIES, group_alerts
from .alert_query import PAGE_QUERY
from .shared import SCORE_LIMITATION, app, authorize, db_connect

monitoring_lock = threading.Lock()
monitoring_cache = {"expires": 0.0, "data": None}
ALERT_PAGE_SIZE = 50


@app.get("/api/models", dependencies=[Depends(authorize)])
def registered_models():
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI")
    if not tracking_uri:
        raise HTTPException(status_code=503, detail="MLflow tracking server is not configured")
    try:
        request = urllib.request.Request(
            tracking_uri.rstrip("/") + "/api/2.0/mlflow/registered-models/search",
            headers={"Accept": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=5) as response:
            payload = json.load(response)
        for model in payload.get("registered_models", []):
            for version in model.get("latest_versions", []):
                if version.get("run_id"):
                    query = urllib.parse.urlencode({"run_id": version["run_id"]})
                    with urllib.request.urlopen(
                        tracking_uri.rstrip("/") + "/api/2.0/mlflow/runs/get?" + query,
                        timeout=5,
                    ) as response:
                        run = json.load(response)
                    version["metrics"] = run.get("run", {}).get("data", {}).get("metrics", [])
        return {"models": payload.get("registered_models", []),
                "next_page_token": payload.get("next_page_token")}
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=503, detail="MLflow tracking server unavailable") from exc


def read_policies(conn):
    policies = {name: dict(policy) for name, policy in DEFAULT_POLICIES.items()}
    for row in conn.execute("SELECT policy_id, enabled, priority FROM alert_policy_settings").fetchall():
        if row["policy_id"] in policies:
            policies[row["policy_id"]].update(enabled=row["enabled"], priority=row["priority"])
    return policies


class PolicyUpdate(BaseModel):
    enabled: bool
    priority: Literal["low", "medium", "high"]


class StreamAlertSettings(BaseModel):
    window_minutes: int = Field(default=60, ge=1, le=1440)
    fan_in: int = Field(default=10, ge=1)
    fan_out: int = Field(default=10, ge=1)
    count: int = Field(default=0, ge=0)
    window_amount: Decimal = Field(default=0, ge=0)
    net_inflow: Decimal = Field(default=0, ge=0)
    turnover_min: Decimal = Field(default=0, ge=0)
    turnover_percent: Decimal = Field(default=10, ge=0, le=100)
    currency: str = Field(default="US Dollar", min_length=1)
    large_amount: Decimal = Field(default=100000, gt=0)
    large_currency: str = Field(default="US Dollar", min_length=1)


@app.get("/api/stream-alert-settings", dependencies=[Depends(authorize)])
def stream_alert_settings():
    with db_connect() as conn:
        row = conn.execute("SELECT settings FROM stream_alert_settings WHERE id = TRUE").fetchone()
    return {"settings": row["settings"] if row else StreamAlertSettings().model_dump(mode="json"), "saved": bool(row)}


@app.post("/api/stream-alert-settings", dependencies=[Depends(authorize)])
def save_stream_alert_settings(settings: StreamAlertSettings):
    with db_connect() as conn:
        conn.execute("""INSERT INTO stream_alert_settings (id, settings) VALUES (TRUE, %s)
                        ON CONFLICT (id) DO UPDATE SET settings = EXCLUDED.settings""",
                     (Jsonb(settings.model_dump(mode="json")),))
    return {"settings": settings.model_dump(mode="json"), "saved": True}


@app.get("/api/alert-policies", dependencies=[Depends(authorize)])
def alert_policies():
    with db_connect() as conn:
        return read_policies(conn)


@app.post("/api/alert-policies/{policy_id}", dependencies=[Depends(authorize)])
def update_alert_policy(policy_id: str, update: PolicyUpdate):
    if policy_id not in DEFAULT_POLICIES:
        raise HTTPException(status_code=404, detail="Unknown policy")
    with db_connect() as conn:
        conn.execute("""INSERT INTO alert_policy_settings (policy_id, enabled, priority) VALUES (%s, %s, %s)
                        ON CONFLICT (policy_id) DO UPDATE SET enabled=EXCLUDED.enabled, priority=EXCLUDED.priority""",
                     (policy_id, update.enabled, update.priority))
        return read_policies(conn)


def read_alerts(*, page=1, page_size=ALERT_PAGE_SIZE, search="", priority=None,
                status=None, rule=None, start=None, end=None):
    with db_connect() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        policies = read_policies(conn)
        selection = conn.execute(PAGE_QUERY, {
            "policies": Jsonb(policies), "search": search.strip().lower(), "priority": priority,
            "status": status, "rule": rule, "start": start or None, "end": end or None,
            "limit": page_size, "offset": (page - 1) * page_size,
        }).fetchone()
        selected = selection["groups"]
        alert_ids = [alert_id for group in selected for alert_id in group["alert_ids"]]
        rows = conn.execute("""
              SELECT a.payload, a.detected_at,
              EXISTS (SELECT 1 FROM transactions t WHERE t.transaction_id = a.transaction_id
                      AND t.source_dataset = a.source_dataset) AS transaction_available,
              (SELECT jsonb_build_object('score', s.score, 'model_version', s.model_version,
                                         'feature_cutoff', s.feature_cutoff, 'scored_at', s.scored_at,
                                         'limitation', %s::text)
               FROM transaction_scores s
               WHERE s.source_dataset = a.source_dataset AND s.transaction_id = a.transaction_id
               ORDER BY s.scored_at DESC LIMIT 1) AS score
              FROM risk_alerts a WHERE a.alert_id = ANY(%s)
              ORDER BY a.detected_at DESC, a.alert_id DESC""",
                            (SCORE_LIMITATION, alert_ids)).fetchall()
    alerts = [{**row["payload"], "detected_at": row["detected_at"].isoformat(),
               "transaction_available": row["transaction_available"], "score": row["score"]} for row in rows]
    by_id = {group["group_id"]: group for group in group_alerts(alerts, policies)}
    groups = [{**by_id[item["group_id"]], "investigation_status": item["investigation_status"]}
              for item in selected]
    total = selection["total"]
    return {"alerts": groups, "total": total, "page": page, "page_size": page_size,
            "has_more": page * page_size < total}


def flink_status():
    url = os.getenv("AML_FLINK_REST_URL", "http://127.0.0.1:8081").rstrip("/") + "/jobs/overview"
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            jobs = json.load(response)["jobs"]
        return "running" if any(j["name"] == "aml-account-features-v2" and j["state"] == "RUNNING" for j in jobs) else "not_running"
    except (OSError, ValueError, KeyError):
        return "unavailable"


def archive_health(conn):
    """Report whether alert evidence is being archived and keeping up."""
    table = conn.execute("SELECT to_regclass('public.stream_consumer_status') AS name").fetchone()["name"]
    if table is None:
        return {"status": "not_configured", "unarchived_alerts": None}
    heartbeat = conn.execute("""SELECT last_seen_at, last_archived_at, last_transaction_id
                               FROM stream_consumer_status WHERE service_name = 'raw-writer'""").fetchone()
    unarchived = conn.execute("""SELECT count(*) AS count
                                FROM risk_alerts a
                                LEFT JOIN transactions t ON t.source_dataset = a.source_dataset
                                                         AND t.transaction_id = a.transaction_id
                                WHERE t.transaction_id IS NULL""").fetchone()["count"]
    if heartbeat is None or heartbeat["last_seen_at"] < datetime.now(UTC) - timedelta(seconds=15):
        state = "not_running"
    elif unarchived:
        state = "lagging"
    else:
        state = "ready"
    return {"status": state, "unarchived_alerts": unarchived,
            "last_seen_at": heartbeat["last_seen_at"] if heartbeat else None,
            "last_archived_at": heartbeat["last_archived_at"] if heartbeat else None,
            "last_transaction_id": heartbeat["last_transaction_id"] if heartbeat else None}


@app.get("/api/status", dependencies=[Depends(authorize)])
def status():
    try:
        with db_connect() as conn:
            ready = conn.execute("SELECT to_regclass('public.risk_alerts') IS NOT NULL AS ready").fetchone()["ready"]
            archive = archive_health(conn)
    except psycopg.Error:
        return {"database": "unavailable", "archive": {"status": "unavailable"}, "flink": flink_status()}
    return {"database": "ready" if ready else "schema_missing", "archive": archive, "flink": flink_status()}


@app.get("/api/alerts", dependencies=[Depends(authorize)])
def alerts(page: int = Query(1, ge=1), page_size: int = Query(ALERT_PAGE_SIZE, ge=1, le=100),
           search: str = "", priority: str | None = None, status: str | None = None,
           rule: str | None = None, start: str | None = None, end: str | None = None):
    return read_alerts(page=page, page_size=page_size, search=search, priority=priority,
                       status=status, rule=rule, start=start, end=end)


@app.get("/api/monitoring", dependencies=[Depends(authorize)])
def monitoring():
    with monitoring_lock:
        if time.monotonic() < monitoring_cache["expires"]:
            return monitoring_cache["data"]
        with db_connect() as conn:
            totals = conn.execute("""SELECT count(*) AS transactions, max(stored_at) AS latest_archive
                                     FROM transactions""").fetchone()
            totals["alerts"] = conn.execute("SELECT count(*) AS count FROM risk_alerts").fetchone()["count"]
            archive = archive_health(conn)
            trend = conn.execute("""SELECT date_trunc('hour', event_time) AS hour, count(*) AS transactions
                                    FROM transactions GROUP BY 1 ORDER BY 1 DESC LIMIT 24""").fetchall()
        result = jsonable_encoder({"totals": totals, "hourly_transactions": list(reversed(trend)),
                                   "archive": archive,
                                   "updated_at": datetime.now(UTC)})
        monitoring_cache.update(data=result, expires=time.monotonic() + 30)
        return result


@app.get("/api/alerts/stream", dependencies=[Depends(authorize)])
async def alert_stream(page: int = Query(1, ge=1), page_size: int = Query(ALERT_PAGE_SIZE, ge=1, le=100),
                       search: str = "", priority: str | None = None, status: str | None = None,
                       rule: str | None = None, start: str | None = None, end: str | None = None):
    async def events():
        previous = None
        while True:
            try:
                payload = json.dumps(await asyncio.to_thread(
                    read_alerts, page=page, page_size=page_size, search=search, priority=priority,
                    status=status, rule=rule, start=start, end=end), ensure_ascii=False, default=str)
                if payload != previous:
                    yield f"event: snapshot\ndata: {payload}\n\n"
                    previous = payload
                else:
                    yield ": heartbeat\n\n"
            except psycopg.Error:
                previous = None
                yield 'event: unavailable\ndata: {"message":"Alert database unavailable or schema not initialized"}\n\n'
            await asyncio.sleep(1)
    return StreamingResponse(events(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
