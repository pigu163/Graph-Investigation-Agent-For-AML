"""Monitoring, model and alert endpoints."""

import asyncio
import json
import os
import threading
import time
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from decimal import Decimal
from typing import Literal

import psycopg
from fastapi import Depends, HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.responses import StreamingResponse
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field

from .alert_groups import DEFAULT_POLICIES, group_alerts
from .shared import SCORE_LIMITATION, app, authorize, db_connect

monitoring_lock = threading.Lock()
monitoring_cache = {"expires": 0.0, "data": None}
ALERT_CANDIDATE_LIMIT = 1000
ALERT_GROUP_LIMIT = 100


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


def read_alerts():
    with db_connect() as conn:
        policies = read_policies(conn)
        rows = conn.execute("""WITH recent_alerts AS (
                  SELECT a.*, a.payload->>'bank_id' AS bank_id,
                         a.payload->>'account_id' AS account_id,
                         a.payload->>'currency' AS currency,
                         COALESCE(NULLIF(a.payload->>'window_start', '')::timestamp,
                                  date_trunc('hour', a.event_time)) AS window_start,
                         COALESCE(NULLIF(a.payload->>'window_end', '')::timestamp,
                                  date_trunc('hour', a.event_time) + interval '1 hour') AS window_end,
                         CASE WHEN strpos(a.payload->>'rule_version', '-settings-') > 0
                              THEN a.payload->>'rule_version' ELSE '' END AS configuration_revision
                  FROM risk_alerts a
                  ORDER BY a.detected_at DESC, a.alert_id DESC
                  LIMIT %s
              ), window_candidates AS (
                  SELECT DISTINCT ON (source_dataset, bank_id, account_id, currency,
                                      window_start, window_end, configuration_revision)
                         source_dataset, bank_id, account_id, currency,
                         window_start, window_end, configuration_revision, detected_at, alert_id
                  FROM recent_alerts
                  ORDER BY source_dataset, bank_id, account_id, currency,
                           window_start, window_end, configuration_revision,
                           detected_at DESC, alert_id DESC
              ), selected_windows AS (
                  SELECT source_dataset, bank_id, account_id, currency,
                         window_start, window_end, configuration_revision
                  FROM window_candidates
                  ORDER BY detected_at DESC, alert_id DESC
                  LIMIT %s
              ), selected_alerts AS (
                  SELECT a.*
                  FROM risk_alerts a
                  JOIN selected_windows w
                    ON w.source_dataset = a.source_dataset
                   AND w.bank_id = a.payload->>'bank_id'
                   AND w.account_id = a.payload->>'account_id'
                   AND w.currency = a.payload->>'currency'
                   AND w.window_start = COALESCE(NULLIF(a.payload->>'window_start', '')::timestamp,
                                                 date_trunc('hour', a.event_time))
                   AND w.window_end = COALESCE(NULLIF(a.payload->>'window_end', '')::timestamp,
                                               date_trunc('hour', a.event_time) + interval '1 hour')
                   AND w.configuration_revision = CASE WHEN strpos(a.payload->>'rule_version', '-settings-') > 0
                                                       THEN a.payload->>'rule_version' ELSE '' END
              )
              SELECT a.payload, a.detected_at,
              EXISTS (SELECT 1 FROM transactions t WHERE t.transaction_id = a.transaction_id
                      AND t.source_dataset = a.source_dataset) AS transaction_available,
              (SELECT jsonb_build_object('score', s.score, 'model_version', s.model_version,
                                         'feature_cutoff', s.feature_cutoff, 'scored_at', s.scored_at,
                                         'limitation', %s::text)
               FROM transaction_scores s
               WHERE s.source_dataset = a.source_dataset AND s.transaction_id = a.transaction_id
               ORDER BY s.scored_at DESC LIMIT 1) AS score
              FROM selected_alerts a ORDER BY a.detected_at DESC, a.alert_id DESC""",
                            (ALERT_CANDIDATE_LIMIT, ALERT_GROUP_LIMIT, SCORE_LIMITATION)).fetchall()
    alerts = [{**row["payload"], "detected_at": row["detected_at"].isoformat(),
               "transaction_available": row["transaction_available"], "score": row["score"]} for row in rows]
    return group_alerts(alerts, policies)


def flink_status():
    url = os.getenv("AML_FLINK_REST_URL", "http://127.0.0.1:8081").rstrip("/") + "/jobs/overview"
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            jobs = json.load(response)["jobs"]
        return "running" if any(j["name"] == "aml-account-features-v2" and j["state"] == "RUNNING" for j in jobs) else "not_running"
    except (OSError, ValueError, KeyError):
        return "unavailable"


@app.get("/api/status", dependencies=[Depends(authorize)])
def status():
    try:
        with db_connect() as conn:
            ready = conn.execute("SELECT to_regclass('public.risk_alerts') IS NOT NULL AS ready").fetchone()["ready"]
    except psycopg.Error:
        return {"database": "unavailable", "flink": flink_status()}
    return {"database": "ready" if ready else "schema_missing", "flink": flink_status()}


@app.get("/api/alerts", dependencies=[Depends(authorize)])
def alerts():
    return {"alerts": read_alerts(), "limit": ALERT_GROUP_LIMIT}


@app.get("/api/monitoring", dependencies=[Depends(authorize)])
def monitoring():
    with monitoring_lock:
        if time.monotonic() < monitoring_cache["expires"]:
            return monitoring_cache["data"]
        with db_connect() as conn:
            totals = conn.execute("""SELECT count(*) AS transactions, max(stored_at) AS latest_archive
                                     FROM transactions""").fetchone()
            totals["alerts"] = conn.execute("SELECT count(*) AS count FROM risk_alerts").fetchone()["count"]
            trend = conn.execute("""SELECT date_trunc('hour', event_time) AS hour, count(*) AS transactions
                                    FROM transactions GROUP BY 1 ORDER BY 1 DESC LIMIT 24""").fetchall()
        result = jsonable_encoder({"totals": totals, "hourly_transactions": list(reversed(trend)),
                                   "updated_at": datetime.now(UTC)})
        monitoring_cache.update(data=result, expires=time.monotonic() + 30)
        return result


@app.get("/api/alerts/stream", dependencies=[Depends(authorize)])
async def alert_stream():
    async def events():
        previous = None
        while True:
            try:
                payload = json.dumps({"alerts": await asyncio.to_thread(read_alerts), "limit": ALERT_GROUP_LIMIT}, ensure_ascii=False)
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
