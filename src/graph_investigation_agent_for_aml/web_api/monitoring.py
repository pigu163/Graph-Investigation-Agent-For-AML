"""Monitoring, model and alert endpoints."""

import asyncio
import json
import os
import threading
import time
import urllib.parse
import urllib.request
from datetime import UTC, datetime

import psycopg
from fastapi import Depends, HTTPException
from fastapi.encoders import jsonable_encoder
from fastapi.responses import StreamingResponse

from .shared import SCORE_LIMITATION, app, authorize, db_connect

monitoring_lock = threading.Lock()
monitoring_cache = {"expires": 0.0, "data": None}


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


def read_alerts():
    with db_connect() as conn:
        rows = conn.execute("""SELECT a.payload, a.detected_at,
              EXISTS (SELECT 1 FROM transactions t WHERE t.transaction_id = a.transaction_id
                      AND t.source_dataset = a.source_dataset) AS transaction_available,
              (SELECT jsonb_build_object('score', s.score, 'model_version', s.model_version,
                                         'feature_cutoff', s.feature_cutoff, 'scored_at', s.scored_at,
                                         'limitation', %s::text)
               FROM transaction_scores s
               WHERE s.source_dataset = a.source_dataset AND s.transaction_id = a.transaction_id
               ORDER BY s.scored_at DESC LIMIT 1) AS score
              FROM risk_alerts a ORDER BY a.detected_at DESC, a.alert_id DESC LIMIT 100""",
                            (SCORE_LIMITATION,)).fetchall()
    return [{**row["payload"], "detected_at": row["detected_at"].isoformat(),
             "transaction_available": row["transaction_available"], "score": row["score"]} for row in rows]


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
    try:
        return {"alerts": read_alerts(), "limit": 100}
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="Alert database unavailable or schema not initialized") from exc


@app.get("/api/monitoring", dependencies=[Depends(authorize)])
def monitoring():
    try:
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
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="Monitoring database unavailable or schema not initialized") from exc


@app.get("/api/alerts/stream", dependencies=[Depends(authorize)])
async def alert_stream():
    async def events():
        previous = None
        while True:
            try:
                payload = json.dumps({"alerts": await asyncio.to_thread(read_alerts), "limit": 100}, ensure_ascii=False)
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
