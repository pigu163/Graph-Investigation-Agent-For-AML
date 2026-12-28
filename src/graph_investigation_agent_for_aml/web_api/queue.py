"""Queue investigation requests for bounded dispatch."""

import psycopg
from fastapi import Depends, HTTPException
from fastapi.encoders import jsonable_encoder

from .models import QueueInvestigation, StartInvestigation
from .shared import app, authorize, db_connect


@app.post("/api/investigation-queue", dependencies=[Depends(authorize)])
def enqueue_investigation(request: QueueInvestigation):
    try:
        with db_connect() as conn:
            if conn.execute("SELECT 1 FROM risk_alerts WHERE alert_id = %s", (request.alert_id,)).fetchone() is None:
                raise HTTPException(status_code=404, detail="Alert not found")
            row = conn.execute("""
                INSERT INTO investigation_queue (alert_id, party, priority)
                VALUES (%s, %s, %s)
                ON CONFLICT (alert_id, party) DO UPDATE
                  SET priority = GREATEST(investigation_queue.priority, EXCLUDED.priority),
                      updated_at = now()
                RETURNING alert_id, party, priority, status, case_id, error
            """, (request.alert_id, request.party, request.priority)).fetchone()
        return jsonable_encoder(row)
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="Investigation queue unavailable") from exc


@app.get("/api/investigation-queue", dependencies=[Depends(authorize)])
def list_investigation_queue():
    try:
        with db_connect() as conn:
            rows = conn.execute("""
                SELECT alert_id, party, priority, status, case_id, error, created_at, updated_at
                FROM investigation_queue ORDER BY priority DESC, created_at LIMIT 100
            """).fetchall()
        return jsonable_encoder({"items": rows})
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="Investigation queue unavailable") from exc


@app.post("/api/investigation-queue/retry", dependencies=[Depends(authorize)])
def retry_investigation(request: StartInvestigation):
    try:
        with db_connect() as conn:
            row = conn.execute("""
                UPDATE investigation_queue
                SET status = 'queued', error = NULL, case_id = NULL, available_at = now(), updated_at = now()
                WHERE alert_id = %s AND party = %s AND status IN ('failed', 'partial')
                RETURNING alert_id, party, status
            """, (request.alert_id, request.party)).fetchone()
        if row is None:
            raise HTTPException(status_code=409, detail="Only failed or partial queue entries can be retried")
        return jsonable_encoder(row)
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="Investigation queue unavailable") from exc
