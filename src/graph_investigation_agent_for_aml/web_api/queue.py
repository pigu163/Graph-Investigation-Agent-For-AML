"""Queue investigation requests for bounded dispatch."""

from fastapi import Depends, HTTPException
from fastapi.encoders import jsonable_encoder

from .alert_groups import group_alerts
from .models import QueueInvestigation, StartInvestigation
from .service import archived_trigger
from .shared import app, authorize, db_connect


@app.post("/api/investigation-queue", dependencies=[Depends(authorize)])
def enqueue_investigation(request: QueueInvestigation):
    with db_connect() as conn:
        alert = conn.execute("SELECT payload, detected_at FROM risk_alerts WHERE alert_id = %s", (request.alert_id,)).fetchone()
        if alert is None:
            raise HTTPException(status_code=404, detail="Alert not found")
        # Queueing also requires the evidence boundary used by direct investigations.
        archived_trigger(conn, request.alert_id)
        if request.group_id:
            grouped = group_alerts([{**alert["payload"], "detected_at": alert["detected_at"].isoformat()}])[0]
            if request.group_id != grouped["group_id"] or request.party != grouped["party"]:
                raise HTTPException(status_code=400, detail="Alert does not match the selected account window")
            legacy = conn.execute("""SELECT q.alert_id, q.party, a.payload, a.detected_at
                                     FROM investigation_queue q JOIN risk_alerts a ON a.alert_id = q.alert_id
                                     WHERE q.group_id IS NULL AND a.source_dataset = %s
                                       AND a.payload->>'bank_id' = %s AND a.payload->>'account_id' = %s
                                       AND a.payload->>'currency' = %s AND a.event_time >= %s AND a.event_time < %s
                                     ORDER BY q.created_at LIMIT 1""",
                                  (grouped["source_dataset"], grouped["bank_id"], grouped["account_id"],
                                   grouped["currency"], grouped["window_start"], grouped["window_end"])).fetchone()
            if legacy:
                old_group = group_alerts([{**legacy["payload"], "detected_at": legacy["detected_at"].isoformat()}])[0]
                if legacy["party"] == old_group["party"] and old_group["group_id"] == request.group_id:
                    conn.execute("UPDATE investigation_queue SET group_id = %s WHERE alert_id = %s AND party = %s AND NOT EXISTS (SELECT 1 FROM investigation_queue WHERE group_id = %s)",
                                 (request.group_id, legacy["alert_id"], legacy["party"], request.group_id))
            conn.execute("""UPDATE investigation_queue SET group_id = %s
                            WHERE alert_id = %s AND party = %s AND group_id IS NULL
                              AND NOT EXISTS (SELECT 1 FROM investigation_queue WHERE group_id = %s)""",
                         (request.group_id, request.alert_id, request.party, request.group_id))
            row = conn.execute("""
                INSERT INTO investigation_queue (alert_id, party, priority, group_id, window_hours) VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (group_id) DO UPDATE SET
                  alert_id = CASE WHEN investigation_queue.status = 'queued' AND
                    (SELECT event_time FROM risk_alerts WHERE alert_id = EXCLUDED.alert_id) >=
                    (SELECT event_time FROM risk_alerts WHERE alert_id = investigation_queue.alert_id)
                    THEN EXCLUDED.alert_id ELSE investigation_queue.alert_id END,
                  party = CASE WHEN investigation_queue.status = 'queued' AND
                    (SELECT event_time FROM risk_alerts WHERE alert_id = EXCLUDED.alert_id) >=
                    (SELECT event_time FROM risk_alerts WHERE alert_id = investigation_queue.alert_id)
                    THEN EXCLUDED.party ELSE investigation_queue.party END,
                  window_hours = CASE WHEN investigation_queue.status = 'queued' THEN EXCLUDED.window_hours ELSE investigation_queue.window_hours END,
                  priority = GREATEST(investigation_queue.priority, EXCLUDED.priority), updated_at = now()
                RETURNING alert_id, party, priority, status, case_id, error
            """, (request.alert_id, request.party, request.priority, request.group_id, request.window_hours)).fetchone()
            return jsonable_encoder(row)
        row = conn.execute("""
            INSERT INTO investigation_queue (alert_id, party, priority, window_hours)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (alert_id, party) DO UPDATE
              SET priority = GREATEST(investigation_queue.priority, EXCLUDED.priority),
                  window_hours = CASE WHEN investigation_queue.status = 'queued' THEN EXCLUDED.window_hours ELSE investigation_queue.window_hours END,
                  updated_at = now()
            RETURNING alert_id, party, priority, status, case_id, error
        """, (request.alert_id, request.party, request.priority, request.window_hours)).fetchone()
    return jsonable_encoder(row)


@app.get("/api/investigation-queue", dependencies=[Depends(authorize)])
def list_investigation_queue():
    with db_connect() as conn:
        rows = conn.execute("""
            SELECT alert_id, party, priority, status, case_id, error, group_id, window_hours, created_at, updated_at
            FROM investigation_queue ORDER BY priority DESC, created_at
        """).fetchall()
    return jsonable_encoder({"items": rows})


@app.post("/api/investigation-queue/retry", dependencies=[Depends(authorize)])
def retry_investigation(request: StartInvestigation):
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
