"""Investigation, evidence and analyst disposition endpoints."""

from datetime import UTC, datetime
from typing import Annotated
from uuid import uuid4

from fastapi import BackgroundTasks, Depends, HTTPException, Query
from fastapi.encoders import jsonable_encoder
from psycopg.types.json import Jsonb

from ..agent.models import InvestigationRequest
from ..graph_analysis.snapshots import build_snapshot, read_snapshot, save_snapshot
from ..investigation import get_transaction_details
from .models import Disposition, StartInvestigation
from .service import (
    archived_trigger,
    investigation_case,
    reserve_case,
    run_saved_investigation,
)
from .shared import app, authorize, db_connect


@app.post("/api/alerts/{alert_id}/graph-snapshot", dependencies=[Depends(authorize)])
def alert_graph_snapshot(alert_id: str) -> dict:
    """Return the alert transaction's saved graph, building it on first use.

    Args:
        alert_id: Alert identifier used to resolve the trigger transaction.

    Returns:
        The persisted graph and its snapshot ID.
    """
    with db_connect() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        conn.execute("SET statement_timeout = '15s'")
        _, transaction = archived_trigger(conn, alert_id)
        dataset, transaction_id = transaction["source_dataset"], transaction["transaction_id"]
        saved = read_snapshot(conn, dataset, transaction_id)
        if saved is not None:
            return {**saved, "trigger_transaction_id": transaction_id}
        graph = build_snapshot(conn, transaction)
        # Finish the read snapshot before competing inserts use read committed.
        conn.commit()
        conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        return {**save_snapshot(conn, dataset, transaction_id, graph), "trigger_transaction_id": transaction_id}


@app.post("/api/investigations", dependencies=[Depends(authorize)])
def investigate(request: StartInvestigation, background_tasks: BackgroundTasks):
    with db_connect() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        case = investigation_case(conn, request.alert_id, request.party, request.window_hours)
    owner = reserve_case(case)
    background_tasks.add_task(run_saved_investigation, case, owner)
    return {"case": case, "status": "pending"}


@app.post("/api/investigations/on-demand", dependencies=[Depends(authorize)])
def investigate_on_demand(request: InvestigationRequest, background_tasks: BackgroundTasks):
    case = {**request.model_dump(mode="json"), "case_id": str(uuid4()), "trigger": "on_demand",
            "created_at": datetime.now(UTC).isoformat()}
    owner = reserve_case(case)
    background_tasks.add_task(run_saved_investigation, case, owner)
    return {"case": case, "status": "pending"}


@app.get("/api/transactions", dependencies=[Depends(authorize)])
def transaction_details(dataset: Annotated[str, Query(pattern=r"\S")],
                        transaction_id: Annotated[str, Query(pattern=r"\S")]):
    with db_connect() as conn:
        result = get_transaction_details(conn, dataset, transaction_id)
    if result["result"] is None:
        raise HTTPException(status_code=404, detail="Transaction not found")
    return result


@app.get("/api/investigations", dependencies=[Depends(authorize)])
def investigations():
    with db_connect() as conn:
        mark_interrupted_cases(conn)
        rows = conn.execute("""SELECT case_id, case_data, status, disposition, created_at, updated_at
                               FROM investigation_cases ORDER BY created_at DESC LIMIT 100""").fetchall()
    return jsonable_encoder({"cases": rows})


@app.get("/api/investigations/{case_id}", dependencies=[Depends(authorize)])
def get_investigation(case_id: str):
    with db_connect() as conn:
        mark_interrupted_cases(conn, case_id)
        row = conn.execute("""SELECT case_id, case_data AS "case", status, report, error, disposition,
                               created_at, updated_at FROM investigation_cases WHERE case_id::text = %s""",
                           (case_id,)).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Investigation not found")
    return jsonable_encoder(row)


def mark_interrupted_cases(conn, case_id=None):
    """Mark cases whose owning database session has disappeared."""
    conn.execute("""UPDATE investigation_cases SET status = 'failed',
                    error = 'Investigation interrupted; start a new investigation', updated_at = now()
                    WHERE status IN ('pending', 'running')
                      AND (%s::text IS NULL OR case_id::text = %s)
                      AND pg_try_advisory_xact_lock(hashtextextended(case_id::text, 0))""",
                 (case_id, case_id))


@app.post("/api/investigations/{case_id}/disposition", dependencies=[Depends(authorize)])
def set_disposition(case_id: str, disposition: Disposition):
    with db_connect() as conn:
        row = conn.execute("""UPDATE investigation_cases SET disposition = %s, updated_at = now()
                              WHERE case_id::text = %s RETURNING case_id""",
                           (Jsonb(disposition.model_dump()), case_id)).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Investigation not found")
    return {"case_id": str(row["case_id"]), "disposition": disposition.model_dump()}


@app.get("/api/investigations/{case_id}/graph", dependencies=[Depends(authorize)])
def investigation_graph(case_id: str):
    case = get_investigation(case_id)
    report = case["report"]
    if report is None:
        raise HTTPException(status_code=409, detail="Investigation report is not available")
    graph = next((item for item in report["evidence"] if item["tool"] == "expand_transaction_graph"), None)
    if graph is None:
        raise HTTPException(status_code=404, detail="The investigation did not expand a transaction graph")
    return graph
