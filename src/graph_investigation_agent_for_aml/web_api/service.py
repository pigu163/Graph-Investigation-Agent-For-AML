"""Build investigation cases and run them under the case budget."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from psycopg.types.json import Jsonb

from ..agent.cli import load_key, model_decision, report_exit_code
from ..agent.graph import build_graph
from ..agent.models import InvestigationRequest
from ..queries.common import TRANSACTION_COLUMNS
from .shared import SCORE_LIMITATION, db_connect


def archived_trigger(conn, alert_id):
    """Resolve an alert and validate its archived trigger at the API boundary.

    Args:
        conn: PostgreSQL connection.
        alert_id: Alert identifier.

    Returns:
        The alert payload and archived transaction.

    Raises:
        HTTPException: If the alert is missing or its trigger cannot be verified.
    """
    row = conn.execute("SELECT payload FROM risk_alerts WHERE alert_id = %s", (alert_id,)).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Alert not found")
    alert = row["payload"]
    event = alert["transaction"]
    stored = conn.execute(f"""SELECT {TRANSACTION_COLUMNS}
        FROM transactions t WHERE source_dataset = %s AND transaction_id = %s""",
        (alert["source_dataset"], alert["transaction_id"])).fetchone()
    if stored is None:
        raise HTTPException(status_code=409, detail="Trigger transaction is not archived yet; retry shortly")
    fields = ("source_bank", "source_account", "destination_bank", "destination_account", "payment_currency", "receiving_currency")
    if (any(stored[name] != event[name] for name in fields)
            or stored["event_time"] != datetime.strptime(event["event_time"], "%Y/%m/%d %H:%M")
            or any(stored[name] != Decimal(event[name]) for name in ("amount_paid", "amount_received"))):
        raise HTTPException(status_code=409, detail="Alert transaction differs from archived transaction")
    return alert, stored


def investigation_case(conn, alert_id, party):
    """Build the investigation context for an archived alert trigger.

    Args:
        conn: PostgreSQL connection.
        alert_id: Alert identifier.
        party: Sender or recipient to investigate.

    Returns:
        The case context and optional transaction score.
    """
    alert, stored = archived_trigger(conn, alert_id)
    prefix = "source" if party == "sender" else "destination"
    event_time = stored["event_time"]
    request = InvestigationRequest(dataset=alert["source_dataset"], bank=stored[f"{prefix}_bank"],
                                   account=stored[f"{prefix}_account"], start=event_time - timedelta(hours=24),
                                   end=event_time + timedelta(microseconds=1),
                                   question="Investigate the selected account's transaction patterns and consider legitimate explanations.")
    score = conn.execute("""SELECT score, model_version, feature_cutoff, scored_at FROM transaction_scores
                            WHERE source_dataset = %s AND transaction_id = %s
                            ORDER BY scored_at DESC LIMIT 1""",
                         (alert["source_dataset"], alert["transaction_id"])).fetchone()
    if score is not None:
        score["limitation"] = SCORE_LIMITATION
    return {**request.model_dump(mode="json"), "case_id": str(uuid4()), "trigger": "manual_alert",
            "alert_id": alert_id, "transaction_id": alert["transaction_id"],
            "score": jsonable_encoder(score), "selected_party": party, "created_at": datetime.now(UTC).isoformat()}


def run_investigation(conn, case):
    with db_connect() as owner:
        available = owner.execute(
            "SELECT pg_try_advisory_lock(hashtextextended('aml-investigation-capacity', 0)) AS available"
        ).fetchone()["available"]
        if not available:
            raise HTTPException(status_code=429, detail="An investigation is already running; retry when it completes")
        owner.execute("SELECT pg_advisory_lock(hashtextextended(%s, 0))", (case["case_id"],))
        return execute_investigation(conn, case)


def execute_investigation(conn, case):
    try:
        decide = model_decision(load_key(), max_calls=20)
    except ValueError as exc:
        raise HTTPException(status_code=503, detail="Investigation model is not configured") from exc
    with db_connect() as writer:
        writer.execute("INSERT INTO investigation_cases (case_id, case_data, status) VALUES (%s, %s, 'running')",
                       (case["case_id"], Jsonb(case)))
    try:
        result = build_graph(conn, decide, max_tools=8, timeout_seconds=120).invoke(
            {"case": case, "evidence": [], "events": [], "graph_data": None}, {"recursion_limit": 21})
        report = result["report"]
        if case.get("score") is not None:
            report["limitations"].append(SCORE_LIMITATION)
        report["model"] = {"provider": "deepseek", "model_id": decide.model,
                           "requests": decide.calls, "usage": decide.usage}
        report = jsonable_encoder(report)
        status = "completed" if report_exit_code(report) == 0 else "partial"
        with db_connect() as writer:
            writer.execute("UPDATE investigation_cases SET status = %s, report = %s, updated_at = now() WHERE case_id = %s",
                           (status, Jsonb(report), case["case_id"]))
        return report
    except Exception:
        with db_connect() as writer:
            writer.execute("UPDATE investigation_cases SET status = 'failed', error = %s, updated_at = now() WHERE case_id = %s",
                           ("Investigation failed", case["case_id"]))
        raise
