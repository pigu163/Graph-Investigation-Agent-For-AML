"""Build investigation cases and run them under the case budget."""

import os
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from psycopg.types.json import Jsonb

from ..agent.agents.scripted import scripted_decision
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


def investigation_case(conn, alert_id, party, window_hours=24):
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
                                   account=stored[f"{prefix}_account"], start=event_time - timedelta(hours=window_hours),
                                   end=event_time + timedelta(microseconds=1),
                                   question="Investigate the selected account's transaction patterns and consider legitimate explanations.")
    score = conn.execute("""SELECT score, model_version, feature_cutoff, scored_at FROM transaction_scores
                            WHERE source_dataset = %s AND transaction_id = %s
                            ORDER BY scored_at DESC LIMIT 1""",
                         (alert["source_dataset"], alert["transaction_id"])).fetchone()
    if score is not None:
        score["limitation"] = SCORE_LIMITATION
    signal = {key: alert.get(key) for key in ("alert_type", "rule_version", "observed", "threshold",
                                             "currency", "event_time", "window_start", "window_end", "bank_id", "account_id")}
    return {**request.model_dump(mode="json"), "case_id": str(uuid4()), "trigger": "manual_alert", "signal": signal,
            "alert_id": alert_id, "transaction_id": alert["transaction_id"],
            "score": jsonable_encoder(score), "selected_party": party, "created_at": datetime.now(UTC).isoformat()}


def run_investigation(conn, case, owner=None):
    reserved = owner is not None
    owner = owner or db_connect()
    try:
        available = owner.execute(
            "SELECT pg_try_advisory_lock(hashtextextended('aml-investigation-capacity', 0)) AS available"
        ).fetchone()["available"]
        if not available:
            raise HTTPException(status_code=429, detail="An investigation is already running; retry when it completes")
        if not reserved:
            reserve_case(case, owner)
        owner.execute("UPDATE investigation_cases SET status = 'running', updated_at = now() WHERE case_id = %s",
                      (case["case_id"],))
        owner.commit()
        return execute_investigation(conn, case)
    finally:
        owner.close()


def reserve_case(case, owner=None):
    """Hold a case lock until its investigation finishes or the worker exits."""
    owner = owner or db_connect()
    try:
        owner.execute("SELECT pg_advisory_lock(hashtextextended(%s, 0))", (case["case_id"],))
        owner.execute("""INSERT INTO investigation_cases (case_id, case_data, status)
                         VALUES (%s, %s, 'pending') ON CONFLICT (case_id) DO NOTHING""",
                      (case["case_id"], Jsonb({**case, "progress": []})))
        owner.commit()
    except Exception:
        owner.close()
        raise
    return owner


def run_saved_investigation(case, owner):
    """Run a case created by an asynchronous API request."""
    try:
        with db_connect() as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            run_investigation(conn, case, owner)
    except HTTPException as exc:
        with db_connect() as writer:
            writer.execute("""UPDATE investigation_cases SET status = 'failed', error = %s, updated_at = now()
                             WHERE case_id = %s AND status IN ('pending', 'running')""",
                           (str(exc.detail), case["case_id"]))
    finally:
        owner.close()


def execute_investigation(conn, case):
    def record_event(event):
        with db_connect() as writer:
            writer.execute("""UPDATE investigation_cases
                             SET case_data = jsonb_set(case_data, '{progress}',
                                 COALESCE(case_data->'progress', '[]'::jsonb) || %s::jsonb, true),
                                 updated_at = now() WHERE case_id = %s""",
                           (Jsonb([event]), case["case_id"]))

    try:
        scripted = os.getenv("AML_AGENT_SCRIPTED") == "1"
        max_tools = int(os.getenv("AML_AGENT_MAX_TOOLS", "15"))
        max_batches = int(os.getenv("AML_AGENT_MAX_BATCHES", "3"))
        max_hypotheses = int(os.getenv("AML_AGENT_MAX_HYPOTHESES", "3"))
        max_hypothesis_tools = int(os.getenv("AML_AGENT_MAX_HYPOTHESIS_TOOLS", "3"))
        max_concurrency = int(os.getenv("AML_AGENT_MAX_CONCURRENCY", "2"))
        timeout = int(os.getenv("AML_AGENT_TIMEOUT", "120"))
        max_model_calls = int(os.getenv("AML_AGENT_MAX_MODEL_CALLS", "20"))
        if scripted:
            decide = scripted_decision
        else:
            try:
                decide = model_decision(load_key(), max_calls=max_model_calls)
            except ValueError as exc:
                raise HTTPException(status_code=503, detail="Investigation model is not configured") from exc
        result = build_graph(conn, decide, max_tools=max_tools, timeout_seconds=timeout, event_sink=record_event,
                             max_batches=max_batches, max_hypotheses=max_hypotheses,
                             max_hypothesis_tools=max_hypothesis_tools, max_concurrency=max_concurrency).invoke(
            {"case": case, "evidence": [], "events": []}, {"recursion_limit": 4 * max_batches + 8})
        report = result["report"]
        if case.get("score") is not None:
            report["limitations"].append(SCORE_LIMITATION)
        report["model"] = ({"provider": "scripted", "model_id": "offline", "requests": 0,
                            "usage": {"prompt_tokens": 0, "completion_tokens": 0}}
                           if scripted else {"provider": "deepseek", "model_id": decide.model,
                                             "requests": decide.calls, "usage": decide.usage})
        report = jsonable_encoder(report)
        status = "completed" if report_exit_code(report) == 0 else "partial"
        report["run_status"] = status
        with db_connect() as writer:
            writer.execute("UPDATE investigation_cases SET status = %s, report = %s, updated_at = now() WHERE case_id = %s",
                           (status, Jsonb(report), case["case_id"]))
        return report
    except Exception:
        with db_connect() as writer:
            writer.execute("UPDATE investigation_cases SET status = 'failed', error = %s, updated_at = now() WHERE case_id = %s",
                           ("Investigation failed", case["case_id"]))
        raise
