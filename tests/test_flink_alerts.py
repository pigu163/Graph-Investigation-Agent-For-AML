"""Integration test for the live Flink alert job in an isolated Compose project.

Run with AML_FLINK_TEST_COMPOSE pointing to a Compose file after submitting a job
with fan/count thresholds of 2 and amount/net/turnover thresholds of 100 US Dollar.
"""
import json
import os
import subprocess
import time
from pathlib import Path

import pytest

from graph_investigation_agent_for_aml.streaming.replay import build_event


@pytest.mark.skipif(not os.getenv("AML_FLINK_TEST_COMPOSE"), reason="requires an isolated Flink test stack")
def test_single_hop_alerts_and_deduplication():
    root = Path(__file__).resolve().parents[1]
    compose = ["docker", "compose", "-p", "aml-rule-test", "--project-directory", str(root),
               "-f", os.environ["AML_FLINK_TEST_COMPOSE"]]
    rows = [
        ["2030/01/01 10:01", "1", "S1", "1", "TARGET", "40", "US Dollar", "40", "US Dollar", "ACH", "0"],
        ["2030/01/01 10:02", "1", "S2", "1", "TARGET", "80", "US Dollar", "80", "US Dollar", "ACH", "0"],
        ["2030/01/01 10:03", "1", "TARGET", "1", "R1", "40", "US Dollar", "40", "US Dollar", "ACH", "0"],
        ["2030/01/01 10:04", "1", "TARGET", "1", "R2", "80", "US Dollar", "80", "US Dollar", "ACH", "0"],
        ["2030/01/01 11:10", "1", "OTHER", "1", "OTHER2", "1", "Euro", "1", "Euro", "ACH", "0"],
    ]
    events = [build_event(Path("test-rules.csv"), i, row) for i, row in enumerate(rows, 1)]
    payload = "".join(json.dumps(event) + "\n" for event in events + events)
    subprocess.run(compose + ["exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
                   "--bootstrap-server", "localhost:29092", "--topic", "aml-transactions"],
                   input=payload, text=True, check=True, capture_output=True)
    sql = "SELECT payload->>'alert_type' FROM risk_alerts WHERE source_dataset='test-rules' AND payload->>'account_id'='TARGET' ORDER BY 1"
    expected = sorted(["fan_in", "fan_out", "gather_scatter_candidate", "high_in_count", "high_out_count",
                       "high_inflow", "high_outflow", "high_net_inflow", "high_turnover"])
    for _ in range(60):
        result = subprocess.run(compose + ["exec", "-T", "postgres", "psql", "-U", "aml_user", "-d", "aml_db", "-At", "-c", sql],
                                text=True, check=True, capture_output=True)
        found = result.stdout.splitlines()
        if found == expected:
            break
        time.sleep(1)
    assert found == expected

    sql = """SELECT in_tx_count, out_tx_count, in_amount_avg, in_amount_min, in_amount_max,
                    out_amount_avg, out_amount_min, out_amount_max
             FROM account_window_features WHERE source_dataset='test-rules' AND account_id='TARGET'
             AND currency='US Dollar' AND feature_version='hourly-v2'"""
    for _ in range(60):
        result = subprocess.run(compose + ["exec", "-T", "postgres", "psql", "-U", "aml_user", "-d", "aml_db", "-At", "-c", sql],
                                text=True, check=True, capture_output=True)
        if result.stdout.strip():
            break
        time.sleep(1)
    assert result.stdout.strip() == "2|2|60.00000000|40.00000000|80.00000000|60.00000000|40.00000000|80.00000000"
    sql = """SELECT in_amount_avg IS NULL, in_amount_min IS NULL, in_amount_max IS NULL
             FROM account_window_features WHERE source_dataset='test-rules' AND account_id='S1'
             AND currency='US Dollar' AND feature_version='hourly-v2'"""
    result = subprocess.run(compose + ["exec", "-T", "postgres", "psql", "-U", "aml_user", "-d", "aml_db", "-At", "-c", sql],
                            text=True, check=True, capture_output=True)
    assert result.stdout.strip() == "t|t|t"
