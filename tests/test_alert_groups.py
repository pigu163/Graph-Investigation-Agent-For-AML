"""Rule priorities use account, currency and event-hour evidence."""

from graph_investigation_agent_for_aml.web_api.alert_groups import group_alerts


def test_group_priorities_and_scope():
    def signal(kind, idx, *, account="A", currency="USD", time="2026-01-01T10:05:00"):
        return {"alert_id": str(idx), "alert_type": kind, "source_dataset": "data", "bank_id": "B",
                "account_id": account, "currency": currency, "event_time": time,
                "detected_at": f"2026-01-01T11:00:{idx:02d}+00:00", "transaction_id": str(idx),
                "transaction": {"source_bank": "B", "source_account": "A",
                                "destination_bank": "B", "destination_account": "Z"}}

    data = [signal("fan_in", 1), signal("fan_out", 2), signal("high_turnover", 3),
            signal("high_inflow", 4, account="X"), signal("fan_in", 5, account="X"),
            signal("high_turnover", 6, currency="EUR"), signal("fan_out", 7, time="2026-01-01T11:00:00")]
    groups = group_alerts(data)
    assert [g["priority"] for g in groups] == ["high", "medium", "low", "low"]
    assert len(groups[0]["signals"]) == 3
    assert groups[0]["party"] == "sender"
    assert groups[1]["strategies"] == ["Funds concentration"]
    assert groups[0]["window_end"] == "2026-01-01T11:00:00"


def test_disabled_and_reprioritized_policies():
    from graph_investigation_agent_for_aml.web_api.alert_groups import DEFAULT_POLICIES

    transaction = {"source_bank": "B", "source_account": "A", "destination_bank": "B", "destination_account": "C"}
    common = {"source_dataset": "data", "bank_id": "B", "account_id": "A", "currency": "USD",
              "event_time": "2026-01-01T10:01:00", "detected_at": "2026-01-01T10:01:00Z", "transaction": transaction}
    signals = [{**common, "alert_id": str(i), "alert_type": kind} for i, kind in enumerate(("fan_in", "high_inflow"))]
    policies = {name: policy.copy() for name, policy in DEFAULT_POLICIES.items()}
    policies["concentration"]["enabled"] = False
    assert group_alerts(signals, policies)[0]["priority"] == "low"
    policies["concentration"].update(enabled=True, priority="high")
    assert group_alerts(signals, policies)[0]["priority"] == "high"


def test_investigation_anchor_covers_later_signal():
    transaction = {"source_bank": "B", "source_account": "A", "destination_bank": "B", "destination_account": "C"}
    common = {"source_dataset": "data", "bank_id": "B", "account_id": "A", "currency": "USD", "transaction": transaction}
    alerts = [{**common, "alert_id": "early", "alert_type": "fan_in", "event_time": "2026-01-01T10:01:00", "detected_at": "2026-01-01T10:10:00Z"},
              {**common, "alert_id": "later", "alert_type": "fan_out", "event_time": "2026-01-01T10:04:00", "detected_at": "2026-01-01T10:11:00Z"}]
    assert group_alerts(alerts)[0]["alert_id"] == "later"


def test_distinct_explicit_windows_are_not_combined():
    transaction = {"source_bank": "B", "source_account": "A", "destination_bank": "B", "destination_account": "C"}
    common = {"source_dataset": "data", "bank_id": "B", "account_id": "A", "currency": "USD", "transaction": transaction,
              "detected_at": "2026-01-01T11:00:00Z"}
    alerts = [
        {**common, "alert_id": "a", "alert_type": "fan_in", "event_time": "2026-01-01T10:05:00", "window_start": "2026-01-01T10:00:00", "window_end": "2026-01-01T10:15:00"},
        {**common, "alert_id": "b", "alert_type": "fan_out", "event_time": "2026-01-01T10:20:00", "window_start": "2026-01-01T10:15:00", "window_end": "2026-01-01T10:30:00"},
        {**common, "alert_id": "c", "alert_type": "high_inflow", "event_time": "2026-01-01T10:05:00", "window_start": "2026-01-01T10:00:00", "window_end": "2026-01-01T11:00:00"},
    ]
    groups = group_alerts(alerts)
    assert len(groups) == 3
    assert all(group["priority"] == "low" for group in groups)
    assert {group["window_end"] for group in groups} == {"2026-01-01T10:15:00", "2026-01-01T10:30:00", "2026-01-01T11:00:00"}


def test_distinct_saved_settings_do_not_combine_crossings():
    transaction = {"source_bank": "B", "source_account": "A", "destination_bank": "B", "destination_account": "C"}
    common = {"source_dataset": "data", "bank_id": "B", "account_id": "A", "currency": "USD", "transaction": transaction,
              "detected_at": "2026-01-01T11:00:00Z", "event_time": "2026-01-01T10:05:00"}
    alerts = [{**common, "alert_id": "a", "alert_type": "fan_in", "rule_version": "demo-settings-aaa"},
              {**common, "alert_id": "b", "alert_type": "high_inflow", "rule_version": "demo-settings-bbb"}]
    groups = group_alerts(alerts)
    assert len(groups) == 2 and all(group["priority"] == "low" for group in groups)
