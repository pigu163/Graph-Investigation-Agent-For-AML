"""Group rule alerts into explainable windowed investigation priorities."""

from datetime import datetime, timedelta


DEFAULT_POLICIES = {
    "concentration": {"label": "Funds concentration", "priority": "medium", "enabled": True},
    "distribution": {"label": "Funds distribution", "priority": "medium", "enabled": True},
    "gather_scatter": {"label": "Concentration and distribution", "priority": "medium", "enabled": True},
    "high_turnover": {"label": "High-turnover concentration and distribution", "priority": "high", "enabled": True},
    "large_transaction": {"label": "Large transaction", "priority": "low", "enabled": True},
}


def group_alerts(alerts, policies=None):
    """Group crossings by account, currency and window, preserving their evidence."""
    policies = policies or DEFAULT_POLICIES
    groups = {}
    for alert in alerts:
        if alert.get("window_start") and alert.get("window_end"):
            start = datetime.fromisoformat(alert["window_start"])
            end = datetime.fromisoformat(alert["window_end"])
        else:
            start = datetime.fromisoformat(alert["event_time"]).replace(minute=0, second=0, microsecond=0)
            end = start + timedelta(hours=1)
        version = alert.get("rule_version", "")
        revision = version if "-settings-" in version else ""
        key = (alert["source_dataset"], alert["bank_id"], alert["account_id"], alert["currency"], start.isoformat(), end.isoformat(), revision)
        groups.setdefault(key, []).append(alert)

    result = []
    for key, evidence in groups.items():
        types = {item["alert_type"] for item in evidence}
        gathering = "gather_scatter_candidate" in types or {"fan_in", "fan_out"} <= types
        matched = {
            "concentration": {"fan_in", "high_inflow"} <= types,
            "distribution": {"fan_out", "high_outflow"} <= types,
            "gather_scatter": gathering,
            "high_turnover": gathering and "high_turnover" in types,
            "large_transaction": "large_transaction" in types,
        }
        matches = [{"id": name, **policies[name]} for name, hit in matched.items()
                   if hit and policies[name]["enabled"]]
        rank = {"low": 0, "medium": 1, "high": 2}
        matches.sort(key=lambda policy: rank[policy["priority"]])
        level = matches[-1]["priority"] if matches else "low"
        strategies = [policy["label"] for policy in matches]
        priority_basis = ([{"label": policy["label"], "priority": policy["priority"]} for policy in matches]
                          or [{"label": "No configured policy matched", "priority": "low"}])
        # Use the latest event as anchor so investigation includes all earlier crossings.
        anchor = max(evidence, key=lambda item: (item["event_time"], item["detected_at"], item["alert_id"]))
        transaction = anchor["transaction"]
        party = "sender" if (key[1], key[2]) == (transaction["source_bank"], transaction["source_account"]) else "recipient"
        # Preserve existing one-hour queue IDs; include the end for other window sizes.
        identity = key[:5] if datetime.fromisoformat(key[5]) - datetime.fromisoformat(key[4]) == timedelta(hours=1) else key[:6]
        if key[6]:
            identity += (key[6],)
        result.append({**anchor, "group_id": "|".join(f"{len(part)}:{part}" for part in identity),
                       "window_start": key[4], "window_end": key[5],
                       "priority": level, "strategies": strategies, "priority_basis": priority_basis,
                       "signals": evidence, "party": party})
    order = {"high": 0, "medium": 1, "low": 2}
    result.sort(key=lambda group: group["detected_at"], reverse=True)
    result.sort(key=lambda group: order[group["priority"]])
    return result
