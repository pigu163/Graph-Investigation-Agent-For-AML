"""Compatibility interface for bounded graph investigations."""

from .graph_analysis import (
    compute_graph_features,
    detect_cycles,
    detect_fan_in,
    detect_fan_out,
    detect_rapid_pass_through,
    detect_reciprocal_flows,
    expand_transaction_graph,
    trace_fund_flow,
)

__all__ = [
    "compute_graph_features", "detect_cycles", "detect_fan_in", "detect_fan_out",
    "detect_rapid_pass_through", "detect_reciprocal_flows", "expand_transaction_graph",
    "trace_fund_flow",
]
