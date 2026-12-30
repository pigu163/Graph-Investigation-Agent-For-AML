"""Thread-safe limits for a single investigation."""

import threading
import time


class InvestigationBudget:
    """Reserve analytical tool calls across parallel hypothesis workers.

    Args:
        max_tools: Maximum attempted tool calls for the entire case.
        timeout_seconds: Time available for starting further work.
    """

    def __init__(self, max_tools: int, timeout_seconds: float):
        self.max_tools = max_tools
        self.deadline = time.monotonic() + timeout_seconds
        self.calls = 0
        self.lock = threading.Lock()

    def stop_reason(self) -> str | None:
        """Check the shared case limits.

        Returns:
            The applicable stop reason, or None while work may continue.
        """
        with self.lock:
            if time.monotonic() >= self.deadline:
                return "time_budget_exhausted"
            if self.calls >= self.max_tools:
                return "tool_budget_exhausted"
        return None

    def reserve_tool(self) -> str | None:
        """Atomically reserve one tool call before it starts.

        Returns:
            A stop reason when no call can be reserved, otherwise None.
        """
        with self.lock:
            if time.monotonic() >= self.deadline:
                return "time_budget_exhausted"
            if self.calls >= self.max_tools:
                return "tool_budget_exhausted"
            self.calls += 1
        return None

    def remaining_seconds(self) -> float:
        """Measure time available for bounded model and database requests.

        Returns:
            Remaining seconds, with a small positive floor for timeout APIs.
        """
        return max(0.001, self.deadline - time.monotonic())

    def remaining_tools(self) -> int:
        """Read the current case-wide tool allowance.

        Returns:
            Calls not yet reserved; concurrent workers may reserve them next.
        """
        with self.lock:
            return max(0, self.max_tools - self.calls)
