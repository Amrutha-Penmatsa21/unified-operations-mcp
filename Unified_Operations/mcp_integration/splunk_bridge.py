"""
Splunk MCP Bridge for Unified Operations.

Purpose:
    Retrieve IO-order logs through the Splunk MCP Server.

Compatibility:
    Returns (logs, source), matching the existing
    splunk_client.order_logs() interface.

Safety:
    Read-only Splunk searches.
    No remediation or modification of logs.
"""

import json
import re
import uuid

from .mcp_config import get_splunk_client

# ============================================================
# CONFIGURATION
# ============================================================

MAX_RESULTS = 500

ORDER_ID_PATTERN = re.compile(
    r"^[0-9a-fA-F-]{36}$"
)


# ============================================================
# ERRORS
# ============================================================

class SplunkMCPError(Exception):
    """Raised when Splunk MCP retrieval fails."""


# ============================================================
# ORDER ID VALIDATION
# ============================================================

def validate_order_id(order_id):
    """Validate an IO-order UUID before searching."""

    order_id = str(order_id or "").strip()

    if not ORDER_ID_PATTERN.fullmatch(order_id):
        raise ValueError(
            "Invalid IO order ID format."
        )

    try:
        uuid.UUID(order_id)

    except ValueError:
        raise ValueError(
            "Invalid IO order UUID."
        ) from None

    return order_id


# ============================================================
# SPLUNK EVENT PARSING
# ============================================================

def parse_event(event):
    """
    Convert one Splunk search event into an IO log dictionary.

    Splunk normally returns the original JSON event
    inside the _raw field.
    """

    if not isinstance(event, dict):
        return None

    raw = event.get("_raw")

    if isinstance(raw, dict):
        return raw

    if isinstance(raw, str):

        try:
            parsed = json.loads(raw)

        except json.JSONDecodeError:
            return None

        return parsed if isinstance(parsed, dict) else None

    # Support already-parsed JSON events.
    if "orderId" in event:
        return event

    return None


# ============================================================
# MCP LOG RETRIEVAL
# ============================================================

def order_logs(order_id, max_results=MAX_RESULTS):
    """
    Retrieve logs for one IO order through Splunk MCP.

    Args:
        order_id:
            UUID of the IO order.

        max_results:
            Maximum number of events requested.

    Returns:
        tuple:
            (logs, source)

            logs:
                List of original IO-order JSON dictionaries.

            source:
                Splunk MCP source description.
    """

    order_id = validate_order_id(order_id)

    max_results = max(
        1,
        min(int(max_results), 1000)
    )

    # Search only the requested IO order.
    query = (
        f'search index=main '
        f'orderId="{order_id}" '
        f'earliest=0 '
        f'| sort 0 _time'
    )

    client = get_splunk_client()

    try:

        result = client.call_sync(
            "search_oneshot",
            {
                "query": query,
                "earliest_time": "0",
                "latest_time": "now",
                "max_count": max_results,
                "output_format": "json",
                "sanitize_output": True
            }
        )

    except Exception as error:

        raise SplunkMCPError(
            f"Splunk MCP search failed: {error}"
        ) from error

    # ========================================================
    # VALIDATE MCP RESPONSE
    # ========================================================

    if not isinstance(result, dict):

        raise SplunkMCPError(
            "Splunk MCP returned an invalid response."
        )

    events = result.get("events")

    if not isinstance(events, list):

        raise SplunkMCPError(
            "Splunk MCP response does not contain "
            "a valid events list."
        )

    # ========================================================
    # PARSE IO-ORDER LOGS
    # ========================================================

    logs = []

    for event in events:

        parsed = parse_event(event)

        if parsed is None:
            continue

        event_order_id = str(
            parsed.get("orderId") or ""
        )

        if event_order_id.lower() != order_id.lower():
            continue

        logs.append(parsed)

    # ========================================================
    # SORT BY ORIGINAL EVENT TIMESTAMP
    # ========================================================

    logs.sort(
        key=lambda item: str(
            item.get("timestamp") or ""
        )
    )

    source = "Splunk (MCP index=main)"

    return logs, source