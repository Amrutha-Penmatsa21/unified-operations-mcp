"""
SOP MCP bridge for Unified Operations.

Purpose:
    Retrieve approved SOP information through MCP.

Compatibility:
    Return the same SOP dictionary structure used by
    the existing Unified Operations application.

Safety:
    Read-only.
    No remediation execution.
    No invented SOP steps.
"""

from pathlib import Path
import sys


# ============================================================
# IMPORT SHARED MCP CONFIGURATION
# ============================================================

MCP_DIR = Path(__file__).resolve().parent

if str(MCP_DIR) not in sys.path:
    sys.path.insert(0, str(MCP_DIR))

from .mcp_config import get_sop_client


# ============================================================
# ERRORS
# ============================================================

class SOPMCPError(Exception):
    """Raised when SOP MCP retrieval fails."""


# ============================================================
# SOP MATCHING
# ============================================================

def match_sop(error_message):
    """
    Retrieve an approved SOP using the custom SOP MCP server.

    Returns:
        dict: SOP entry in existing application format.
        None: No approved SOP matches.

    A connection failure raises SOPMCPError rather than
    silently treating the error as Not-in-SOP.
    """

    error_message = str(error_message or "").strip()

    if not error_message:
        return None

    try:

        client = get_sop_client()

        result = client.call_sync(
            "match_approved_sop",
            {
                "error_message": error_message
            }
        )

    except Exception as error:

        raise SOPMCPError(
            f"SOP MCP lookup failed: {error}"
        ) from error

    if not isinstance(result, dict):

        raise SOPMCPError(
            "SOP MCP returned an invalid response."
        )

    if result.get("success") is not True:

        raise SOPMCPError(
            "SOP MCP did not complete successfully."
        )

    matched = result.get("matched")

    if matched is False:
        return None

    if matched is not True:

        raise SOPMCPError(
            "SOP MCP response does not contain a valid match status."
        )

    required_fields = [
        "sop_key",
        "category",
        "approved_steps",
        "root_cause",
    ]

    missing = [
        field
        for field in required_fields
        if field not in result
    ]

    if missing:

        raise SOPMCPError(
            f"SOP MCP response missing fields: {missing}"
        )

    steps = result["approved_steps"]
    root_cause = result["root_cause"]

    if not isinstance(steps, list):

        raise SOPMCPError(
            "Approved SOP steps must be a list."
        )

    if not isinstance(root_cause, list):

        raise SOPMCPError(
            "SOP root cause must be a list."
        )

    if not all(isinstance(step, str) for step in steps):

        raise SOPMCPError(
            "Approved SOP contains an invalid step."
        )

    if not all(isinstance(item, str) for item in root_cause):

        raise SOPMCPError(
            "SOP root cause contains an invalid entry."
        )

    return {
        "key": result["sop_key"],
        "category": result["category"],
        "solution": list(steps),
        "root_cause": list(root_cause),
        "source": "SOP MCP",
    }