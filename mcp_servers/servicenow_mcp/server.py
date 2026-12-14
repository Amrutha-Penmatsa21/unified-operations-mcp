"""
Unified Operations Custom ServiceNow MCP Server.

Standalone Phase 5 implementation.
"""

from mcp.server.fastmcp import FastMCP

import servicenow_adapter as adapter


mcp = FastMCP(
    "Unified Operations ServiceNow MCP"
)


# ============================================================
# ERROR HANDLING
# ============================================================

def safe_call(function, *args, **kwargs):

    try:
        return function(*args, **kwargs)

    except Exception as error:
        return {
            "success": False,
            "error_type": type(error).__name__,
            "error": str(error)
        }


# ============================================================
# READ-ONLY TOOLS
# ============================================================

@mcp.tool()
def servicenow_health() -> dict:
    """Check isolated ServiceNow mock API health."""

    return safe_call(
        adapter.health
    )


@mcp.tool()
def list_incidents(
    limit: int = 20
) -> dict:
    """List mock ServiceNow incidents."""

    return safe_call(
        adapter.list_incidents,
        limit
    )


@mcp.tool()
def get_incident(
    sys_id: str
) -> dict:
    """Retrieve one incident by sys_id."""

    return safe_call(
        adapter.get_incident,
        sys_id
    )


@mcp.tool()
def search_incidents(
    text: str,
    limit: int = 20
) -> dict:
    """Search incident descriptions."""

    return safe_call(
        adapter.search_incidents,
        text,
        limit
    )


@mcp.tool()
def get_incident_history(
    sys_id: str
) -> dict:
    """Retrieve incident work-note history."""

    return safe_call(
        adapter.get_incident_history,
        sys_id
    )


# ============================================================
# CONTROLLED WRITE TOOLS
# ============================================================

@mcp.tool()
def add_work_note(
    sys_id: str,
    note: str,
    confirm: bool = False
) -> dict:
    """
    Add a work note to a dedicated MCP test incident.

    confirm=False performs a dry-run.
    """

    return safe_call(
        adapter.add_work_note,
        sys_id,
        note,
        confirm
    )


@mcp.tool()
def set_in_progress(
    sys_id: str,
    confirm: bool = False
) -> dict:
    """
    Change an incident from New to In Progress.
    """

    return safe_call(
        adapter.set_in_progress,
        sys_id,
        confirm
    )


@mcp.tool()
def resolve_incident(
    sys_id: str,
    close_code: str,
    close_notes: str,
    confirm: bool = False
) -> dict:
    """
    Resolve an eligible incident after verified remediation.

    Resolution requires explicit confirmation and server-side
    eligibility, write-mode, and read-after-write checks.
    """

    return safe_call(
        adapter.resolve_incident,
        sys_id,
        close_code,
        close_notes,
        confirm
    )


# ============================================================
# SERVER STARTUP
# ============================================================

if __name__ == "__main__":

    mcp.run(
        transport="stdio"
    )