"""
ServiceNow MCP adapter for Unified Operations.

Supports two configurations:

1. isolated
   - Uses the isolated mock ServiceNow API on port 8093.
   - Writes are restricted to mcp-test- incidents.

2. demo
   - Uses the existing Unified Operations mock API on port 8092.
   - Read operations are supported.
   - Writes require explicit server-side enablement.
   - Writes are restricted to eligible generated IO incidents.

Safety:
- Reuses the existing SnowClient.
- Never creates incidents.
- Resolution is allowed only through verified, confirmed write operations.
- Rejects historical and closed incidents.
- Requires explicit confirmation for writes.
- Verifies work notes, state changes, and resolution.
- Supports New -> In Progress and verified resolution.
"""

import os
import sys
from pathlib import Path

import requests


# ============================================================
# CONFIGURATION
# ============================================================

OPERATIONS_ROOT = Path(
    os.getenv(
        "UNIFIED_OPERATIONS_ROOT",
        str(
            Path(__file__).resolve().parent.parent.parent
            / "Unified_Operations"
        )
    )
)

if str(OPERATIONS_ROOT) not in sys.path:
    sys.path.insert(0, str(OPERATIONS_ROOT))

from snow_table_client import SnowClient, work_notes


SN_MCP_MODE = os.getenv(
    "SN_MCP_MODE",
    "isolated"
).strip().lower()


BASE_URL = os.getenv(
    "SN_MCP_BASE_URL",
    "http://127.0.0.1:8093"
).rstrip("/")


ALLOWED_URLS = {
    "isolated": {
        "http://127.0.0.1:8093",
        "http://localhost:8093",
        "http://host.docker.internal:8093",
    },
    "demo": {
        "http://host.docker.internal:8092",
    },
}


TEST_PREFIX = "mcp-test-"

DEMO_PREFIX = "uc-INC9"


CLOSED_STATES = {
    "resolved",
    "closed",
    "canceled",
    "cancelled",
}


# Demo writes are disabled unless explicitly enabled.
DEMO_WRITES_ENABLED = (
    os.getenv(
        "SN_MCP_ENABLE_DEMO_WRITES",
        "false"
    ).strip().lower() == "true"
)


# ============================================================
# SAFETY HELPERS
# ============================================================

def require_mock():
    """
    Validate the configured API endpoint.

    Only the known isolated and demo mock API
    endpoints are supported.
    """

    allowed = ALLOWED_URLS.get(SN_MCP_MODE)

    if not allowed:
        raise ValueError(
            "Unsupported ServiceNow MCP mode."
        )

    if BASE_URL not in allowed:
        raise ValueError(
            "ServiceNow MCP API URL is not allowed "
            "for the selected mode."
        )


def require_write_enabled():
    """
    Verify that writes are permitted in the
    selected environment.
    """

    require_mock()

    if SN_MCP_MODE == "isolated":
        return

    if SN_MCP_MODE == "demo":

        if not DEMO_WRITES_ENABLED:
            raise ValueError(
                "ServiceNow MCP demo writes are disabled."
            )

        return

    raise ValueError(
        "Unsupported ServiceNow MCP write mode."
    )


def require_test_incident(sys_id):
    """
    Validate the incident identifier.

    Isolated mode:
        Only mcp-test- incidents.

    Demo mode:
        Only generated IO demo incidents.

    The identifier check is an eligibility filter,
    not a substitute for authorization.
    """

    if not isinstance(sys_id, str):
        raise ValueError(
            "Invalid incident sys_id."
        )

    sys_id = sys_id.strip()

    if not sys_id:
        raise ValueError(
            "Incident sys_id cannot be empty."
        )

    if SN_MCP_MODE == "isolated":

        if not sys_id.startswith(TEST_PREFIX):
            raise ValueError(
                "Writes are restricted to dedicated "
                "MCP test incidents."
            )

        return

    if SN_MCP_MODE == "demo":

        if not sys_id.startswith(DEMO_PREFIX):
            raise ValueError(
                "Demo writes are restricted to "
                "generated IO incidents."
            )

        return

    raise ValueError(
        "Unsupported ServiceNow MCP mode."
    )


def require_editable(record):
    """
    Reject incidents that cannot be modified.
    """

    if not isinstance(record, dict):
        raise ValueError(
            "Invalid incident record."
        )

    if record.get("u_read_only"):
        raise ValueError(
            "Historical incidents are read-only."
        )

    state = str(
        record.get("state") or ""
    ).strip().lower()

    if state in CLOSED_STATES:
        raise ValueError(
            "Resolved or closed incidents "
            "cannot be updated."
        )

    if not state:
        raise ValueError(
            "Incident state is missing."
        )


def require_demo_incident(record):
    """
    Additional eligibility checks for demo writes.

    Only generated IO Order incidents are eligible.
    """

    if SN_MCP_MODE != "demo":
        return

    if not isinstance(record, dict):
        raise ValueError(
            "Invalid demo incident."
        )

    sys_id = str(
        record.get("sys_id") or ""
    )

    if not sys_id.startswith(DEMO_PREFIX):
        raise ValueError(
            "Incident is not a generated IO demo incident."
        )

    category = str(
        record.get("category") or ""
    ).strip().lower()

    if category != "io order":
        raise ValueError(
            "Only IO Order incidents can be updated."
        )

    number = str(
        record.get("number") or ""
    )

    if not number.startswith("INC9"):
        raise ValueError(
            "Invalid generated demo incident number."
        )


def require_confirmed(confirm):
    """
    Only an explicit boolean True permits writes.
    """

    if confirm is not True:
        raise ValueError(
            "Explicit confirmation is required."
        )


def get_client():
    """
    Return the existing ServiceNow Table API client.
    """

    require_mock()

    return SnowClient(
        base=BASE_URL
    )


# ============================================================
# HEALTH
# ============================================================

def health():

    require_mock()

    response = requests.get(
        f"{BASE_URL}/health",
        timeout=10
    )

    response.raise_for_status()

    return {
        "success": True,
        "health": response.json(),
        "base_url": BASE_URL,
        "mode": SN_MCP_MODE,
        "demo_writes_enabled": (
            DEMO_WRITES_ENABLED
            if SN_MCP_MODE == "demo"
            else False
        ),
    }


# ============================================================
# READ OPERATIONS
# ============================================================

def list_incidents(limit=20):

    require_mock()

    limit = max(
        1,
        min(int(limit), 100)
    )

    records = get_client().search(
        query="",
        limit=limit
    )

    return {
        "success": True,
        "count": len(records),
        "incidents": records,
    }


def get_incident(sys_id):

    require_mock()

    if not sys_id:
        raise ValueError(
            "Incident sys_id is required."
        )

    record = get_client().get(sys_id)

    return {
        "success": True,
        "incident": record,
    }


def search_incidents(text, limit=20):

    require_mock()

    if not isinstance(text, str) or not text.strip():
        raise ValueError(
            "Search text cannot be empty."
        )

    limit = max(
        1,
        min(int(limit), 100)
    )

    records = get_client().search(
        query="",
        limit=500
    )

    term = text.strip().lower()

    matches = []

    for record in records:

        searchable = " ".join([
            str(record.get("number") or ""),
            str(record.get("short_description") or ""),
            str(record.get("description") or ""),
        ]).lower()

        if term in searchable:
            matches.append(record)

    selected = matches[:limit]

    return {
        "success": True,
        "count": len(selected),
        "incidents": selected,
    }


def get_incident_history(sys_id):

    require_mock()

    if not sys_id:
        raise ValueError(
            "Incident sys_id is required."
        )

    record = get_client().get(sys_id)

    return {
        "success": True,
        "sys_id": sys_id,
        "work_notes": work_notes(record),
        "full_state_history_available": False,
    }


# ============================================================
# WORK NOTE UPDATE
# ============================================================

def add_work_note(
    sys_id,
    note,
    confirm=False
):
    """
    Add one work note to an eligible incident.

    The operation is verified by retrieving
    the incident after the update.
    """

    require_mock()

    require_test_incident(sys_id)

    if not isinstance(note, str) or not note.strip():
        raise ValueError(
            "Work note cannot be empty."
        )

    before = get_client().get(sys_id)

    require_editable(before)

    require_demo_incident(before)

    # Preserve dry-run behavior.
    if not confirm:

        return {
            "success": True,
            "dry_run": True,
            "sys_id": sys_id,
            "update_performed": False,
        }

    require_confirmed(confirm)

    require_write_enabled()

    previous_ids = {
        item.get("id")
        for item in work_notes(before)
    }

    get_client().add_work_note(
        sys_id,
        note
    )

    after = get_client().get(sys_id)

    new_notes = [
        item
        for item in work_notes(after)
        if item.get("id") not in previous_ids
        and item.get("text") == note
    ]

    verified = bool(new_notes)

    return {
        "success": verified,
        "sys_id": sys_id,
        "note_written": verified,
        "note_verified": verified,
        "note_id": (
            new_notes[-1].get("id")
            if new_notes else None
        ),
        "update_performed": True,
    }


# ============================================================
# STATE TRANSITION
# ============================================================

def set_in_progress(
    sys_id,
    confirm=False
):
    """
    Change an eligible incident from
    New to In Progress.

    Resolution and closure are not supported.
    """

    require_mock()

    require_test_incident(sys_id)

    before = get_client().get(sys_id)

    require_editable(before)

    require_demo_incident(before)

    current_state = before.get("state")

    if current_state != "New":

        return {
            "success": False,
            "reason": (
                "Only New incidents can transition "
                "to In Progress."
            ),
            "current_state": current_state,
            "update_performed": False,
        }

    if not confirm:

        return {
            "success": True,
            "dry_run": True,
            "from_state": "New",
            "to_state": "In Progress",
            "update_performed": False,
        }

    require_confirmed(confirm)

    require_write_enabled()

    get_client().set_state(
        sys_id,
        "In Progress"
    )

    after = get_client().get(sys_id)

    verified = (
        after.get("state") == "In Progress"
    )

    return {
        "success": verified,
        "sys_id": sys_id,
        "previous_state": "New",
        "current_state": after.get("state"),
        "state_verified": verified,
        "update_performed": True,
    }


# ============================================================
# INCIDENT RESOLUTION
# ============================================================

def resolve_incident(
    sys_id,
    close_code,
    close_notes,
    confirm=False
):
    """
    Resolve an eligible incident after verified remediation.

    Resolution follows the same server-side eligibility checks as
    the existing work-note and state-transition operations.
    """

    require_mock()
    require_test_incident(sys_id)

    if not isinstance(close_code, str) or not close_code.strip():
        raise ValueError("Close code cannot be empty.")

    if not isinstance(close_notes, str) or not close_notes.strip():
        raise ValueError("Close notes cannot be empty.")

    before = get_client().get(sys_id)

    require_editable(before)
    require_demo_incident(before)

    if not confirm:
        return {
            "success": True,
            "dry_run": True,
            "sys_id": sys_id,
            "to_state": "Resolved",
            "close_code": close_code,
            "update_performed": False,
        }

    require_confirmed(confirm)
    require_write_enabled()

    get_client().resolve(
        sys_id,
        close_code.strip(),
        close_notes.strip()
    )

    after = get_client().get(sys_id)

    verified = (
        after.get("state") == "Resolved"
        and str(after.get("close_code") or "").strip()
        == close_code.strip()
        and str(after.get("close_notes") or "").strip()
        == close_notes.strip()
    )

    return {
        "success": verified,
        "sys_id": sys_id,
        "previous_state": before.get("state"),
        "current_state": after.get("state"),
        "close_code": after.get("close_code"),
        "close_notes": after.get("close_notes"),
        "resolution_verified": verified,
        "update_performed": True,
    }