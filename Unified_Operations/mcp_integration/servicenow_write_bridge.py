"""
ServiceNow MCP write compatibility bridge.

Phase 7 - Unified Operations MCP Integration.

Purpose:
    Provide the ServiceNow interface expected by the
    existing TicketUpdater agent.

Supported:
    - Incident retrieval
    - Controlled work-note updates
    - Work-note verification
    - New -> In Progress transitions
    - State verification

Safety:
    - Uses existing ServiceNow MCP server.
    - Preserves server-side eligibility checks.
    - Requires explicit confirmation.
    - Converts MCP failures into SnowError.
    - Does not create incidents.
    - Does not resolve or close incidents.

The existing SnowClient remains available as the
default backend.
"""

from snow_table_client import SnowError, work_notes

from .servicenow_bridge import ServiceNowMCPClient


class ServiceNowMCPWriteClient(ServiceNowMCPClient):
    """
    MCP-backed ServiceNow client compatible with
    the existing TicketUpdater interface.
    """

    # ========================================================
    # MCP ERROR HANDLING
    # ========================================================

    def _call(self, tool_name, arguments=None):
        """
        Execute an MCP operation.

        Convert MCP errors to SnowError so the existing
        TicketUpdater exception handling remains valid.
        """

        try:
            return super()._call(
                tool_name,
                arguments
            )

        except SnowError:
            raise

        except Exception as error:
            raise SnowError(
                f"ServiceNow MCP {tool_name} failed: {error}"
            ) from error

    # ========================================================
    # INCIDENT RETRIEVAL
    # ========================================================

    def get(self, sys_id):
        """
        Retrieve an incident through ServiceNow MCP.

        Returns the incident dictionary expected by
        the existing TicketUpdater.
        """

        return super().get(sys_id)

    # ========================================================
    # WORK NOTE UPDATE
    # ========================================================

    def add_work_note(self, sys_id, text):
        """
        Write one work note through ServiceNow MCP.

        The MCP server independently validates:
            - Incident eligibility
            - Incident state
            - Write permissions
            - Explicit confirmation

        The bridge independently verifies the saved note.
        """

        if not isinstance(text, str) or not text.strip():
            raise SnowError(
                "Work note cannot be empty."
            )

        # Read existing notes before writing.
        before = self.get(sys_id)

        previous_ids = {
            note.get("id")
            for note in work_notes(before)
            if note.get("id")
        }

        # Execute the MCP write operation.
        result = self._call(
            "add_work_note",
            {
                "sys_id": sys_id,
                "note": text,
                "confirm": True
            }
        )

        if not result.get("note_verified"):
            raise SnowError(
                "MCP work-note verification failed."
            )

        # Independent read-after-write verification.
        record = self.get(sys_id)

        new_notes = [
            note
            for note in work_notes(record)
            if note.get("text") == text
            and note.get("id")
            and note.get("id") not in previous_ids
        ]

        if not new_notes:
            raise SnowError(
                "Newly written work note was not found "
                "during verification."
            )

        expected_id = result.get("note_id")

        if expected_id and not any(
            note.get("id") == expected_id
            for note in new_notes
        ):
            raise SnowError(
                "MCP work-note ID does not match "
                "the persisted incident."
            )

        # TicketUpdater expects the updated incident record.
        return record

    # ========================================================
    # STATE TRANSITION
    # ========================================================

    def set_state(self, sys_id, state):
        """
        Support only New -> In Progress.

        All other state changes are rejected.
        """

        if state != "In Progress":
            raise SnowError(
                "ServiceNow MCP supports only "
                "New to In Progress transitions."
            )

        before = self.get(sys_id)

        if before.get("state") != "New":
            raise SnowError(
                "Only New incidents can transition "
                "to In Progress."
            )

        result = self._call(
            "set_in_progress",
            {
                "sys_id": sys_id,
                "confirm": True
            }
        )

        if not result.get("state_verified"):
            raise SnowError(
                "MCP state transition verification failed."
            )

        # Independent read-after-write verification.
        record = self.get(sys_id)

        if record.get("state") != "In Progress":
            raise SnowError(
                "ServiceNow did not persist "
                "the In Progress state."
            )

        return record

    # ========================================================
    # INCIDENT RESOLUTION
    # ========================================================

    def resolve(self, sys_id, close_code, close_notes):
        """
        Resolution is intentionally unavailable.

        The MCP server must independently verify approved
        remediation evidence before this can be enabled.
        """

        raise SnowError(
            "ServiceNow MCP resolution is not enabled. "
            "A verified-remediation policy is required."
        )