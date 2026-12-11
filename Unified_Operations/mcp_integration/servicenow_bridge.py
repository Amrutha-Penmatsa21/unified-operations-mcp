"""
ServiceNow MCP compatibility bridge.

Phase 7 - Read-only integration.

Provides:
- Incident retrieval
- Incident listing
- Historical incident search

Uses the existing custom ServiceNow MCP Server.

Write operations are deliberately not implemented here.
"""

from .mcp_config import get_servicenow_client


class ServiceNowMCPError(Exception):
    pass


class ServiceNowMCPClient:

    def __init__(self):

        self.client = get_servicenow_client()

        self.source = "ServiceNow MCP"

    def _call(self, tool_name, arguments=None):

        try:

            result = self.client.call_sync(
                tool_name,
                arguments or {}
            )

        except Exception as error:

            raise ServiceNowMCPError(
                f"{tool_name} failed: {error}"
            ) from error

        if not isinstance(result, dict):

            raise ServiceNowMCPError(
                "Invalid ServiceNow MCP response."
            )

        if result.get("success") is not True:

            raise ServiceNowMCPError(
                str(result.get("error") or result)
            )

        return result

    # =====================================================
    # INCIDENT RETRIEVAL
    # =====================================================

    def get(self, sys_id):

        result = self._call(
            "get_incident",
            {
                "sys_id": sys_id
            }
        )

        incident = result.get("incident")

        if not isinstance(incident, dict):

            raise ServiceNowMCPError(
                "Incident response is invalid."
            )

        return incident

    # =====================================================
    # INCIDENT LISTING
    # =====================================================

    def list_incidents(self, limit=100):

        limit = max(
            1,
            min(int(limit), 100)
        )

        result = self._call(
            "list_incidents",
            {
                "limit": limit
            }
        )

        incidents = result.get("incidents")

        if not isinstance(incidents, list):

            raise ServiceNowMCPError(
                "Incident list response is invalid."
            )

        return incidents

    # =====================================================
    # HISTORICAL INCIDENT SEARCH
    # =====================================================

    def search(self, query="", limit=100):

        """
        Initial compatibility for the Historical Agent.

        Supported query:
        stateINResolved,Closed^ORDERBYDESCresolved_at

        General ServiceNow encoded queries are not
        supported by this bridge yet.
        """

        supported = (
            "stateINResolved,Closed^ORDERBYDESCresolved_at"
        )

        if query and query != supported:

            raise ServiceNowMCPError(
                "Unsupported ServiceNow query."
            )

        records = self.list_incidents(limit=100)

        if not query:
            return records[:limit]

        historical = [
            record
            for record in records
            if str(
                record.get("state") or ""
            ).strip().lower()
            in {"resolved", "closed"}
        ]

        historical.sort(
            key=lambda record: str(
                record.get("resolved_at")
                or record.get("updated")
                or ""
            ),
            reverse=True
        )

        return historical[:limit]