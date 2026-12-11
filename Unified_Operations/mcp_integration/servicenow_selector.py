"""
Select the ServiceNow read backend.

Default:
    Existing SnowClient.

Optional:
    ServiceNow MCP read bridge.
"""

import os

from snow_table_client import SnowClient

from .servicenow_bridge import ServiceNowMCPClient


def get_servicenow_read_client():

    enabled = (
        os.getenv(
            "USE_SERVICENOW_MCP_READ",
            "false"
        ).strip().lower()
        == "true"
    )

    if enabled:
        return ServiceNowMCPClient()

    return SnowClient()