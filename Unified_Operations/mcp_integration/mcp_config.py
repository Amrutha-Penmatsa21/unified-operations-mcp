"""
Unified Operations MCP configuration.

Configured MCP servers:

1. GitHub MCP
2. Splunk MCP
3. SOP MCP
4. ServiceNow MCP

ServiceNow modes:

isolated:
    Existing MCP test API on port 8093.

demo:
    Existing Unified Operations mock API on port 8092.

The default mode is isolated.

Demo writes require explicit enablement.
"""

import os
from pathlib import Path

from .mcp_client import (
    UnifiedMCPClient,
    docker_client,
)


# ============================================================
# PROJECT CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

GITHUB_IMAGE = (
    "ghcr.io/github/github-mcp-server:latest"
)

SPLUNK_IMAGE = "unified-splunk-mcp:dev"

SOP_IMAGE = "unified-sop-mcp:dev"

SERVICENOW_IMAGE = "unified-servicenow-mcp:dev"


# ============================================================
# COMMON HELPERS
# ============================================================

def project_mount():

    return (
        f"type=bind,source={PROJECT_ROOT},"
        "target=/project,readonly"
    )


# ============================================================
# GITHUB MCP
# ============================================================

def get_github_client():

    token = os.getenv(
        "GITHUB_PERSONAL_ACCESS_TOKEN"
    )

    if not token:
        raise RuntimeError(
            "GITHUB_PERSONAL_ACCESS_TOKEN is missing."
        )

    return UnifiedMCPClient(
        command="docker",

        args=[
            "run",
            "--rm",
            "-i",

            "-e",
            "GITHUB_PERSONAL_ACCESS_TOKEN",

            GITHUB_IMAGE,

            "stdio",
            "--read-only",
            "--toolsets=repos,git",
        ],

        environment=os.environ.copy(),

        name="GitHub MCP"
    )


# ============================================================
# SPLUNK MCP
# ============================================================

def get_splunk_client():

    password = os.getenv(
        "SPLUNK_PASSWORD"
    )

    if not password:
        raise RuntimeError(
            "SPLUNK_PASSWORD is missing."
        )

    host = os.getenv(
        "SPLUNK_MCP_HOST",
        "172.17.0.3"
    )

    port = os.getenv(
        "SPLUNK_MCP_PORT",
        "8089"
    )

    return UnifiedMCPClient(
        command="docker",

        args=[
            "run",
            "--rm",
            "-i",

            "--network",
            "bridge",

            "-e",
            "SPLUNK_PASSWORD",

            "-e",
            "SPLUNK_USERNAME=admin",

            "-e",
            f"SPLUNK_HOST_FOR_DOCKER={host}",

            "-e",
            f"SPLUNK_HOST={host}",

            "-e",
            f"SPLUNK_PORT={port}",

            "-e",
            "VERIFY_SSL=false",

            "-e",
            "TRANSPORT=stdio",

            "-e",
            "SPL_MAX_EVENTS_COUNT=100",

            "-e",
            "SPL_SAFE_TIMERANGE=24h",

            "-e",
            "SPL_SANITIZE_OUTPUT=true",

            SPLUNK_IMAGE,
        ],

        environment=os.environ.copy(),

        name="Splunk MCP"
    )


# ============================================================
# SOP MCP
# ============================================================

def get_sop_client():

    return docker_client(
        image=SOP_IMAGE,

        name="SOP MCP",

        mounts=[
            project_mount()
        ]
    )


# ============================================================
# SERVICENOW MCP
# ============================================================

def get_servicenow_client():
    """
    Create the ServiceNow MCP client.

    Default:
        Isolated API on port 8093.

    Optional:
        Demo API on port 8092.

    Demo writes remain disabled unless
    explicitly enabled.
    """

    mode = os.getenv(
        "SN_MCP_MODE",
        "isolated"
    ).strip().lower()

    if mode == "isolated":

        api_url = (
            "http://host.docker.internal:8093"
        )

    elif mode == "demo":

        api_url = (
            "http://host.docker.internal:8092"
        )

    else:

        raise ValueError(
            "Unsupported SN_MCP_MODE. "
            "Use isolated or demo."
        )

    enable_demo_writes = (
        os.getenv(
            "SN_MCP_ENABLE_DEMO_WRITES",
            "false"
        ).strip().lower()
    )

    if enable_demo_writes not in (
        "true",
        "false"
    ):
        raise ValueError(
            "SN_MCP_ENABLE_DEMO_WRITES "
            "must be true or false."
        )

    return docker_client(
        image=SERVICENOW_IMAGE,

        name="ServiceNow MCP",

        network="servicenow-mcp-net",

        environment={
            "SN_MCP_MODE": mode,
            "SN_MCP_BASE_URL": api_url,
            "SN_MCP_ENABLE_DEMO_WRITES":
                enable_demo_writes,
        },

        mounts=[
            project_mount()
        ]
    )


# ============================================================
# CLIENT REGISTRY
# ============================================================

CLIENT_FACTORIES = {
    "github": get_github_client,
    "splunk": get_splunk_client,
    "sop": get_sop_client,
    "servicenow": get_servicenow_client,
}


def get_client(server_name):

    name = server_name.lower().strip()

    if name not in CLIENT_FACTORIES:

        raise ValueError(
            f"Unknown MCP server: {server_name}"
        )

    return CLIENT_FACTORIES[name]()


def configured_servers():

    return list(CLIENT_FACTORIES)