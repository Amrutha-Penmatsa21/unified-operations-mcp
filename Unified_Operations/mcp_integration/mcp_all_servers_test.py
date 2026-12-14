"""
Unified Operations MCP integration test.

Tests all four MCP servers through the
shared MCP client.

Read-only operations only.
"""

import asyncio
import traceback
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OPERATIONS = ROOT / "Unified_Operations"
sys.path.insert(0, str(OPERATIONS))

try:
    from .mcp_config import (
        get_github_client,
        get_splunk_client,
        get_sop_client,
        get_servicenow_client,
    )
except ImportError:
    from mcp_config import (
        get_github_client,
        get_splunk_client,
        get_sop_client,
        get_servicenow_client,
    )


def banner(title):

    print()
    print("=" * 60)
    print(title)
    print("=" * 60)


async def test_github():

    banner("GITHUB MCP")

    client = get_github_client()

    tools = await client.list_tools()

    names = {
        tool["name"]
        for tool in tools
    }

    print("Tools discovered:", len(names))

    assert len(names) > 0

    print("[PASS] GitHub MCP connected")


async def test_splunk():

    banner("SPLUNK MCP")

    client = get_splunk_client()

    tools = await client.list_tools()

    names = {
        tool["name"]
        for tool in tools
    }

    print("Tools discovered:", len(names))

    assert "get_indexes" in names
    assert "search_oneshot" in names

    indexes = await client.call_tool(
        "get_indexes",
        {}
    )

    assert isinstance(indexes, dict)

    assert indexes.get("count", 0) > 0

    print("[PASS] Splunk MCP connected")
    print("[PASS] Splunk indexes retrieved")


async def test_sop():

    banner("SOP MCP")

    client = get_sop_client()

    tools = await client.list_tools()

    names = {
        tool["name"]
        for tool in tools
    }

    assert "match_approved_sop" in names

    result = await client.call_tool(
        "match_approved_sop",
        {
            "error_message":
                "SNW100: No Valid app Instance Id"
        }
    )

    assert result["matched"] is True

    assert result["sop_key"] == "SNW100"

    print("[PASS] SOP MCP connected")
    print("[PASS] Approved SOP matched")


async def test_servicenow():

    banner("SERVICENOW MCP")

    client = get_servicenow_client()

    tools = await client.list_tools()

    names = {
        tool["name"]
        for tool in tools
    }

    assert "get_incident" in names

    health = await client.call_tool(
        "servicenow_health",
        {}
    )

    assert health["success"] is True

    incident = await client.call_tool(
        "get_incident",
        {
            "sys_id":
                "mcp-test-001"
        }
    )

    assert incident["success"] is True

    print("[PASS] ServiceNow MCP connected")

    print(
        "[PASS] Incident retrieved:",
        incident["incident"]["number"]
    )


async def main():

    banner("UNIFIED OPERATIONS MCP TEST")

    tests = [
        ("GitHub", test_github),
        ("Splunk", test_splunk),
        ("SOP", test_sop),
        ("ServiceNow", test_servicenow),
    ]

    results = {}

    for name, function in tests:

        try:

            await function()

            results[name] = True

        except Exception as error:

            results[name] = False

            print(
                f"[FAIL] {name}: "
                f"{type(error).__name__}: {error}"
            )

    banner("FINAL RESULTS")

    for name, passed in results.items():

        status = (
            "PASS"
            if passed
            else "FAIL"
        )

        print(f"{name}: {status}")

    if not all(results.values()):
        raise RuntimeError(
            "One or more MCP servers failed."
        )

    banner("ALL FOUR MCP SERVERS PASSED")


if __name__ == "__main__":

    try:

        asyncio.run(main())

    except Exception as error:

        print(
            "MCP TEST FAILED:",
            type(error).__name__,
            str(error)
        )

        traceback.print_exc()

        raise SystemExit(1)