"""
Unified Operations MCP Agent Integration Test.

Tests:
1. SOP MCP through investigation_tools
2. Splunk MCP through investigation_tools
3. GitHub MCP through code_intelligence
4. Existing evidence generation
5. Existing error analysis

Read-only.
Does not modify incidents or operational data.
"""

import os
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]

OPERATIONS = ROOT / "Unified_Operations"

sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(OPERATIONS))


# Enable MCP before importing application modules.
os.environ["USE_SOP_MCP"] = "true"
os.environ["USE_SPLUNK_MCP"] = "true"
os.environ["USE_GITHUB_MCP"] = "true"


import investigation_tools
import code_intelligence
import github_client


ORDER_ID = "96503344-c43d-404e-976a-2b27c99c8ad7"

COMMIT = "5da2b9ae3ccea67580912f00b3b539cc438a1d32"


def test_sop():

    print("\n[1] Testing SOP MCP")

    result = investigation_tools._lookup_approved_sop(
        "SNW100: No Valid app Instance Id"
    )

    assert result is not None
    assert result["key"] == "SNW100"
    assert result["source"] == "SOP MCP"

    print("[PASS] SOP MCP integration")


def test_splunk():

    print("\n[2] Testing Splunk MCP")

    case = {
        "order": {
            "orderId": ORDER_ID
        },
        "logs": None,
        "analysis": None,
    }

    evidence = investigation_tools.Evidence()

    result = investigation_tools.run(
        "search_splunk_logs",
        case,
        evidence
    )

    assert result["ok"], result["summary"]

    assert isinstance(case["logs"], list)
    assert len(case["logs"]) > 0

    assert isinstance(case["analysis"], dict)

    assert result["count"] == len(case["logs"])

    assert len(evidence.results) == 1

    print("[PASS] Splunk MCP integration")
    print("[PASS] Existing error analysis")
    print("[PASS] Evidence result recorded")

    print("Logs:", len(case["logs"]))


def test_github():

    print("\n[3] Testing GitHub MCP")

    cfg = code_intelligence.repo_config(
        "Inventory-Orchestration"
    )

    assert cfg is not None

    client = github_client.client_for(cfg)

    assert type(client).__name__ == "GitHubMCPClient"

    result = code_intelligence.investigate(
        {
            "application": "Inventory-Orchestration",
            "gitCommit": COMMIT,
        },
        client=client,
        cfg=cfg
    )

    assert result["ref"] == COMMIT
    assert result["version_match"] is True

    print("[PASS] GitHub MCP integration")
    print("[PASS] Deployed commit verified")
    print("[PASS] Existing Code Intelligence executed")

    print("Source:", result["source"])


def main():

    print("=" * 60)
    print("MCP AGENT INTEGRATION TEST")
    print("=" * 60)

    test_sop()
    test_splunk()
    test_github()

    print()
    print("=" * 60)
    print("ALL THREE MCP INTEGRATIONS PASSED")
    print("=" * 60)


if __name__ == "__main__":
    main()
