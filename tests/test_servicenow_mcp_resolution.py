import importlib.util
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
OPERATIONS = ROOT / "Unified_Operations"
sys.path.insert(0, str(OPERATIONS))


def load_adapter():
    path = (
        ROOT
        / "mcp_servers"
        / "servicenow_mcp"
        / "servicenow_adapter.py"
    )
    spec = importlib.util.spec_from_file_location(
        "servicenow_adapter_test",
        path,
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeSnowClient:
    def __init__(self):
        self.record = {
            "sys_id": "mcp-test-001",
            "number": "INC900215",
            "state": "In Progress",
            "category": "IO Order",
            "u_read_only": False,
        }

    def get(self, sys_id):
        return dict(self.record)

    def resolve(self, sys_id, close_code, close_notes):
        self.record["state"] = "Resolved"
        self.record["close_code"] = close_code
        self.record["close_notes"] = close_notes
        return dict(self.record)


class ServiceNowMCPResolutionTests(unittest.TestCase):
    def test_adapter_resolves_only_after_confirmation(self):
        adapter = load_adapter()
        fake = FakeSnowClient()

        adapter.SN_MCP_MODE = "isolated"
        adapter.BASE_URL = "http://127.0.0.1:8093"
        adapter.DEMO_WRITES_ENABLED = False

        with patch.object(adapter, "get_client", return_value=fake):
            dry_run = adapter.resolve_incident(
                "mcp-test-001",
                "Solved (Permanently)",
                "The verified repair completed.",
                confirm=False,
            )

            self.assertTrue(dry_run["dry_run"])
            self.assertFalse(dry_run["update_performed"])
            self.assertEqual(fake.record["state"], "In Progress")

            resolved = adapter.resolve_incident(
                "mcp-test-001",
                "Solved (Permanently)",
                "The verified repair completed.",
                confirm=True,
            )

        self.assertTrue(resolved["success"])
        self.assertTrue(resolved["resolution_verified"])
        self.assertEqual(resolved["current_state"], "Resolved")
        self.assertEqual(fake.record["close_code"], "Solved (Permanently)")

    def test_adapter_rejects_closed_incident(self):
        adapter = load_adapter()
        fake = FakeSnowClient()
        fake.record["state"] = "Resolved"

        adapter.SN_MCP_MODE = "isolated"
        adapter.BASE_URL = "http://127.0.0.1:8093"

        with patch.object(adapter, "get_client", return_value=fake):
            with self.assertRaises(ValueError):
                adapter.resolve_incident(
                    "mcp-test-001",
                    "Solved (Permanently)",
                    "The verified repair completed.",
                    confirm=True,
                )

    def test_write_bridge_resolution_is_read_after_write_verified(self):
        from mcp_integration.servicenow_write_bridge import (
            ServiceNowMCPWriteClient,
        )
        from snow_table_client import SnowError

        class FakeMCPClient:
            def call_sync(self, tool_name, arguments=None):
                if tool_name == "get_incident":
                    state = getattr(
                        FakeMCPClient,
                        "state",
                        "In Progress",
                    )
                    return {
                        "success": True,
                        "incident": {
                            "sys_id": "mcp-test-001",
                            "number": "INC900215",
                            "state": state,
                            "close_code": (
                                "Solved (Permanently)"
                                if state == "Resolved"
                                else None
                            ),
                            "close_notes": (
                                "SNW100 verified repair completed."
                                if state == "Resolved"
                                else None
                            ),
                        },
                    }
                if tool_name == "resolve_incident":
                    FakeMCPClient.state = "Resolved"
                    return {
                        "success": True,
                        "resolution_verified": True,
                    }
                raise SnowError(f"Unexpected tool: {tool_name}")

        client = ServiceNowMCPWriteClient()
        client.client = FakeMCPClient()

        record = client.resolve(
            "mcp-test-001",
            "Solved (Permanently)",
            "SNW100 verified repair completed.",
        )

        self.assertEqual(record["state"], "Resolved")
        self.assertEqual(
            record["close_code"],
            "Solved (Permanently)",
        )


if __name__ == "__main__":
    unittest.main()