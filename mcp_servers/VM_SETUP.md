# Unified Operations MCP VM Setup

Run these commands in Windows PowerShell inside the VM.

## 1. Start Rancher Desktop

Enable the Docker-compatible CLI and wait until Docker reports a running engine.

## 2. Set required secrets

```powershell
$env:GITHUB_PERSONAL_ACCESS_TOKEN = "<github-token>"
$env:SPLUNK_PASSWORD = "<splunk-password>"
$env:SPLUNK_MCP_HOST = "<splunk-host>"
$env:SPLUNK_MCP_PORT = "8089"
$env:SN_MCP_MODE = "isolated"
$env:SN_MCP_ENABLE_DEMO_WRITES = "true"
```

GitHub and Splunk credentials are optional only when those external servers are not tested.

## 3. Build and start the MCP environment

```powershell
.\scripts\setup_mcp_vm.ps1
```

The setup script builds the SOP, ServiceNow, and Splunk MCP images and starts the isolated
ServiceNow test API on port 8093.

## 4. Run tests

```powershell
.\scripts\run_mcp_vm_tests.ps1
```

The resolution tests verify:

- explicit confirmation is required
- closed incidents are rejected
- the MCP bridge performs read-after-write verification
- close code and close notes are persisted

## 5. Verify the isolated API

```powershell
Invoke-RestMethod "http://127.0.0.1:8093/health"
Invoke-RestMethod "http://127.0.0.1:8093/api/now/table/incident/mcp-test-001"
```
