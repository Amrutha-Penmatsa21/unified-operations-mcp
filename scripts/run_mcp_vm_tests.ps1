$ErrorActionPreference = "Stop"

$Repo = Split-Path -Parent $PSScriptRoot
Set-Location $Repo

python -m compileall -q Unified_Operations mcp_servers tests
python -m unittest tests.test_servicenow_mcp_resolution -v

$env:SN_MCP_MODE = "isolated"
$env:SN_MCP_ENABLE_DEMO_WRITES = "true"
$env:USE_SERVICENOW_MCP_READ = "true"
$env:USE_SERVICENOW_MCP_WRITE = "true"

python -m Unified_Operations.mcp_integration.mcp_all_servers_test
