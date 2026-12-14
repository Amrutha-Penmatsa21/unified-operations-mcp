$ErrorActionPreference = "Stop"

$Repo = Split-Path -Parent $PSScriptRoot
$Mcp = Join-Path $Repo "mcp_servers"

Write-Host "Building Unified Operations MCP images..."

docker network inspect servicenow-mcp-net *> $null
if ($LASTEXITCODE -ne 0) {
    docker network create servicenow-mcp-net
}

docker compose -f (Join-Path $Mcp "docker-compose.vm.yml") up -d --build

$SopContext = Join-Path $Mcp "sop_mcp"
$ServiceNowContext = Join-Path $Mcp "servicenow_mcp"
$SplunkContext = Join-Path $Mcp "splunk_mcp_source\python"

docker build -t unified-sop-mcp:dev $SopContext
docker build -t unified-servicenow-mcp:dev $ServiceNowContext
docker build -t unified-splunk-mcp:dev $SplunkContext

Write-Host ""
Write-Host "MCP images and isolated ServiceNow API are ready."
Write-Host "Isolated API: http://127.0.0.1:8093/health"
