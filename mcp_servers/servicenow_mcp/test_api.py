from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from typing import Any, Dict, Optional
from uuid import uuid4


app = FastAPI(title="Unified Operations isolated ServiceNow MCP test API")

records: Dict[str, Dict[str, Any]] = {
    "mcp-test-001": {
        "sys_id": "mcp-test-001",
        "number": "INC900215",
        "state": "New",
        "category": "IO Order",
        "priority": "1",
        "assignment_group": "IO Operations",
        "short_description": "SNW100 application instance validation failure",
        "description": "No valid application instance ID was found.",
        "u_read_only": False,
        "work_notes": [],
        "close_code": None,
        "close_notes": None,
    },
    "mcp-test-002": {
        "sys_id": "mcp-test-002",
        "number": "INC900216",
        "state": "In Progress",
        "category": "IO Order",
        "priority": "2",
        "assignment_group": "IO Operations",
        "short_description": "MCP isolated resolution test",
        "description": "Dedicated isolated MCP resolution incident.",
        "u_read_only": False,
        "work_notes": [],
        "close_code": None,
        "close_notes": None,
    },
}


class IncidentUpdate(BaseModel):
    state: Optional[str] = None
    work_notes: Optional[str] = None
    close_code: Optional[str] = None
    close_notes: Optional[str] = None


def result(record: Optional[Dict[str, Any]]) -> JSONResponse:
    if record is None:
        raise HTTPException(status_code=404, detail="Incident not found")
    return JSONResponse({"result": record})


@app.get("/health")
def health():
    return {
        "status": "ok",
        "mode": "isolated",
        "service": "Unified Operations ServiceNow MCP test API",
    }


@app.get("/api/now/table/incident")
def list_incidents(
    sysparm_limit: int = 20,
    sysparm_query: str = "",
):
    limit = max(1, min(int(sysparm_limit), 100))
    return {"result": list(records.values())[:limit]}


@app.get("/api/now/table/incident/{sys_id}")
def get_incident(sys_id: str):
    return result(records.get(sys_id))


@app.patch("/api/now/table/incident/{sys_id}")
def update_incident(sys_id: str, update: IncidentUpdate):
    record = records.get(sys_id)
    if record is None:
        raise HTTPException(status_code=404, detail="Incident not found")

    if update.state is not None:
        record["state"] = update.state

    if update.close_code is not None:
        record["close_code"] = update.close_code

    if update.close_notes is not None:
        record["close_notes"] = update.close_notes

    if update.work_notes is not None:
        note = str(update.work_notes).strip()
        if note:
            record["work_notes"] = list(record.get("work_notes") or [])
            record["work_notes"].append({
                "id": f"note-{uuid4()}",
                "created_on": "2026-12-13",
                "created_by": "IO MCP Agent",
                "text": note,
            })

    return {"result": record}
