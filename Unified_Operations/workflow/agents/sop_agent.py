"""
6. SOP KNOWLEDGE AGENT - the approved SOP for this order's error. Python only, on purpose: the SOP steps are copied
word for word from the approved SOP library (sop_knowledge.py), so no step can be invented.

Uses the existing tool search_sop_knowledge (exact pattern match on the order's error message). No match -> 'No
approved SOP' is reported and no troubleshooting or resolution steps are given for the order.
"""
from .. import registry as R
from .base import Agent


class SopKnowledgeAgent(Agent):
    id = "sop_agent"
    doing = "looking up the approved SOP for this error"

    def run(self, state, ctx):
        q = (state.get("classification") or {}).get("error_code") or (state.get("ticket") or {}).get("error")
        res = ctx.tool(self.id, "search_sop_knowledge", q)
        sop = ctx.inv.case.get("sop")
        if not res["ok"]:
            return {"findings": {self.id: {"ok": False}}, "_status": R.FAILED, "_output": res["summary"]}
        if sop:
            out = f"SOP-{sop['key']} ({sop['category']}) – {len(sop['solution'])} approved steps, copied word for word"
            detail = [f"Step {n}: {s}" for n, s in enumerate(sop["solution"], 1)]
        elif (state.get("classification") or {}).get("runbooks"):
            rb = (state.get("classification") or {})["runbooks"][0]
            out, detail = (f"No approved SOP for this error – approved automated runbook {rb} applies (Runbook "
                           f"Executor)"), []
        else:
            out, detail = "No approved SOP for this error – no troubleshooting or resolution steps are given", []
        return {"findings": {self.id: {"sop_key": sop["key"] if sop else None,
                                       "steps": len(sop["solution"]) if sop else 0}},
                "_status": R.COMPLETED, "_output": out, "_detail": detail}
