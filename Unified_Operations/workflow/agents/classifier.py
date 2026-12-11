"""
2. ERROR CLASSIFICATION AGENT - what kind of failure is this, and what must be investigated?

Deterministic first: the error message is matched against the approved SOP library (sop_knowledge.match - the same
exact patterns the rest of the project uses): SOP entry -> error code and category. It also counts earlier failed
orders with the same error type (find_similar_failures: a one-off or a pattern?).
The LLM is used ONLY when no SOP pattern matches: it chooses the closest category from the fixed list of SOP
categories (or 'Unknown') and says why - it never invents a category, and it never makes an SOP apply.
"""
import os

import runbooks
import sop_knowledge

from .. import llm
from .. import registry as R
from .base import Agent

APPLICATION = os.getenv("IO_APPLICATION", "Inventory-Orchestration")
CATEGORIES = list(dict.fromkeys(e["category"] for e in sop_knowledge.SOP))
SYSTEM = ("You classify failed IO orders for the IO operations team. Choose the category from the list that fits the "
          "error message best, or 'Unknown' if none fits. Use only the error message. Reply with JSON: category, "
          "reason (one sentence, at most 20 words).")


class TicketClassifier(Agent):
    id = "ticket_classifier"
    doing = "matching the error with the approved SOP library and earlier failures"

    def run(self, state, ctx):
        t = state.get("ticket") or {}
        sop = sop_knowledge.match(t.get("error") or "")
        similar = ctx.tool(self.id, "find_similar_failures")
        c = {"application": APPLICATION, "order_type": t.get("order_type"), "error_code": t.get("error_code"),
             "sop_key": sop["key"] if sop else None, "category": sop["category"] if sop else None,
             "by": "SOP pattern" if sop else None, "recurrence": similar["count"]}
        rbs = runbooks.candidates(t.get("error"), t.get("short_description"), t.get("description"))
        c["runbooks"] = [r["id"] for r in rbs]
        if sop:
            c["error_code"] = c["error_code"] or sop["key"]
        elif rbs:                       # an approved automated runbook covers this error: no LLM needed
            c.update(category="Middleware - " + rbs[0]["when"].split(",")[0], by=f"approved runbook ({rbs[0]['id']})")
        else:
            data, _ = llm.ask(ctx, self.id, "classifying an error that matches no SOP",
                              [{"role": "system", "content": SYSTEM},
                               {"role": "user", "content": f"Categories: {', '.join(CATEGORIES)}, Unknown\n"
                                                           f"Error message: {t.get('error', '')[:400]}"}],
                              {"type": "object", "properties": {"category": {"type": "string",
                                                                             "enum": CATEGORIES + ["Unknown"]},
                                                                "reason": {"type": "string"}},
                               "required": ["category", "reason"]}, 80, None, ["category", "reason"])
            cat = data.get("category") if data.get("category") in CATEGORIES else "Unknown"
            c.update(category=cat, by="AI (no SOP pattern matched)", reason=str(data.get("reason") or "")[:160])
        c["needs"] = (["Splunk logs", "approved SOP", "source code (if the logs show the deployed version)",
                       "historical incidents"] + ([f"approved runbook action ({', '.join(c['runbooks'])})"]
                                                  if c["runbooks"] else [])
                      + (["ServiceNow work notes"] if t.get("incident") else []))
        out = (f"{c['category']} · " + (f"SOP-{c['sop_key']}" if sop else
                                        f"approved runbook {c['runbooks'][0]}" if c["runbooks"] else "no approved SOP")
               + f" · {c['recurrence']} earlier failed order(s) with this error")
        detail = [f"Classified by {c['by']}" + (f": {c['reason']}" if c.get("reason") else ""),
                  f"Application: {c['application']}", "Needs: " + ", ".join(c["needs"])]
        return {"classification": c, "findings": {self.id: {k: c[k] for k in ("category", "sop_key", "by",
                                                                              "runbooks")}},
                "_status": R.COMPLETED, "_output": out, "_detail": detail}
