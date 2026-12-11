import re

import incident_match

from .. import llm
from .. import registry as R
from .base import Agent

UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)
CODE = re.compile(r"^\s*([A-Z]{2,6}\d{2,4})\s*:")
SYSTEM_FIND = ("You match a failed IO order to the ServiceNow incident the support team raised for its error. Read "
               "the order's error message and the short descriptions of the open incidents. Choose the ONE incident "
               "that describes the same error or the same broken component, or NONE if none clearly does. Do not "
               "choose an incident only because it is about IO orders. Reply with JSON: incident (a number from the "
               "list, or NONE) and reason (one sentence, at most 25 words).")


def pick_incident(incs):
    """The incident to work on: the newest open one, else the newest one."""
    if not incs:
        return None
    key = lambda i: str(i.get("updated") or "")                     # noqa: E731
    open_ = [i for i in incs if i.get("open", True)]
    return sorted(open_ or incs, key=key)[-1]


def find_incident(ctx, agent_id, order, incidents):
    """The open incident for this failed order's error -> (incident or None, how, note for the timeline).
    1. the one found before / the same error text (Python, incident_match.for_order)
    2. otherwise the AI chooses among the open incidents that share words with the error, or NONE
    The incident found is saved, so every page shows the same one. Never raises: no incident is a valid result."""
    oid, error = order["orderId"], order.get("last_error") or ""
    found = incident_match.for_order(order, incidents)
    if found:
        inc = found[0]
        incident_match.save(oid, inc, inc.get("match_how") or incident_match.HOW_TEXT, inc.get("match_reason") or "")
        return inc, inc.get("match_how") or incident_match.HOW_TEXT, ""
    failed_at = incident_match._failed_at(order)
    cands = incident_match.ai_candidates(error, incidents, failed_at)
    if not cands or not error.strip():
        done = incident_match.closed_same(error, incidents, failed_at) if error.strip() else None
        return None, "", (f"no open incident for this error – {done['number']} for the same error is already "
                          f"{done.get('state')} (not updated)" if done else "")
    nums = [i["number"] for i in cands]
    listing = "\n".join(f"- {i['number']}: {(i.get('short_description') or '')[:160]} (state {i.get('state')}, "
                        f"updated {i.get('updated')})" for i in cands)
    try:
        data, _ = llm.ask(ctx, agent_id, "finding the open incident for this error",
                          [{"role": "system", "content": SYSTEM_FIND},
                           {"role": "user", "content": f"ORDER ERROR MESSAGE:\n{error[:400]}\n\nOPEN INCIDENTS:\n"
                                                       f"{listing}"}],
                          {"type": "object", "properties": {"incident": {"type": "string", "enum": nums + ["NONE"]},
                                                            "reason": {"type": "string"}},
                           "required": ["incident", "reason"]}, 90, None, ["incident", "reason"])
    except Exception as e:                       # noqa: BLE001 - finding the incident must never stop the workflow
        return None, "", (f"{len(cands)} open incident(s) share words with the error, but the AI could not choose "
                          f"({type(e).__name__}) - no incident used")
    choice, reason = str(data.get("incident") or "NONE"), str(data.get("reason") or "")[:200]
    inc = next((i for i in cands if i["number"] == choice), None)
    if not inc or not incident_match.is_open(inc) or incident_match.conflict(error, inc):
        # Python accepts only an open incident of the list with no other error code
        return None, "", (f"AI: none of the {len(cands)} open incident(s) with similar words is for this error"
                          + (f" - {reason}" if reason else ""))
    inc = dict(inc, match_how=incident_match.HOW_AI, match_reason=reason)
    incident_match.save(oid, inc, incident_match.HOW_AI, reason)
    return inc, incident_match.HOW_AI, f"AI chose {inc['number']} from {len(cands)} open incident(s) - {reason}"


class TicketReceiver(Agent):
    id = "ticket_receiver"
    doing = "reading the failed IO order and finding the open ServiceNow incident for its error"

    def run(self, state, ctx):
        o = ctx.inv.c["rec"]
        problems = []
        if not UUID.match(o.get("orderId") or ""):
            problems.append("order id is not a valid UUID")
        if o.get("status") != "ERROR":
            problems.append(f"order status is {o.get('status')}, not ERROR")
        if not (o.get("last_error") or "").strip():
            problems.append("the order has no error message")
        hist = ctx.tool(self.id, "get_order_history")
        ctx.tool(self.id, "get_servicenow_incidents")
        inc, how, note = None, "", ""
        if not problems:
            inc, how, note = find_incident(ctx, self.id, o, ctx.inv.case["snapshot"]["incidents"])
            if note:
                ctx.event(self.id, "decision", note, source="LLM" if note.startswith("AI") else "Python")
            if inc and not ctx.inv.case.get("incidents"):          # found by the AI: kept as evidence for the RCA
                with ctx.lock:
                    ctx.inv.ev.add("get_servicenow_incidents", "SQLite (ServiceNow incidents)",
                                         f"{inc['number']} priority {inc.get('priority')} state {inc.get('state')}: "
                                         f"{(inc.get('short_description') or '')[:120]} (found for this order's error "
                                         f"by the AI: {inc.get('match_reason') or '-'})")
                ctx.inv.case["incidents"] = [inc]
        code = CODE.match(o.get("last_error") or "")
        ticket = {"source": "IO order" + (" + ServiceNow incident" if inc else ""),
                  "order_id": o["orderId"], "order_type": o.get("orderType"), "stack": o.get("stack"),
                  "csi_app": o.get("csiAppId"), "error": o.get("last_error") or "",
                  "error_code": code.group(1) if code else None,
                  "incident": inc.get("number") if inc else None, "sys_id": inc.get("sys_id") if inc else None,
                  "short_description": (inc or {}).get("short_description"),
                  "description": (inc or {}).get("description"), "priority": (inc or {}).get("priority"),
                  "state": (inc or {}).get("state"), "assignment_group": (inc or {}).get("assignment_group"),
                  "found_by": how or None,
                  "incidents": [inc["number"]] if inc else []}
        valid = not problems
        if not valid:
            out = "not valid – " + "; ".join(problems)
            status = R.FAILED
        elif inc:
            out = (f"Failed order {o['orderId'][:8]} – incident {inc['number']} found for its error "
                   f"({inc.get('priority')}, {inc.get('state')}). {incident_match.how_text(inc)}")
            status = R.COMPLETED
        else:
            out = (f"Failed order {o['orderId'][:8]} – no incident found for its error. Checked again before the "
                   f"ServiceNow update; an incident is never created.")
            status = R.PARTIAL
        detail = [f"Order history: {hist['summary']}",
                  "Incident: " + (f"{inc['number']} ({inc.get('priority')}, {inc.get('state')}). "
                                  f"{incident_match.how_text(inc)}" if inc else
                                  (note or "no open incident has this order's error in its short description"))]
        return {"ticket": ticket, "valid": valid, "findings": {self.id: {"incident": ticket["incident"],
                                                                         "valid": valid}},
                "_status": status, "_output": out, "_detail": detail}
