import os

import runbooks

from . import registry as R

KNOWN, PARTIAL_KNOWN, UNKNOWN = "Known (approved SOP)", "Partially known (approved runbook)", "Unknown error"
MODE_KNOWN, MODE_RUNBOOK, MODE_UNKNOWN, MODE_INSUFFICIENT = "known", "runbook", "unknown", "insufficient"
MODE_TEXT = {MODE_KNOWN: "Known error - approved SOP", MODE_RUNBOOK: "Known error - approved runbook",
             MODE_UNKNOWN: "Unknown error - probable cause to be confirmed (no approved SOP)",
             MODE_INSUFFICIENT: "Insufficient evidence - no root cause can be given yet"}
LOG_TOOLS = ("search_splunk_logs",)
CODE_TOOLS = ("get_source_code",)
# What an engineer should collect when the evidence is insufficient (Scenario D)
COLLECT = ["the application logs of this Order ID (Splunk index=main, or the application's own log files)",
           "the deployed version (appVersion / gitCommit) of the application at the time of the failure",
           "the request payload of the order and the step it failed at"]


def history_enabled():
    return os.getenv("AI_HISTORY_AGENT", "1") == "1"


def executor_enabled():
    return os.getenv("AI_EXECUTOR", "1") == "1"


def updater_enabled():
    return os.getenv("AI_TICKET_UPDATER", "1") == "1"


def label(classification):
    c = classification or {}
    return KNOWN if c.get("sop_key") else PARTIAL_KNOWN if c.get("runbooks") else UNKNOWN


def no_incident_text(ticket):
    oid = (ticket or {}).get("order_id") or ""
    return (f"No INC Found for order {oid[:8]} - no ServiceNow update; an incident is never created (the support "
            f"team raises one with the error in its short description)")


# ------------------------------------------------------------------ checkpoint 1: the plan
def checkpoint1(ticket, classification):
    """-> (plan, rules). plan: agent id -> {"run": True / False / "conditional", "why"} (the same shape as before)."""
    t, c = ticket or {}, classification or {}
    plan = {
        "splunk_detective": {"run": True, "why": "always - logs of the order"},
        "sop_agent": {"run": True, "why": "always - approved SOP for the error"},
        "code_investigator": {"run": "conditional", "why": "if Splunk shows the deployed commit and an exception"},
        "historical_agent": ({"run": True, "why": "similar past incidents (after the Splunk / code evidence)"}
                             if history_enabled() else {"run": False, "why": "switched off (AI_HISTORY_AGENT=0)"}),
        "ticket_executor": (
            {"run": False, "why": "switched off (AI_EXECUTOR=0)"} if not executor_enabled() else
            {"run": False, "why": "no approved automated runbook for this error"} if not c.get("runbooks") else
            {"run": True, "why": f"approved runbook candidate(s): {', '.join(c['runbooks'])} - runs only if the "
                                 f"logs confirm the runbook's symptom (checkpoint 2)"}),
        "ticket_updater": (
            {"run": False, "why": "switched off (AI_TICKET_UPDATER=0)"} if not updater_enabled() else
            {"run": False, "why": no_incident_text(t)} if not t.get("incident") else
            {"run": "conditional", "why": f"update {t['incident']} only if the RCA passes validation or the "
                                          f"Task Executor acted"}),
    }
    lab = label(c)
    rules = [f"Error label: {lab}" + (f" (SOP-{c['sop_key']})" if c.get("sop_key") else
                                      f" ({', '.join(c['runbooks'])})" if c.get("runbooks") else
                                      " - no approved SOP or runbook: investigated with all available evidence")]
    if not t.get("incident"):
        rules.append("No open incident for this error yet: the investigation runs in full; only the ServiceNow "
                     "update is skipped (looked up again before the update)")
    return plan, rules


# ------------------------------------------------------------------ checkpoint 2: from the evidence
def _tools_with_lines(ev):
    out = {}
    for x in ev.items.values():
        out.setdefault(x.get("tool"), []).append(x["text"])
    return out


def symptom(rb, log_lines):
    """Does this order's log confirm the runbook's symptom? A runbook without 'symptom' keeps the old rule (the
    error match is enough). -> (confirmed, why)."""
    words = [w for w in ((rb.get("symptom") or {}).get("log_any") or []) if w]
    if not words:
        return True, "the runbook defines no log symptom - the error match is enough"
    low = "\n".join(log_lines).lower()
    hit = next((w for w in words if w.lower() in low), None)
    if hit:
        return True, f"the order's logs show '{hit}'"
    return False, ("the order's logs do not show " + " / ".join(f"'{w}'" for w in words)
                   + ("" if log_lines else " (no log lines were found)"))


def checkpoint2(state, inv):
    """-> decision dict: label, rca_mode, remediation {allowed, runbook, why}, recommend (runbook ids), rules."""
    c, plan = state.get("classification") or {}, state.get("plan") or {}
    f = state.get("findings") or {}
    lines = _tools_with_lines(inv.ev)
    splunk = f.get("splunk_detective") or {}
    has_logs = bool(splunk.get("ok") and splunk.get("lines"))
    logs = (lines.get(LOG_TOOLS[0]) or []) if has_logs else []
    code_ok = bool((f.get("code_investigator") or {}).get("ok")) or bool(lines.get(CODE_TOOLS[0]))
    sop = bool(c.get("sop_key")) or bool(inv.case.get("sop") or inv.c.get("sop"))
    rules, recommend = [], []
    remediation = {"allowed": False, "runbook": None, "why": ""}
    if (plan.get("ticket_executor") or {}).get("run") is True:
        cands = [rb for rb in (runbooks.get(i) for i in c.get("runbooks") or []) if rb]
        confirmed = [(rb, symptom(rb, logs)) for rb in cands]
        ok = [(rb, why) for rb, (yes, why) in confirmed if yes]
        if ok:
            remediation = {"allowed": True, "runbook": ok[0][0]["id"],
                           "why": f"{', '.join(rb['id'] for rb, _ in ok)} allowed - {ok[0][1]}"}
        else:
            recommend = [rb["id"] for rb in cands]
            why = "; ".join(f"{rb['id']}: {w}" for rb, (_, w) in confirmed) or "runbook not found"
            remediation = {"allowed": False, "runbook": None,
                           "why": f"runbook matched, but its symptom is not confirmed ({why}) - not run; recommended "
                                  f"to an engineer for approval"}
        rules.append(f"Remediation: {remediation['why']}")
    if sop:
        mode = MODE_KNOWN
    elif remediation["allowed"]:
        mode = MODE_RUNBOOK
    elif has_logs or code_ok:
        mode = MODE_UNKNOWN
    else:
        mode = MODE_INSUFFICIENT
    why = {MODE_KNOWN: "an approved SOP exists",
           MODE_RUNBOOK: "no SOP, an approved runbook is allowed to run",
           MODE_UNKNOWN: "no approved SOP and no runbook acting, but evidence exists ("
                         + ", ".join(x for x, y in (("log lines", has_logs), ("source code", code_ok)) if y)
                         + ") - PROBABLE diagnosis with suggested checks",
           MODE_INSUFFICIENT: "no approved SOP or runbook, no log lines and no source code for this order - no RCA "
                              "call; the evidence to collect is listed"}[mode]
    rules.append(f"RCA mode {mode}: {why}")
    tried = []
    if mode == MODE_INSUFFICIENT:
        st = {a: (inv.f.agents or {}).get(a, {}) for a in ("splunk_detective", "code_investigator",
                                                             "historical_agent")}
        tried = [f"{R.short(a)}: {x.get('status', '-')} - {x.get('output') or '-'}" for a, x in st.items()]
    return {"label": label(c), "rca_mode": mode, "mode_text": MODE_TEXT[mode], "remediation": remediation,
            "recommend": recommend, "rules": rules, "tried": tried,
            "collect": COLLECT if mode == MODE_INSUFFICIENT else []}
