from langgraph.graph import END, START, StateGraph
from langgraph.types import RetryPolicy

from . import policy
from . import registry as R
from .agents.classifier import TicketClassifier
from .agents.code_investigator import SourceCodeInvestigator
from .agents.coordinator import CoordinatorCollect, CoordinatorPlan
from .agents.historical_agent import HistoricalIncidentAgent
from .agents.rca_analyst import RcaAnalyst
from .agents.rca_validator import RcaValidator
from .agents.receiver import TicketReceiver, find_incident
from .agents.sop_agent import SopKnowledgeAgent
from .agents.splunk_detective import SplunkLogDetective
from .agents.ticket_executor import TicketExecutor
from .agents.ticket_updater import TicketUpdater
from .context import RetryableSourceError, RunContext
from .state import WorkflowState

SOURCE_RETRY = RetryPolicy(max_attempts=2, initial_interval=2.0, backoff_factor=1.0, jitter=False,
                           retry_on=RetryableSourceError)
GATE_CLOSED = "not run – the RCA did not pass validation and no automated action was taken"


def after_receiver(state):
    return "ticket_classifier" if state.get("valid") else "rollup"


def after_intake(state):
    return "decision_plan" if state.get("valid") else END


def after_validator(state):
    """The gate: the ServiceNow Updater runs only if the plan allows it (an incident exists, enabled) AND the RCA is
    PUBLISHABLE (validated) or the Task Executor acted on an approved runbook (its facts must be reported), or the
    Decision Agent found the evidence INSUFFICIENT (27-Nov: the note then lists what was tried and what to collect -
    it states no root cause)."""
    plan = (state.get("plan") or {}).get("ticket_updater") or {}
    acted = bool((state.get("execution") or {}).get("action"))
    insufficient = (state.get("decision") or {}).get("rca_mode") == policy.MODE_INSUFFICIENT
    if plan.get("run") is False or not ((state.get("validation") or {}).get("publishable") or acted or insufficient):
        return "gate_closed"
    return "ticket_updater"


def lookup_incident(state, config):
    """ServiceNow & Reporting Agent, first step: an order that had no incident at the start is looked up again (the
    incident can arrive while the investigation runs). Found -> the update goes to it; still none -> 'No INC Found'.
    The incident is never created."""
    ctx = config["configurable"]["ctx"]
    t, plan = dict(state.get("ticket") or {}), dict(state.get("plan") or {})
    if t.get("incident") or not policy.updater_enabled() or not t.get("order_id"):
        return {}
    import analytics
    try:
        inc, how, note = find_incident(ctx, "ticket_updater", ctx.inv.c["rec"], analytics.incident_summary())
    except Exception as e:                       # noqa: BLE001 - the store is read only; never stop the workflow
        ctx.event("ticket_updater", "route", f"incident lookup failed ({type(e).__name__}) – no ServiceNow update",
                  source="Decision policy")
        return {}
    if note:
        ctx.event("ticket_updater", "decision", note, source="LLM" if note.startswith("AI") else "Python")
    if not inc:
        ctx.event("ticket_updater", "route", f"Looked up again before the update – {policy.no_incident_text(t)}",
                  source="Decision policy")
        return {}
    t.update(incident=inc.get("number"), sys_id=inc.get("sys_id"), short_description=inc.get("short_description"),
             description=inc.get("description"), priority=inc.get("priority"), state=inc.get("state"),
             assignment_group=inc.get("assignment_group"), incidents=[inc.get("number")], found_by=how,
             late_incident=True)
    plan["ticket_updater"] = {"run": "conditional", "why": f"{inc.get('number')} was raised during the investigation "
                                                           f"- update it only if the RCA passes validation or the "
                                                           f"Task Executor acted"}
    with ctx.lock:
        ctx.agents["ticket_updater"].update(status=R.PENDING, finished=None, seconds=None, output="")
    ctx.event("ticket_updater", "route", f"Incident {inc.get('number')} for this error was raised during the "
                                         f"investigation ({how}) – the update goes to it", source="Decision policy")
    ctx.inv.workflow_ticket = t
    return {"ticket": t, "plan": plan}


# ---------------------------------------------------------------- the parent agents' own steps (Python only)
class Begin:
    """First step of a parent agent: marks it Running and records which specialists it runs."""

    def __init__(self, pid):
        self.pid = pid

    def __call__(self, state, config):
        config["configurable"]["ctx"].parent_start(self.pid)
        return {}


class Rollup:
    """Last step of a parent agent (waits for all its specialists): their statuses -> the parent's status, and a
    short summary for the next parent."""

    def __init__(self, pid):
        self.pid = pid

    def __call__(self, state, config):
        ctx = config["configurable"]["ctx"]
        status = ctx.parent_finish(self.pid)
        return {"findings": {self.pid: {"status": status,
                                        "agents": {a: ctx.agents[a]["status"] for a in R.CHILDREN[self.pid]}}}}


def gate_closed(state, config):
    """ServiceNow & Reporting Agent: the gate is closed - the ServiceNow Updater is recorded as not run, with the reason."""
    ctx = config["configurable"]["ctx"]
    if ctx.agents["ticket_updater"]["status"] in (R.PENDING, R.RUNNING):
        ctx.skip("ticket_updater", GATE_CLOSED)
    return {}


def _parent(pid, nodes, edges, conditional=()):
    """One parent agent as a compiled subgraph: begin -> its specialists (edges) -> roll-up."""
    g = StateGraph(WorkflowState)
    g.add_node("begin", Begin(pid))
    for name, node, retry in nodes:
        g.add_node(name, node, retry_policy=retry) if retry else g.add_node(name, node)
    g.add_node("rollup", Rollup(pid))
    g.add_edge(START, "begin")
    for a, b in edges:
        g.add_edge(a, b)
    for a, route, targets in conditional:
        g.add_conditional_edges(a, route, targets)
    g.add_edge("rollup", END)
    return g.compile()


def intake_agent():
    return _parent("intake_agent",
                   [("ticket_receiver", TicketReceiver(), None), ("ticket_classifier", TicketClassifier(), None)],
                   [("begin", "ticket_receiver"), ("ticket_classifier", "rollup")],
                   [("ticket_receiver", after_receiver, ["ticket_classifier", "rollup"])])


def investigation_agent():
    return _parent("investigation_agent",
                   [("splunk_detective", SplunkLogDetective(), SOURCE_RETRY),
                    ("code_investigator", SourceCodeInvestigator(), SOURCE_RETRY),
                    ("sop_agent", SopKnowledgeAgent(), None),
                    ("historical_agent", HistoricalIncidentAgent(), SOURCE_RETRY)],
                   [("begin", "splunk_detective"), ("begin", "sop_agent"),            # in parallel
                    ("splunk_detective", "code_investigator"), ("code_investigator", "historical_agent"),
                    (["historical_agent", "sop_agent"], "rollup")])                   # waits for both branches


def remediation_agent():
    return _parent("remediation_agent", [("ticket_executor", TicketExecutor(), None)],
                   [("begin", "ticket_executor"), ("ticket_executor", "rollup")])


def rca_agent():
    return _parent("rca_agent", [("rca_analyst", RcaAnalyst(), None), ("rca_validator", RcaValidator(), None)],
                   [("begin", "rca_analyst"), ("rca_analyst", "rca_validator"), ("rca_validator", "rollup")])


def servicenow_agent():
    return _parent("servicenow_agent", [("lookup_incident", lookup_incident, None),
                                        ("ticket_updater", TicketUpdater(), None), ("gate_closed", gate_closed, None)],
                   [("begin", "lookup_incident"), ("ticket_updater", "rollup"), ("gate_closed", "rollup")],
                   [("lookup_incident", after_validator, ["ticket_updater", "gate_closed"])])


class DecisionPlan:
    """Decision Agent, checkpoint 1 (after the intake): the plan."""

    def __init__(self):
        self.agent = CoordinatorPlan()

    def __call__(self, state, config):
        ctx = config["configurable"]["ctx"]
        ctx.parent_start("decision_agent")
        update = self.agent(state, config)
        ctx.parent_finish("decision_agent")
        return update


class DecisionEvidence:
    """Decision Agent, checkpoint 2 (after the evidence): combines the specialists' results for the next agents."""

    def __init__(self):
        self.agent = CoordinatorCollect()

    def __call__(self, state, config):
        ctx = config["configurable"]["ctx"]
        update = self.agent(state, config)
        d = update.get("decision") or {}
        with ctx.lock:
            p = ctx.parents["decision_agent"]
            p["output"] = (p["output"] + f" · checkpoint 2: {d.get('mode_text')}").strip(" ·")
        return update


def build():
    g = StateGraph(WorkflowState)
    g.add_node("intake_agent", intake_agent())
    g.add_node("decision_plan", DecisionPlan())
    g.add_node("investigation_agent", investigation_agent())
    g.add_node("decision_evidence", DecisionEvidence())
    g.add_node("remediation_agent", remediation_agent())
    g.add_node("rca_agent", rca_agent())
    g.add_node("servicenow_agent", servicenow_agent())
    g.add_edge(START, "intake_agent")
    g.add_conditional_edges("intake_agent", after_intake, ["decision_plan", END])
    g.add_edge("decision_plan", "investigation_agent")
    g.add_edge("investigation_agent", "decision_evidence")
    g.add_edge("decision_evidence", "remediation_agent")
    g.add_edge("remediation_agent", "rca_agent")
    g.add_edge("rca_agent", "servicenow_agent")
    g.add_edge("servicenow_agent", END)
    return g.compile()


GRAPH = None


def run(inv):
    """Run the workflow for one failed order. -> (ai, fd). Raises like the single agent when the AI server cannot be
    reached before any model call worked (ai_agent then tries again in a few minutes)."""
    global GRAPH
    GRAPH = GRAPH or build()
    ctx = RunContext(inv)
    ctx.event("coordinator", "start", f"Investigation started – {len(R.PARENT_IDS)} agents running "
              f"{len(R.IDS)} specialised agents", source="Workflow")
    final = GRAPH.invoke({"key": inv.c["key"], "status": {}, "findings": {}},
                         config={"configurable": {"ctx": ctx}, "recursion_limit": 40})
    for a, rec in ctx.agents.items():                 # never leave an agent Pending / Running
        if rec["status"] in (R.PENDING, R.RUNNING):
            why = ("not reached – the record is not valid" if not final.get("valid") else
                   GATE_CLOSED if a == "ticket_updater" else "not reached")
            ctx.skip(a, why)
    for p in R.PARENT_IDS:                            # parents not reached (invalid record)
        ctx.parent_skip(p, "not reached – the record is not valid" if not final.get("valid") else "not reached")
    analyst = ctx.agents["rca_analyst"]
    if analyst["status"] in (R.FAILED, R.PARTIAL) and not inv.partial:
        inv.partial = f"the AI could not finish ({analyst['output']})"
        ctx.event("rca_analyst", "partial", f"RCA from the evidence collected, marked partial – {analyst['output']}",
                  source="Python")
    if not final.get("valid"):
        inv.partial = inv.partial or f"the record is not valid ({ctx.agents['ticket_receiver']['output']})"
    val = final.get("validation") or {}
    fd = val.get("fd")
    if fd is None:                                    # the validator did not run (e.g. invalid record)
        import evidence_validator
        fd = evidence_validator.validate({}, inv.ev, inv.case_text())
    inv.workflow = {"plan": final.get("plan"), "classification": final.get("classification"),
                    "ticket": final.get("ticket"), "verdict": val.get("verdict"), "update": final.get("update"),
                    "decision": final.get("decision"),
                    "parents": {p: x["status"] for p, x in ctx.parents.items()}}
    ex = final.get("execution") or None
    fd = dict(fd, hist_incidents=getattr(inv, "hist_incidents", None), execution=_portable_ex(ex),
              snow_update=final.get("update"), verdict=val.get("verdict"),
              decision=dict(final.get("decision") or {}, parents=inv.workflow["parents"]))
    return final.get("rca") or {}, fd


def _portable_ex(ex):
    """The executor's result as saved with the answer (facts only)."""
    if not ex or not ex.get("runbook"):
        return ex
    keep = ("runbook", "title", "reason", "action", "action_ok", "action_at", "verified_up", "already_up",
            "verify_seconds", "verify_checks", "resolve_allowed", "precheck", "verify", "steps", "target")
    return {k: ex.get(k) for k in keep}
