PENDING, RUNNING, COMPLETED, SKIPPED, FAILED, PARTIAL = "Pending", "Running", "Completed", "Skipped", "Failed", "Partial"
STATUSES = (PENDING, RUNNING, COMPLETED, SKIPPED, FAILED, PARTIAL)

# id, name, responsibility, uses, icon (Material Symbols name used by the dashboard), stage (column in the picture)
AGENTS = [
    ("ticket_receiver", "Order Receiver Agent", "Receives the failed IO order, validates it and finds the open "
     "ServiceNow incident for its error",
     "Python", "move_to_inbox", 1),
    ("ticket_classifier", "Error Classification Agent", "Classifies the error and decides what must be investigated",
     "Python; LLM only when no SOP code matches", "category", 2),
    ("coordinator", "Investigation Coordinator Agent", "Routes the work to the specialised agents, handles their "
     "failures and combines their results", "Python rules", "hub", 3),
    ("splunk_detective", "Splunk Log Detective Agent", "Finds the failing step, error code, exception, stack trace "
     "and deployed version in Splunk", "Python", "manage_search", 4),
    ("code_investigator", "Source Code Investigator Agent", "Traces the runtime error into the source code at the "
     "deployed commit (GitHub, read only)", "Python + LLM", "code", 4),
    ("sop_agent", "SOP Knowledge Agent", "Retrieves the approved SOP for the error, word for word (never writes "
     "steps)", "Python", "menu_book", 4),
    ("historical_agent", "Historical Incident Agent", "Searches and compares similar past incidents and their "
     "resolutions", "Python + LLM", "history", 4),
    ("ticket_executor", "Task Executor Agent", "Runs an APPROVED runbook action for the failure (e.g. restart "
     "Apache Tomcat): checks before, acts, verifies after", "LLM chooses the runbook; Python runs fixed steps",
     "build", 5),
    ("rca_analyst", "RCA Analyst Agent", "Combines the evidence of all agents and writes the RCA", "LLM",
     "psychology", 6),
    ("rca_validator", "RCA Validator Agent", "Checks every RCA statement against the evidence before it is "
     "published", "Python", "verified", 7),
    ("ticket_updater", "ServiceNow Updater Agent", "Reviews the validated RCA and adds it to the work notes "
     "of the incident for this error (resolves it only after a verified fix)", "LLM + ServiceNow tools", "edit_note", 8),
]
IDS = [a[0] for a in AGENTS]
NAME = {a[0]: a[1] for a in AGENTS}
ROLE = {a[0]: a[2] for a in AGENTS}
USES = {a[0]: a[3] for a in AGENTS}
ICON = {a[0]: a[4] for a in AGENTS}
STAGE = {a[0]: a[5] for a in AGENTS}


# THE SIX PARENT AGENTS (27-Nov): each is a LangGraph subgraph (workflow/graph.py) that runs its specialists above as
# its own nodes - the specialists are unchanged. A parent is Python only (no LLM call): it starts its specialists in
# the right order (in parallel where they can), waits for them and rolls their statuses up into its own status.
# id, name, responsibility, specialists (ids above), icon
PARENTS = [
    ("intake_agent", "Intake Agent", "Receives and validates the failed order and its incident, and classifies the "
     "error", ["ticket_receiver", "ticket_classifier"], "move_to_inbox"),
    ("decision_agent", "Decision Agent", "Python policy at two checkpoints: what to investigate (plan) and, from the "
     "evidence, the RCA mode and whether remediation and the ServiceNow update are allowed", ["coordinator"], "hub"),
    ("investigation_agent", "Investigation Agent", "Collects the evidence: Splunk logs, source code at the deployed "
     "commit, the approved SOP and similar past incidents",
     ["splunk_detective", "code_investigator", "sop_agent", "historical_agent"], "manage_search"),
    ("remediation_agent", "Remediation Agent", "Runs an approved runbook only when the decision policy allows it",
     ["ticket_executor"], "build"),
    ("rca_agent", "RCA Agent", "Writes the RCA and has it checked independently against the evidence",
     ["rca_analyst", "rca_validator"], "psychology"),
    ("servicenow_agent", "ServiceNow & Reporting Agent", "Updates the incident behind its gate; the answer, timeline "
     "and RCA document are saved after it", ["ticket_updater"], "edit_note"),
]
PARENT_IDS = [p[0] for p in PARENTS]
# How the dashboard titles each parent agent (Analysis page: "Order investigation workflow") and lists what it runs
STAGE_TITLE = {"intake_agent": "Intake & Classification", "decision_agent": "Decision & Orchestration",
               "investigation_agent": "Evidence Investigation", "remediation_agent": "Remediation",
               "rca_agent": "RCA & Validation", "servicenow_agent": "ServiceNow & Reporting"}
STAGE_SUB = {"intake_agent": "Order Receiver · Error Classification",
             "decision_agent": "Investigation Coordinator · Policy checkpoints",
             "investigation_agent": "Splunk · Source Code · SOP · Historical Incident",
             "remediation_agent": "Task Executor", "rca_agent": "RCA Analyst · RCA Validator",
             "servicenow_agent": "ServiceNow Updater · RCA reporting"}
CHILDREN = {p[0]: p[3] for p in PARENTS}
PARENT_OF = {a: p[0] for p in PARENTS for a in p[3]}
for _p in PARENTS:                       # parent names / icons resolve like an agent's (timeline lines, chips)
    NAME[_p[0]], ROLE[_p[0]], USES[_p[0]], ICON[_p[0]] = _p[1], _p[2], "Python (parent agent)", _p[4]


def rollup(statuses):
    """A parent's status from its specialists' final statuses (Python rule, the same for every parent):
    all Skipped -> Skipped; a Failed specialist and none produced anything -> Failed; any Failed / Partial ->
    Partial; otherwise Completed."""
    st = [s for s in statuses if s]
    if not st or all(s == SKIPPED for s in st):
        return SKIPPED
    worked = [s for s in st if s in (COMPLETED, PARTIAL)]
    if FAILED in st and not worked:
        return FAILED
    if FAILED in st or PARTIAL in st:
        return PARTIAL
    return COMPLETED


def initial_parents():
    return {p: {"id": p, "name": NAME[p], "role": ROLE[p], "children": list(CHILDREN[p]), "status": PENDING,
                "started": None, "finished": None, "seconds": None, "output": ""} for p in PARENT_IDS}


def short(agent_id):
    """'Splunk Log Detective Agent' -> 'Splunk Log Detective' (for compact lines)."""
    return NAME[agent_id].removesuffix(" Agent")


def initial():
    """Every specialist agent Pending, in workflow order (the record the dashboard shows)."""
    return {a: {"id": a, "name": NAME[a], "role": ROLE[a], "uses": USES[a], "stage": STAGE[a], "status": PENDING,
                "started": None, "finished": None, "seconds": None, "output": "", "detail": []} for a in IDS}
