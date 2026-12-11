"""
The AI agent's TOOLBOX for investigating ONE failed IO order (used by ai_agent.py).

The LLM (llama3.2) only CHOOSES a tool by name. Python runs it here, against data we already have:
    get_order_history         order + status history   operational store (SQLite, filled from Kafka io-orders)
    search_splunk_logs        the order's logs          Splunk (local copy of the logs if Splunk cannot be reached)
    get_servicenow_incidents  incident for the error   operational store (SQLite, filled from Kafka servicenow-incidents)
    search_sop_knowledge      the approved SOP entry    sop_knowledge (exact match only - no SOP, no steps)
    find_similar_failures     earlier failed orders     operational store (same error type)
    get_source_code           the code + configuration  GitHub, read only (code_intelligence.py) - at the deployed commit
    find_historical_cases     earlier investigations    ai_knowledge.db io_cases (historical_io_cases.py) - HISTORY,
                                                        with verification status, never evidence for this order

Rules (enforced here, not by the model):
  - READ ONLY: no tool changes anything anywhere. There is no remediation tool, so the LLM cannot act.
  - Every tool works on the order under investigation only: the model cannot point a tool at other data.
  - Every result line gets an evidence id (E1, E2 ...): the RCA must cite these ids, and Python checks them.
  - Results are cut to the key facts (about 250 tokens; source code about 800), so the whole investigation fits the
    model's 4096 tokens. search_splunk_logs also extracts the stack trace, the earlier warnings, retries and the
    deployed version (error_analyzer.py) - pure parsing, nothing guessed.
  - AppDynamics is NOT a tool: it is kept separate from IO orders (operations decision).
"""
import re
import time
import os

import agent
import analytics
import code_intelligence
import error_analyzer
import historical_io_cases
import sop_knowledge
import splunk_client
from ai_engine import IST

USE_SPLUNK_MCP = (
    os.getenv("USE_SPLUNK_MCP", "false").strip().lower()
    == "true"
)

USE_SOP_MCP = (
    os.getenv("USE_SOP_MCP", "false").lower()
    == "true"
)

RESULT_CHARS = 900          # one tool result as the LLM sees it (~250 tokens)
CHARS = {"search_splunk_logs": 1300, "get_source_code": 3000}     # these two carry more (stack trace, code)

TOOLS = {
    "get_order_history": "Status history of this order (each status change and its message).",
    "search_splunk_logs": "This order's application logs in Splunk: the failing service, error code, exception and "
                          "the warning/error lines.",
    "get_servicenow_incidents": "The open ServiceNow incident for this order's error (same error in its short "
                                "description): priority, state, assignment.",
    "search_sop_knowledge": "The approved SOP entry for this order's error, or that no approved SOP exists (give "
                            "'query' = the error text or code).",
    "find_similar_failures": "Earlier failed orders with the same error type (is this a one-off or a pattern?).",
    "get_source_code": "The application source code and configuration at the deployed version, for the stack-trace "
                       "location found in the Splunk logs (read only, from GitHub). Use it when the logs show an "
                       "exception or a stack trace.",
    "find_historical_cases": "Earlier investigated IO failures with the same technical symptoms and whether an "
                             "engineer confirmed their root cause (history only - not evidence for this order).",
}
LABELS = {"get_order_history": "Order history", "search_splunk_logs": "Splunk logs",
          "get_servicenow_incidents": "ServiceNow incidents", "search_sop_knowledge": "SOP knowledge",
          "find_similar_failures": "Similar failures", "get_source_code": "Source code (GitHub)",
          "find_historical_cases": "Historical cases"}


def _t(t, fmt="%H:%M:%S"):
    return t.astimezone(IST).strftime(fmt) if t else "-"


def _clip(text, n):
    return agent._clip(" ".join(str(text or "").split()), n)


class Evidence:
    """All evidence of ONE investigation. Ids run E1, E2 ... across the tools, in the order they were collected."""

    def __init__(self):
        self.items = {}               # id -> {"id", "tool", "source", "text", "t"}
        self.results = []             # one dict per tool run (see run())

    def add(self, tool, source, text):
        eid = f"E{len(self.items) + 1}"
        self.items[eid] = {"id": eid, "tool": tool, "source": source, "text": text, "t": analytics.now_utc().isoformat()}
        return eid

    def all_text(self):
        return "\n".join(x["text"] for x in self.items.values())


def run(name, case, ev, query=None):
    """Run ONE tool for the order in `case`. Returns the result dict (also kept in ev.results):
        ok, tool, label, source, count, summary (one line for the timeline), ids, text (what the LLM sees),
        facts (fields Python uses to compare evidence between orders), seconds."""
    if name not in TOOLS:
        raise ValueError(f"unknown tool {name}")
    t0 = time.time()
    try:
        res = globals()["_" + name](case, ev, query)
        res["ok"] = True
    except Exception as e:                                   # noqa: BLE001 - a tool must never crash the agent
        res = {"ok": False, "source": "-", "count": 0, "ids": [], "facts": {},
               "summary": f"{LABELS[name]} could not be read ({type(e).__name__})",
               "lines": [f"TOOL FAILED: {type(e).__name__}: {_clip(e, 120)}"]}
    res.update(tool=name, label=LABELS[name], seconds=round(time.time() - t0, 1), query=query or "")
    text, used = [], 0
    for line in res.pop("lines"):
        if used + len(line) > CHARS.get(name, RESULT_CHARS):
            text.append("(more lines cut to keep the prompt small)")
            break
        text.append(line)
        used += len(line) + 1
    res["text"] = "\n".join(text)
    ev.results.append(res)
    return res


# ------------------------------------------------------------------ the tools
def _get_order_history(case, ev, query):
    o = case["order"]
    lines, ids = [], []
    for h in o["history"]:
        text = f"{_t(h['created'], '%d-%b %H:%M:%S')} IST status {h['status']}" + (
            f": {_clip(h.get('message'), 160)}" if h.get("message") else "")
        eid = ev.add("get_order_history", "SQLite (io_orders)", text)
        ids.append(eid)
        lines.append(f"[{eid}] {text}")
    return {"source": "SQLite (operational store)", "count": len(o["history"]), "ids": ids, "lines": lines,
            "facts": {"attempts": len(o["history"])},
            "summary": f"{len(o['history'])} status records: " + " → ".join(h["status"] for h in o["history"])}


def _retrieve_order_logs(order_id):
    """
    Retrieve IO-order logs.

    Default:
        Existing Splunk client.

    When USE_SPLUNK_MCP=true:
        Splunk MCP bridge.

    MCP failures propagate to the existing
    investigation tool error handler.
    """

    if not USE_SPLUNK_MCP:
        return splunk_client.order_logs(order_id)

    from mcp_integration.splunk_bridge import order_logs

    return order_logs(order_id)


def _search_splunk_logs(case, ev, query):
    oid = case["order"]["orderId"]
    logs, src = _retrieve_order_logs(oid)
    live = str(src).startswith("Splunk (")
    source = "Splunk (index=main)" if live else "Splunk not reachable - local copy of the logs"
    fp = splunk_client.failure_point(logs)
    case["logs"], case["log_src"] = logs, src
    lines, ids = [], []
    if fp:
        text = (f"FAILURE POINT {_t(analytics.parse_utc(fp.get('timestamp')))} IST {fp.get('service')} / "
                f"{fp.get('operation')}" + (f" errorCode {fp.get('errorCode')}" if fp.get("errorCode") else "")
                + (f" exception {_clip(fp.get('exception'), 80)}" if fp.get("exception") else "")
                + (f" message: {_clip(fp.get('message'), 160)}" if fp.get("message") else ""))
        eid = ev.add("search_splunk_logs", source, text)
        ids.append(eid)
        lines.append(f"[{eid}] {text}")
    analysis = error_analyzer.analyze(logs)
    case["analysis"] = analysis
    for text in error_analyzer.evidence_lines(analysis, ist=lambda t: _t(analytics.parse_utc(t)) + " IST"):
        eid = ev.add("search_splunk_logs", source, text)
        ids.append(eid)
        lines.append(f"[{eid}] {text}")
    shown = {x.get("timestamp") for x in analysis.get("related") or []}
    for e in [x for x in logs if x.get("level") in ("WARN", "ERROR") and x is not fp
              and x.get("timestamp") not in shown][:4]:
        text = (f"{_t(analytics.parse_utc(e.get('timestamp')))} IST {e.get('level')} {e.get('service')} / "
                f"{e.get('operation')}" + (f" errorCode {e.get('errorCode')}" if e.get("errorCode") else "")
                + (f": {_clip(e.get('message'), 140)}" if e.get("message") else ""))
        eid = ev.add("search_splunk_logs", source, text)
        ids.append(eid)
        lines.append(f"[{eid}] {text}")
    if not logs:
        lines.append("No log lines found for this order.")
    facts = {"failure": f"{fp.get('service')}/{fp.get('operation')}" if fp else None,
             "code": (fp or {}).get("errorCode") or None, "exception": (fp or {}).get("exception") or None,
             "live": live, "location": error_analyzer.short(analysis.get("location")) if analysis.get("has_stack")
             else None}
    return {"source": source, "count": len(logs), "ids": ids, "lines": lines, "facts": facts,
            "summary": (f"{len(logs)} log lines" + (f", failed at {fp.get('service')} / {fp.get('operation')}"
                                                     + (f" ({fp.get('errorCode')})" if fp.get("errorCode") else "")
                                                     if fp else ", no failure line found")
                        + ("" if live else " - local copy, Splunk not reachable"))}


def _get_servicenow_incidents(case, ev, query):
    incs = analytics.incidents_for(case["order"], case["snapshot"]["incidents"])
    case["incidents"] = incs
    lines, ids = [], []
    for i in incs:
        text = (f"{i['number']} priority {i.get('priority')} state {i.get('state')} "
                f"{'assigned to ' + i['assigned_to'] if i.get('assigned_to') else 'unassigned'}"
                + (f" group {i['assignment_group']}" if i.get("assignment_group") else "")
                + (f": {_clip(i.get('short_description'), 120)}" if i.get("short_description") else ""))
        eid = ev.add("get_servicenow_incidents", "SQLite (ServiceNow incidents)", text)
        ids.append(eid)
        lines.append(f"[{eid}] {text}")
    if not incs:                        # not a conclusion: the incident can still arrive (the agent keeps checking)
        lines.append(f"No open ServiceNow incident with this order's error in its short description yet (checked at "
                     f"{_t(analytics.now_utc())} IST - it may still be raised).")
    return {"source": "SQLite (ServiceNow incidents)", "count": len(incs), "ids": ids, "lines": lines, "facts": {},
            "summary": ", ".join(f"{i['number']} ({i.get('priority')}, {i.get('state')})" for i in incs)
            or "no open incident for this error yet"}


def _lookup_approved_sop(error_message):
    """
    Retrieve approved SOP information.

    Default:
        Existing local SOP matching.

    When USE_SOP_MCP=true:
        Custom SOP MCP Server.

    MCP failures are not treated as Not-in-SOP.
    """

    if not USE_SOP_MCP:
        return sop_knowledge.match(error_message)

    from mcp_integration.sop_bridge import match_sop

    return match_sop(error_message)


def _search_sop_knowledge(case, ev, query):
    q = (query or "").strip() or case["order"]["last_error"] or ""
    sop = _lookup_approved_sop(case["order"]["last_error"] or "")      # the SOP entry of THIS order's error (exact)
    other = _lookup_approved_sop(q) if q else None
    lines, ids = [], []
    if other and (not sop or other["key"] != sop["key"]):
        lines.append(f"Note: the query matches SOP-{other['key']}, but this order's error message does not - "
                     f"SOP-{other['key']} does not apply to this order.")
    if sop:
        text = (f"SOP-{sop['key']} ({sop['category']}) matches this error. Documented root cause: "
                f"{_clip(' '.join(sop['root_cause']), 260)} Approved resolution: {len(sop['solution'])} steps.")
        eid = ev.add("search_sop_knowledge", f"SOP-{sop['key']}", text)
        ids.append(eid)
        lines.append(f"[{eid}] {text}")
        case["sop"] = sop
    else:                             # no approved SOP: no other SOP entry or knowledge article is used for it
        text = "No approved SOP found for this error: there are NO approved troubleshooting or resolution steps."
        eid = ev.add("search_sop_knowledge", "SOP library (no match)", text)
        ids.append(eid)
        lines.append(f"[{eid}] {text}")
    found = []
    case["rag"] = found
    return {"source": "SOP / knowledge base (RAG)", "count": (1 if sop else 0) + len(found), "ids": ids,
            "lines": lines, "facts": {"sop": sop["key"] if sop else None},
            "summary": (f"SOP-{sop['key']} matched ({len(sop['solution'])} approved steps)" if sop else
                        "No approved SOP found for this error")}


def _find_similar_failures(case, ev, query):
    o, sig = case["order"], case["sig"]
    same = [x for x in case["snapshot"]["orders"] if x["status"] == "ERROR" and x["orderId"] != o["orderId"]
            and case["signature_of"](x) == sig]
    lines, ids = [], []
    for x in same[:3]:
        text = (f"order {x['orderId'][:8]} failed {_t(x['last_update'], '%d-%b %H:%M')} IST, type {x['orderType']}, "
                f"stack {x['stack']}: {_clip(x['last_error'], 110)}")
        eid = ev.add("find_similar_failures", "SQLite (io_orders)", text)
        ids.append(eid)
        lines.append(f"[{eid}] {text}")
    lines.insert(0, f"{len(same)} earlier failed order(s) with the same error type." if same else
                 "No earlier failed order with this error type: this looks like the first one.")
    return {"source": "SQLite (operational store)", "count": len(same), "ids": ids, "lines": lines, "facts": {},
            "summary": f"{len(same)} earlier failed order(s) with the same error"}


def _analysis(case):
    """The order's technical details from Splunk (read now if search_splunk_logs has not run yet)."""
    if case.get("analysis") is None:
        if case.get("logs") is None:
            case["logs"], case["log_src"] = _retrieve_order_logs(case["order"]["orderId"])
        case["analysis"] = error_analyzer.analyze(case["logs"])
    return case["analysis"]


def _get_source_code(case, ev, query):
    a = _analysis(case)
    res = code_intelligence.investigate(a)
    case["code"] = res
    lines, ids = [], []
    for source, text in code_intelligence.evidence_lines(res):
        eid = ev.add("get_source_code", source, text)
        ids.append(eid)
        lines.append(f"[{eid}] {text}")
    if not a.get("found"):
        lines.insert(0, "No failure line in this order's Splunk logs - nothing to look up in the code.")
    n = len([f for f in res["findings"] if f["kind"] in ("code", "search")])
    return {"source": res.get("source") or "GitHub (not configured)", "count": n, "ids": ids, "lines": lines,
            "facts": {}, "summary": (f"{n} code location(s) at {res['ref_kind']} commit {res['ref'][:7]}"
                                     + (", config" if any(f["kind"] == "config" for f in res["findings"]) else "")
                                     if res.get("ok") else
                                     "code not inspected - " + (res["limitations"] or ["no finding"])[0][:90])}


def _find_historical_cases(case, ev, query):
    a = _analysis(case)
    res = historical_io_cases.find_similar(case["order"]["orderId"], case["sig"], a)
    case["history"] = res
    lines, ids = [], []
    for source, text in historical_io_cases.evidence_lines(res):
        eid = ev.add("find_historical_cases", source, text)
        ids.append(eid)
        lines.append(f"[{eid}] {text}")
    if not res["cases"]:
        lines.append("No earlier investigated case with these technical symptoms (no historical failure).")
    return {"source": "Historical cases (ai_knowledge.db)", "count": res["total"], "ids": ids, "lines": lines,
            "facts": {}, "summary": (f"{res['total']} similar case(s), {res['confirmed']} confirmed by an engineer"
                                     + (" - confirmed root causes DISAGREE" if res["conflict"] else ""))
            if res["cases"] else "no similar historical case"}


# ------------------------------------------------------------------ what Python compares between two orders
CHECK_FIELDS = [("error type", "sig"), ("SOP entry", "sop"), ("failure point", "failure"),
                ("error code", "code"), ("exception", "exception"), ("order type", "order_type")]


def evidence_key(case, ev):
    """The fields that must be the same before a saved AI analysis may be reused for another order."""
    facts = {}
    for r in ev.results:
        if r["ok"]:
            facts.update({k: v for k, v in r["facts"].items() if k in ("sop", "failure", "code", "exception")})
    return {"sig": case["sig"], "sop": facts.get("sop"), "failure": facts.get("failure"), "code": facts.get("code"),
            "exception": facts.get("exception"), "order_type": case["order"]["orderType"]}


def compare(now, saved):
    """-> (same?, [(field label, ok?, now value, saved value)]). A field that cannot be read now never counts as
    the same (no blind reuse). The SOP entry and the exception may both be empty (not in SOP / no exception)."""
    rows, same = [], True
    for label, k in CHECK_FIELDS:
        a, b = now.get(k), saved.get(k)
        must = k in ("sig", "failure", "code", "order_type")
        ok = a == b and (a is not None or not must)
        rows.append((label, ok, a, b))
        same = same and ok
    return same, rows


CHECKABLE = re.compile(r"\b(?:INC\d{4,}|[A-Z]{2,6}\d{2,4}|[0-9a-f]{8}(?:-[0-9a-f]{4}){0,4}|\d+(?:\.\d+)?|"
                       r"[A-Z][A-Za-z]*(?:-[A-Z][A-Za-z]*)+|[A-Z][a-z]+[A-Z][A-Za-z]+|[A-Z]{3,6})\b")


# product names are general words, not facts about this order
GENERAL = {"servicenow", "mongodb", "appdynamics", "sqlite", "splunk", "kafka", "ollama", "powershell", "vmware",
           "vrealize", "ansible", "github", "javascript", "postgresql", "oracle", "linux", "windows",
           # general abbreviations and log words in capitals - not system names
           "sop", "sla", "rca", "api", "csi", "ist", "utc", "json", "http", "https", "url", "llm", "error", "errors",
           "java", "sql", "jdbc", "cmdb", "npe", "vra", "git", "sha", "dns", "vm", "db", "config", "id",
           "warn", "info", "debug", "failed", "new", "the", "and", "not", "for", "ids", "cpu", "ram", "app"}


def checkable(text):
    """IDs, codes, numbers and service names in a sentence: the parts that can be checked against the evidence."""
    return [m for m in CHECKABLE.findall(text or "") if not re.fullmatch(r"\d", m) and m.lower() not in GENERAL]
