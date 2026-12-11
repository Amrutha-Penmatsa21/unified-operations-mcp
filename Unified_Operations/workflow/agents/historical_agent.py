"""
7. HISTORICAL INCIDENT AGENT - finds similar PAST incidents and judges whether they really relate to this order.

Search (Python, never by incident number or order id): all Resolved / Closed incidents from the ServiceNow Table API
(the MOCK API in the POC - every record is labelled mock), scored on the SYMPTOMS:
    same error code (4) · same exception (3) · same application / CI (1) · shared technical terms of the short
    description, description and error message (up to 6)
Only incidents with score >= MIN_SCORE are candidates (at most 3). None -> "No sufficiently relevant historical
incident was identified" (no LLM call).
Compare (ONE LLM call): each candidate's work notes / root cause / resolution against THIS order's current evidence
(Splunk, source code, SOP): Highly / Partially / Not relevant, why it matches, and whether the previous resolution
applies (Yes / No / Not verified).
Cross-check (Python): a number the AI names must be one of the candidates; 'applies: Yes' needs at least one cited
line of CURRENT evidence (history never proves anything about this order) - otherwise it becomes 'Not verified'.
The past incidents become evidence lines of the kind 'history' (find_historical_incidents): the RCA Validator never
lets them verify a statement about this order.
Unconfirmed AI-generated cases (historical_io_cases.py) are NOT used.
"""
import os
import re

from snow_table_client import SnowClient, SnowError, work_notes
from mcp_integration.servicenow_selector import (
    get_servicenow_read_client
)

from mcp_integration.servicenow_bridge import (
    ServiceNowMCPError
)

from .. import llm
from .. import registry as R
from ..context import RetryableSourceError
from .base import Agent

TOOL = "find_historical_incidents"
MIN_SCORE = float(os.getenv("AI_HISTORY_MIN_SCORE", "4"))
MAX_CANDIDATES = 3
def use_llm():
    """AI_HISTORY_LLM=0: Python ranking only (faster - no LLM comparison)."""
    return os.getenv("AI_HISTORY_LLM", "1") == "1"
def answer_tokens():
    """Room for the AI's comparison (27-Nov: 420, was 260 - three candidates did not fit and the answer was cut off
    and asked again, ~3 minutes lost). AI_HISTORY_TOKENS changes it."""
    try:
        return max(120, int(os.getenv("AI_HISTORY_TOKENS", "420")))
    except ValueError:
        return 420


RELEVANCE = ["Highly Relevant", "Partially Relevant", "Not Relevant"]
APPLIES = ["Yes", "No", "Not verified"]
CODE = re.compile(r"\b([A-Z]{2,6}\d{2,4})\b")
EXC = re.compile(r"\b([A-Z][A-Za-z]+(?:Exception|Error))\b")
WORD = re.compile(r"[A-Za-z][A-Za-z_]{3,}")
STOP = set("""order orders failed fail failure error errors with from that this have been were what when which into
please review another name version unable found request requests status order's could cannot about after before
their there they then than also only more most mock incident incidents ticket tickets high moderate critical low
value values check checked new state resolved closed""".split())
SYSTEM = ("You compare PAST ServiceNow incidents with ONE CURRENT failed IO order. Use only the lines given. For each "
          "past incident decide:\n- relevance: 'Highly Relevant' (the same failure mechanism is visible in the CURRENT "
          "evidence), 'Partially Relevant' (same symptom or area, cause different or not proven), 'Not Relevant'\n"
          "- why_match: ONE sentence naming what matches (or differs) in the evidence\n"
          "- applicable: 'Yes' only if the CURRENT evidence supports the previous root cause, 'No' if it contradicts "
          "it, otherwise 'Not verified'\n- current_evidence: ids of CURRENT evidence lines you used (not history)\n"
          "Never treat an old resolution as a fact about this order.")
SCHEMA = {"type": "object", "properties": {"incidents": {"type": "array", "items": {
    "type": "object", "properties": {"number": {"type": "string"}, "relevance": {"type": "string", "enum": RELEVANCE},
                                     "why_match": {"type": "string"}, "applicable": {"type": "string", "enum": APPLIES},
                                     "current_evidence": {"type": "array", "items": {"type": "string"}}},
    "required": ["number", "relevance", "why_match", "applicable", "current_evidence"]}}},
    "required": ["incidents"]}


def _words(text):
    return {w.lower() for w in WORD.findall(text or "") if w.lower() not in STOP and not w.isupper()}


def _symptoms(rec):
    return " ".join(str(rec.get(k) or "") for k in ("short_description", "description", "u_error_message",
                                                     "u_exception"))


def score(current, rec):
    """Similarity on the symptoms -> (score, reasons). Never uses the incident number or the order id."""
    text = _symptoms(rec)
    s, why = 0.0, []
    codes = set(CODE.findall(text)) | ({rec["u_error_code"]} if rec.get("u_error_code") else set())
    if current["code"] and current["code"] in codes:
        s += 4
        why.append(f"same error code {current['code']}")
    exc = {e.rsplit(".", 1)[-1] for e in EXC.findall(text + " " + str(rec.get("u_exception") or ""))}
    same = sorted(current["exceptions"] & exc)
    if same:
        s += 3
        why.append(f"same exception {same[0]}")
    app = str(rec.get("u_application") or rec.get("cmdb_ci") or "")
    if current["application"] and current["application"].lower() in app.lower():
        s += 1
        why.append(f"same application {current['application']}")
    a, b = current["words"], _words(text)
    if a and b:
        shared = a & b
        j = len(shared) / len(a | b)
        s += round(6 * j, 1)
        if shared:
            why.append("shared terms: " + ", ".join(sorted(shared)[:4]))
    return round(s, 1), why


def _clip(text, n):
    text = " ".join(str(text or "").split())
    return text if len(text) <= n else text[:n] + " ..."


class HistoricalIncidentAgent(Agent):
    id = "historical_agent"
    doing = "searching resolved ServiceNow incidents with the same symptoms"

    def keeps_evidence(self, ctx):
        return True

    def current(self, state, ctx):
        t, c = state.get("ticket") or {}, state.get("classification") or {}
        s = (state.get("findings") or {}).get("splunk_detective") or {}
        a = ctx.inv.case.get("analysis") or {}
        text = " ".join(str(x or "") for x in (t.get("short_description"), t.get("error"), s.get("failure"),
                                               s.get("exception")))
        exc = {e.rsplit(".", 1)[-1] for e in EXC.findall(text + " " + str(a.get("root_exception") or "")
                                                          + " " + " ".join(str(x) for x in a.get("exceptions") or []))}
        if s.get("exception"):
            exc.add(s["exception"].rsplit(".", 1)[-1])
        return {"code": c.get("error_code") or s.get("error_code") or t.get("error_code"), "exceptions": exc,
                "application": s.get("application") or c.get("application"), "words": _words(text),
                "incident": t.get("incident"), "order": t.get("order_id")}

    def run(self, state, ctx):
        cur = self.current(state, ctx)
        try:
            past = get_servicenow_read_client().search("stateINResolved,Closed^ORDERBYDESCresolved_at",limit=300)
        except (SnowError, ServiceNowMCPError) as e:
            if ctx.attempts.get(self.id, 0) < 2:
                raise RetryableSourceError(str(e)) from None
            ctx.inv.hist_incidents = {"searched": 0, "items": [], "error": str(e)}
            return {"_status": R.FAILED, "_output": f"{e} – historical incidents not searched",
                    "findings": {self.id: {"error": str(e)}}}
        past = [r for r in past if r.get("number") != cur["incident"]]
        scored = sorted(((score(cur, r), r) for r in past), key=lambda x: -x[0][0])
        cands = [(sc, why, r) for (sc, why), r in scored if sc >= MIN_SCORE][:MAX_CANDIDATES]
        result = {"searched": len(past), "min_score": MIN_SCORE, "items": [],
                  "source": "MOCK ServiceNow Table API (mock data)"}
        ctx.inv.hist_incidents = result
        if not cands:
            ctx.event(self.id, "history", f"{len(past)} resolved incident(s) searched – none similar enough "
                                          f"(score < {MIN_SCORE})", source="ServiceNow (mock)")
            return {"findings": {self.id: {"found": 0}}, "_status": R.COMPLETED,
                    "_output": f"No sufficiently relevant historical incident was identified ({len(past)} resolved "
                               f"incident(s) searched)"}
        ids = {}
        for sc, why, r in cands:
            notes = " / ".join(_clip(n.get("text"), 140) for n in work_notes(r)[-2:])
            text = (f"HISTORY {r['number']} (MOCK ServiceNow incident, {r.get('state')} {r.get('resolved_at') or ''}, "
                    f"{r.get('assignment_group') or '-'}): {_clip(r.get('short_description'), 120)} | previous root "
                    f"cause: {_clip(r.get('u_root_cause'), 180) or 'not recorded'} | previous resolution: "
                    f"{_clip(r.get('close_notes'), 150) or 'not recorded'}" + (f" | work notes: {notes}" if notes else ""))
            with ctx.lock:
                ids[r["number"]] = ctx.inv.ev.add(TOOL, "ServiceNow (MOCK historical incidents)", _clip(text, 700))
        ctx.event(self.id, "history", f"{len(cands)} similar resolved incident(s) found: "
                                      + ", ".join(f"{r['number']} (score {sc})" for sc, _, r in cands),
                  source="ServiceNow (mock)")
        judged, status = self.compare(ctx, cands, ids) if use_llm() else (None, R.COMPLETED)
        for sc, why, r in cands:
            j = (judged or {}).get(r["number"]) or {}
            result["items"].append({
                "number": r["number"], "sys_id": r.get("sys_id"), "mock": True, "score": sc,
                "short_description": r.get("short_description"), "application": r.get("u_application") or
                r.get("cmdb_ci"), "status": r.get("state"), "date": r.get("resolved_at") or r.get("opened_at"),
                "previous_root_cause": r.get("u_root_cause") or "", "previous_resolution": r.get("close_notes") or "",
                "work_notes": [_clip(n.get("text"), 200) for n in work_notes(r)[-3:]],
                "python_match": why, "evidence_id": ids[r["number"]],
                "relevance": j.get("relevance") or "Not verified (no AI comparison)",
                "why_match": j.get("why_match") or "; ".join(why),
                "applicable": j.get("applicable") or "Not verified", "current_evidence": j.get("current_evidence") or []})
        top = result["items"][0]
        return {"findings": {self.id: {"found": len(cands)}}, "_status": status,
                "_output": f"{len(cands)} similar resolved incident(s) of {len(past)} – top {top['number']}: "
                           f"{top['relevance']}, previous resolution applicable: {top['applicable']}",
                "_detail": [f"{x['number']} – {x['relevance']} – applicable: {x['applicable']} – {x['why_match']}"
                            for x in result["items"]]}

    def compare(self, ctx, cands, ids):
        """ONE LLM call; Python checks the answer. -> ({number: judgement}, status)."""
        cur_lines = [f"[{i}] {_clip(x['text'], 220)}" for i, x in ctx.inv.ev.items.items()
                     if x["tool"] in ("search_splunk_logs", "get_source_code", "search_sop_knowledge",
                                      "ticket_executor")]
        body, used = [], 0
        for line in cur_lines:
            if used + len(line) > 1500:
                continue
            body.append(line)
            used += len(line)
        past = [f"[{ids[r['number']]}] {_clip(ctx.inv.ev.items[ids[r['number']]]['text'], 520)}" for _, _, r in cands]
        msgs = [{"role": "system", "content": SYSTEM},
                {"role": "user", "content": "CURRENT ORDER - evidence:\n" + "\n".join(body) +
                 "\n\nPAST INCIDENTS (history, not evidence for this order):\n" + "\n".join(past)}]
        try:
            data, _ = llm.ask(ctx, self.id, "comparing past incidents with this order", msgs, SCHEMA, answer_tokens(),
                              None, ["incidents"])
        except Exception as e:                       # noqa: BLE001 - the search result stays, without the AI judgement
            if type(e).__name__ == "ConnectionError" and not ctx.llm_ok():
                raise
            ctx.event(self.id, "partial", f"AI comparison not available ({type(e).__name__}) – the Python match is "
                                          f"shown, relevance not verified", source="Python")
            return None, R.PARTIAL
        numbers = {r["number"] for _, _, r in cands}
        current_ids = {i for i, x in ctx.inv.ev.items.items() if x["tool"] != TOOL
                       and x["tool"] not in ("find_similar_failures", "find_historical_cases")}
        known = "\n".join(x["text"] for x in ctx.inv.ev.items.values())
        out = {}
        for j in data.get("incidents") or []:
            n = str(j.get("number") or "").strip()
            if n not in numbers:
                ctx.event(self.id, "check", f"AI named {n or 'an incident'} that was not retrieved – ignored",
                          source="Python")
                continue
            cited = [str(x).upper() for x in j.get("current_evidence") or [] if str(x).upper() in current_ids]
            applicable = j.get("applicable") if j.get("applicable") in APPLIES else "Not verified"
            if applicable == "Yes" and not cited:
                applicable = "Not verified"          # history alone never proves anything about this order
            why = str(j.get("why_match") or "")
            if any(tok not in known for tok in CODE.findall(why) + re.findall(r"\bINC\d+\b", why)):
                why = ""                             # names something that is in no evidence line
            out[n] = {"relevance": j.get("relevance") if j.get("relevance") in RELEVANCE else "Not Relevant",
                      "why_match": why, "applicable": applicable, "current_evidence": cited}
        return out, R.COMPLETED
