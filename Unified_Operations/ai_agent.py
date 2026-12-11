import json
import os
import re
import sys
import threading
import time
import traceback
from datetime import timedelta
from types import SimpleNamespace
from pathlib import Path

import requests

import agent
import analytics
from ai_engine import IST
import event_store
import error_analyzer
import evidence_validator
import historical_io_cases
import investigation_tools as tools
import rag
import rca
import sop_knowledge
import splunk_client

if __name__ == "__main__":        # one module object: workflow/ imports 'ai_agent' while this file runs as a program
    sys.modules.setdefault("ai_agent", sys.modules["__main__"])

sys.path.append(str(Path(__file__).resolve().parent.parent))         # the C:/poc_v2 folder: shared demo log
from demo_log import log as demo_log  # noqa: E402

POLL_SECONDS = int(os.getenv("AI_AGENT_POLL", "10"))
HOURS = int(os.getenv("AI_PREPARE_HOURS", "72"))        # every failed order / open alert of the last 3 days
RETRY_SECONDS = 180                                     # the AI server was not reachable: try again later
MAX_TOOL_CALLS = int(os.getenv("AI_MAX_TOOL_CALLS", "7"))     # 7 tools since the source-code tools (was 5)
MAX_LLM_CALLS = int(os.getenv("AI_MAX_LLM_CALLS", "10"))      # decisions + one reminder + the RCA (was 6)
MAX_MINUTES = float(os.getenv("AI_MAX_MINUTES", "15"))        # was 12
FINAL_TIMEOUT = int(os.getenv("AI_FINAL_TIMEOUT", "300"))   # the RCA call writes the most: its own time limit
DECIDE_TOKENS = 90                                      # a decision: short JSON
RCA_TOKENS = int(os.getenv("AI_RCA_TOKENS", "760"))     # the RCA content (was 560; + location, code, next steps)
MAX_VARIANTS = 5                                        # saved cases per error type
FLOW_VERSION = 5
# Orders that had ALREADY failed when the agent started are prepared like before (the AI's analysis of their error
# type + the order's facts + the RCA document, no new investigation). Orders that fail while the agent runs get the
# new AI investigation (Approach B). AI_LEGACY_OLD_ORDERS=0 -> every order gets the new investigation.
LEGACY_OLD_ORDERS = os.getenv("AI_LEGACY_OLD_ORDERS", "1") != "0"
# NEW orders: every one gets its own AI investigation, one after the other, in the order they failed (a user who
# opens an order in the dashboard moves it to the front). AI_REUSE_KNOWN=1 -> a new order whose evidence is the same
# as a saved case of its error type reuses that AI analysis instead (seconds, no model call).
REUSE_KNOWN = os.getenv("AI_REUSE_KNOWN", "0") == "1"
# The ServiceNow incident of a failed order reaches the dashboard a few seconds AFTER the order's ERROR record. A new
# failed order without an incident waits up to INCIDENT_WAIT seconds (counted from the failure) before the AI starts,
# so the analysis and the RCA document include the incident. An incident raised or changed later still updates the
# answer and the RCA document (refresh_incidents, no model call). AI_INCIDENT_WAIT=0 -> no waiting.
INCIDENT_WAIT = int(os.getenv("AI_INCIDENT_WAIT", "120"))
# An error WITHOUT an approved SOP, but with source code read: 1 = the AI writes a code-level diagnosis and what to
# investigate next (labelled, never fixes); 0 = as before 16-Nov: no AI text at all for an error without an SOP.
CODE_DIAGNOSIS_NO_SOP = os.getenv("AI_CODE_DIAGNOSIS_NO_SOP", "1") != "0"
# The investigation of a NEW failed order: 'multi' = the multi-agent workflow (LangGraph, workflow/), 'classic' = the
# single agent (Investigation.run_loop). Read at each investigation, so a restart is enough to switch.
WORKFLOW_DEFAULT = "multi"
ANSWER_FORMAT = 2       # 2 = SOP status by code (approved SOP word for word / 'No approved SOP'), AI text labelled
AGENT_START = None                                      # set in main(): when this agent started

ALERT_SCHEMA = {"type": "object", "properties": {
    "meaning": {"type": "string"}, "likely_causes": {"type": "array", "items": {"type": "string"}},
    "check_first": {"type": "array", "items": {"type": "string"}},
    "actions": {"type": "array", "items": {"type": "string"}}, "impact": {"type": "string"}},
    "required": ["meaning", "likely_causes", "check_first", "actions", "impact"]}
SYSTEM = ("You are a senior IT operations engineer. Use ONLY the facts given. Write general guidance for this TYPE of "
          "problem: never mention order IDs, incident numbers, times, counts or names that are not in the facts. "
          "Short, precise sentences.")


def say(text):
    demo_log("AI agent", text)


def _age(text):
    t = analytics.parse_utc(text) if text else None
    return (analytics.now_utc() - t).total_seconds() if t else 10 ** 9


def _ist(t, fmt="%d-%b %H:%M:%S"):
    return t.astimezone(IST).strftime(fmt) if t else "-"


def _now():
    return analytics.now_utc().isoformat()


def _span(sec):
    sec = max(0, int(sec))
    return (f"{sec} s" if sec < 120 else f"{sec // 60} min" if sec < 7200 else
            f"{sec // 3600} h {sec % 3600 // 60} min" if sec < 172800 else f"{sec // 86400} days")


def _clip(text, n):
    return agent._clip(" ".join(str(text or "").split()), n)


# ------------------------------------------------------------------ the questions (also shown in the pop-up)
def order_question(o):
    return f"Why did order {o['orderId'][:8]} fail and how do I fix it?"


def alert_question(a):
    return (f"Explain the AppDynamics alert on {a['tier']} ({a['health_rule'] or a['kind']}): what does it mean, "
            f"what is the likely cause, and what should I do?")


def pop_step(text):
    """How an AI step is worded in the pop-up (no model names)."""
    text = str(text)
    if text == "Writing the answer" or text.lower().startswith("generating evidence"):
        return "Generating the evidence-based diagnosis and resolution steps"
    if text.startswith("Deciding what to check next"):
        return "Deciding which data to check next"
    if " on the Ollama server is writing the summary" in text:
        return "Generating the RCA summary, impact and preventive actions from these facts"
    return text.replace(f"Model {agent.MODEL} ", "The AI ").replace(f"{agent.MODEL} ", "the AI ")


# ------------------------------------------------------------------ error TYPES
_IDS = re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b|\b[0-9a-f]{8,}\b|\d+", re.I)


def order_signature(o):
    sop = sop_knowledge.match(o["last_error"] or "")
    if sop:
        return f"order|SOP-{sop['key']}", sop
    text = " ".join(_IDS.sub("#", (o["last_error"] or "").lower()).split())[:140]
    return f"order|NOSOP|{text}", None


def alert_signature(a):
    return f"alert|{a['health_rule'] or a['kind']}"


def _fp_order(o):
    return f"{o['history'][-1]['id']}|{o['status']}" if o["history"] else o["status"]


def _fp_alert(a):
    last = a["events"][-1]["event_id"] if a.get("events") else ""
    return f"{a['state']}|{a['severity']}|{last}"


def _type_label(c):
    return (f"SOP-{c['sop']['key']} {c['sop']['category']}" if c["sop"] else
            f"Not in SOP: {_clip(c['rec']['last_error'], 60)}")


# ------------------------------------------------------------------ AppDynamics alerts (unchanged: one call per rule)
def _ask(task, schema, num_predict=650):
    """ONE model call, answer as JSON (Ollama structured output)."""
    r = requests.post(f"{agent.OLLAMA_URL}/api/chat", timeout=agent.TIMEOUT, json={
        "model": agent.MODEL, "stream": False, "keep_alive": agent.KEEP_ALIVE, "format": schema,
        "messages": [{"role": "system", "content": SYSTEM}, {"role": "user", "content": task}],
        "options": {"temperature": 0.1, "num_predict": num_predict, "num_ctx": agent.NUM_CTX}})
    r.raise_for_status()
    return json.loads(r.json().get("message", {}).get("content") or "{}")


def learn_alert_type(rule, example):
    """What this AppDynamics health rule means, likely causes, checks and actions (one model call)."""
    found = rag.search(f"{rule} {example.get('summary', '')}", k=3)
    kb = "\n\n".join(f"[{c['id']}] {c['title']}\n{c['text'][:900]}" for _, c in found) or "none"
    task = ("Return JSON for this AppDynamics health-rule alert type: meaning - 2 sentences, what the alert means for "
            "the service; likely_causes - 2 or 3 points; check_first - 2 or 3 short checks; actions - 2 or 3 "
            "recommended actions; impact - 1 sentence on the impact on the service. AppDynamics is separate from IO "
            "orders and ServiceNow: do not mention orders or incidents.\n\nFACTS:\n"
            f"Health rule: {rule}\nAlert type: {example.get('kind')}\nExample: {example.get('summary', '')}\n"
            f"RUNBOOK / VENDOR KNOWLEDGE:\n{kb}")
    data = _ask(task, ALERT_SCHEMA)
    data["sources"] = rag.sources(found)
    return data


def _bullets(items):
    return "\n".join(f"- {x}" for x in items if x)


def alert_answer(a, k):
    d = k["data"]
    head = [f"**AppDynamics alert {a['alert_id']}** · {a['severity']} · {a['tier']} ({a['application']})"
            f" · open since {_ist(a['first_seen'])} IST",
            f"**Health rule:** {a['health_rule'] or a['kind']}" + (f" · node {a['node']}" if a.get("node") else ""),
            f"**Latest event:** {agent._clip(a.get('summary') or '', 220)}"]
    out = ["  \n".join(head), "", "#### What it means", d.get("meaning", ""), "", "**Likely causes**",
           _bullets(d.get("likely_causes") or []), "", "**What to check first**", _bullets(d.get("check_first") or []),
           "", "#### Recommended actions", "\n".join(f"{n}. {x}" for n, x in enumerate(d.get("actions") or [], 1))]
    if d.get("impact"):
        out += ["", f"**Impact:** {d['impact']}"]
    return "\n".join(out)


def prepare_alert(c, s, r=None):
    rec, k, t0 = c["rec"], event_store.know_get(c["sig"]), time.time()
    steps = [(_now(), f"Read AppDynamics alert {rec['alert_id']} from the operational store (filled from Kafka "
                      f"topic appdynamics-alerts): {rec['lifecycle']}"),
             (_now(), f"Used the AI's diagnosis of this health rule (learned "
                      f"{_ist(analytics.parse_utc(k['learned_at']))} IST)")]
    event_store.know_used(c["sig"])
    event_store.ai_save(c["key"], kind="alert", question=c["question"], status="done", requested=0,
                        fingerprint=c["fp"], started_at=event_store._now_text(), finished_at=event_store._now_text(),
                        seconds=round(time.time() - t0, 1), steps=steps, answer=alert_answer(rec, k),
                        sources=k["data"].get("sources") or [], error="",
                        meta={"steps": len(steps), "signature": c["sig"], "learned": k["learned_at"]})
    say(f"Ready: alert {rec['alert_id']} ({c['sig'].split('|')[1]})")


def _learn_alert(c):
    rec, t0 = c["rec"], time.time()
    say(f"Learning a new AppDynamics health rule with the AI: {c['sig'].split('|', 1)[1][:80]} (one model call)")
    data = learn_alert_type(rec["health_rule"] or rec["kind"], rec)
    secs = round(time.time() - t0, 1)
    event_store.know_put(c["sig"], "alert", rec["health_rule"] or rec["kind"], data, secs)
    say(f"Learned {rec['health_rule'] or rec['kind']} in {secs} s")


# ------------------------------------------------------------------ OLD orders: prepared like before (no investigation)
ORDER_SCHEMA = {"type": "object", "properties": {
    "what_happened": {"type": "string"}, "why": {"type": "array", "items": {"type": "string"}},
    "check_first": {"type": "array", "items": {"type": "string"}}, "cause": {"type": "string"},
    "impact": {"type": "string"}, "preventive_actions": {"type": "array", "items": {"type": "string"}},
    "root_cause": {"type": "array", "items": {"type": "string"}}},
    "required": ["what_happened", "why", "check_first", "cause", "impact", "preventive_actions"]}
NARRATIVE = ("what_happened", "why", "check_first", "cause", "impact", "preventive_actions", "root_cause")


def is_legacy(c):
    """An order that had already failed when the agent started (not asked 'again' by a user)."""
    if not LEGACY_OLD_ORDERS or c["kind"] != "order" or AGENT_START is None:
        return False
    o = c["rec"]
    failed_at = next((h["created"] for h in o["history"] if h["status"] == "ERROR"), o["last_update"])
    return bool(failed_at and failed_at < AGENT_START)


def learn_order_type(sop, example_error, logs):
    """What this order error TYPE means, why it happens, what to check, impact and prevention (one model call)."""
    import ai_engine
    fp = splunk_client.failure_point(logs) if logs else None
    facts = (f"IO ORDER ERROR TYPE: {sop['category'] + ' (SOP-' + sop['key'] + ')' if sop else 'NOT IN THE SOP'}\n"
             f"Example error message: {example_error}\n"
             + (f"Failure point in the order logs: {fp.get('service')}/{fp.get('operation')} {fp.get('errorCode', '')} "
                f"{fp.get('exception', '')}\n" if fp else ""))
    if sop:
        facts += ("SOP root cause:\n" + "\n".join(f"- {x}" for x in sop["root_cause"]) +
                  "\nSOP resolution steps:\n" + "\n".join(f"{n}. {x}" for n, x in enumerate(sop["solution"], 1)))
    else:
        facts += "Log evidence of an order with this error:\n" + ai_engine.select_evidence(logs or [], 12)
    task = ("Return JSON for this IO order error type: what_happened - 2 sentences, in general terms, what goes wrong "
            "in the order; why - 2 or 3 short points why it happens (from the SOP root cause / log evidence); "
            "check_first - 2 or 3 short checks an engineer should do first; cause - 1 sentence why such an order "
            "fails; impact - 1 sentence on the business and user impact; preventive_actions - 2 or 3 short actions "
            "that stop this error from happening again (not the fix steps)"
            + ("." if sop else "; root_cause - 2 or 3 sentences, the most probable root cause from the log evidence.")
            + "\n\nFACTS:\n" + facts)
    return _ask(task, ORDER_SCHEMA)


def narrative(c):
    """The AI's analysis of this error TYPE, for an old order: as learned before, or - if this type was since
    investigated by the new agent - taken from that investigation (only general sentences: a sentence that names an
    ID, number or code that is not in this order's error / SOP is left out). None = not learned yet."""
    k = event_store.know_get(c["sig"])
    d = (k or {}).get("data") or {}
    if d.get("what_happened") or d.get("cause"):
        return {x: d.get(x) for x in NARRATIVE}, k["learned_at"]
    vs = d.get("variants") or []
    if not vs:
        return None, None
    v, sop = vs[0]["content"], c["sop"]
    known = (c["rec"]["last_error"] + " " + " ".join((sop or {}).get("root_cause") or [])).lower()

    def ok(text):
        return bool(text) and all(t.lower() in known for t in tools.checkable(text))
    rc = (v.get("root_cause") or {}).get("text") or ""
    data = {"what_happened": v.get("summary") if ok(v.get("summary")) else "",
            "why": [rc] if ok(rc) else [], "check_first": [x for x in v.get("recommendations") or [] if ok(x)],
            "cause": rc if ok(rc) else "", "impact": v.get("impact") if ok(v.get("impact")) else "",
            "preventive_actions": [x for x in v.get("preventive_actions") or [] if ok(x)],
            "root_cause": [rc] if ok(rc) and not sop else []}
    return data, vs[0]["learned_at"]


snow_line = agent.snow_line            # the ServiceNow line: one function for the agent, the assistant and the pop-up
SNOW_LINE = re.compile(r"^\*\*ServiceNow:\*\* [^\n]*?(?= *$)", re.M)


def saved_snow_line(answer):
    """The ServiceNow line inside a saved answer (None if the answer has none)."""
    m = SNOW_LINE.search(answer or "")
    return m.group(0) if m else None


def snow_key(line):
    """The incident facts in a ServiceNow line (number, priority, state, assignee) - not its wording."""
    return tuple(re.findall(r"INC\d+ \([^)]*\)", line or ""))


NO_INCIDENT_CLAIM = re.compile(r"\b(no|without (?:an?|any)?)\s*(?:servicenow\s+)?incidents?\b(?!\s+linked to this order yet)"
                               r"|\bincidents? (?:has|have|was|were) not been (?:raised|created)", re.I)


def drop_no_incident_claims(fd, incs):
    """An AI statement that no incident exists is wrong once one exists: removed (the incident arrived later)."""
    if not incs:
        return fd
    fd = dict(fd, removed=list(fd.get("removed") or []))
    why = "says no incident exists - the ServiceNow incident was raised after the AI wrote it"

    def bad(t):
        return bool(t and NO_INCIDENT_CLAIM.search(t))
    for k in ("summary", "impact"):
        if bad(fd.get(k)):
            fd["removed"].append((fd[k], why))
            fd[k] = None
    for k in ("recommendations", "preventive"):
        fd[k] = [x for x in fd.get(k) or [] if not (bad(x) and fd["removed"].append((x, why)) is None)]
    for k in ("confirmed", "unconfirmed"):
        fd[k] = [x for x in fd.get(k) or [] if not (bad(x.get("text")) and fd["removed"].append((x["text"], why)) is None)]
    if fd.get("root_cause") and bad(fd["root_cause"].get("text")):
        fd["removed"].append((fd["root_cause"]["text"], why))
        fd["root_cause"] = None
    return fd


def sop_or_no_sop(sop, logs):
    """The SOP part of an order answer, by code: the approved entry word for word, or 'No approved SOP'."""
    return agent.sop_markdown(sop) if sop else agent.no_sop_markdown(logs)


def legacy_answer(o, d, sop, logs, incs):
    fp = splunk_client.failure_point(logs)
    failed_at = next((h["created"] for h in o["history"] if h["status"] == "ERROR"), o["last_update"])
    head = [f"**IO order {o['orderId'][:8]} failed** · {_ist(failed_at)} IST · {o['orderType']} · stack {o['stack']}"]
    if fp:
        head.append(f"**Failure point (Splunk):** {fp.get('service')} / {fp.get('operation')}"
                    + (f" · {fp.get('errorCode')}" if fp.get("errorCode") else "")
                    + (f" · `{fp.get('exception')}`" if fp.get("exception") else ""))
    head.append(snow_line(incs))
    head.append(f"**Error:** {o['last_error']}")
    out = ["  \n".join(head), "", sop_or_no_sop(sop, logs)]
    if not sop:                 # no approved SOP: nothing written by the AI (no steps, fixes or guessed root cause)
        return "\n".join(out)
    ai = []
    if d.get("what_happened"):
        ai += [d["what_happened"]]
    if d.get("why") or d.get("root_cause"):
        ai += ["", "**Why it happens**", _bullets(d.get("why") or d.get("root_cause") or [])]
    if d.get("check_first"):
        ai += ["", "**AI suggestions (not in the SOP - need approval)**", _bullets(d["check_first"])]
    if d.get("impact"):
        ai += ["", f"**Impact:** {d['impact']}"]
    if d.get("preventive_actions"):
        ai += ["", "**Preventive actions**", _bullets(d["preventive_actions"])]
    out += ["", f"#### {agent.AI_OBS_TITLE}"] + (ai or ["No additional observations."])
    return "\n".join(out)


def prepare_legacy(c, s, r, d, learned_at):
    """An old order, prepared like before: the AI's analysis of its error type + its own facts + the RCA. No model."""
    o, sop, t0 = c["rec"], c["sop"], time.time()
    logs, src = splunk_client.order_logs(o["orderId"])
    live = str(src).startswith("Splunk (")
    fp = splunk_client.failure_point(logs)
    incs = analytics.incidents_for(o, s["incidents"])
    steps = [(_now(), f"Read IO order {o['orderId'][:8]} from the operational store (from Kafka io-orders): "
                      + " → ".join(h["status"] for h in o["history"])),
             (_now(), (f"Searched Splunk: {len(logs)} log lines" if live else
                       f"Splunk not reachable - read {len(logs)} log lines from the local copy")
              + (f", failure at {fp.get('service')} / {fp.get('operation')} {fp.get('errorCode', '')}" if fp else "")),
             (_now(), "Read the ServiceNow incident(s) of the order: "
                      + (", ".join(f"{i['number']} ({i['priority']}, {i['state']})" for i in incs) or "none")),
             (_now(), f"SOP lookup: SOP-{sop['key']} ({sop['category']})" if sop else "SOP lookup: not in SOP"),
             (_now(), f"Used the AI's analysis of this error type (learned "
                      f"{_ist(analytics.parse_utc(learned_at)) if learned_at else '-'} IST) - no new AI call" if sop else
              "No approved SOP for this error - no AI root cause, steps or fixes; the observed log evidence is shown")]
    answer = legacy_answer(o, d, sop, logs, incs)
    doc = rca.build(o, s, lambda oid_: (logs, src) if oid_ == o["orderId"] else splunk_client.order_logs(oid_),
                    progress=None, narrative=d)
    pdf, err = _pdf(doc)
    steps.append((_now(), f"Generated the RCA document {doc['id']}" + ("" if pdf else f" - {err}")))
    sources = ([{"id": f"SOP-{sop['key']}", "title": sop["category"], "kind": "sop", "score": 1.0, "url": ""}]
               if sop else [])
    event_store.know_used(c["sig"])
    event_store.ai_save(c["key"], kind="order", question=c["question"], status="done", requested=0,
                        fingerprint=c["fp"], started_at=event_store._now_text(), finished_at=event_store._now_text(),
                        seconds=round(time.time() - t0, 1), steps=steps, answer=answer, sources=sources, error="",
                        meta={"steps": len(steps), "signature": c["sig"], "mode": "legacy", "learned": learned_at,
                              "fmt": ANSWER_FORMAT},
                        rca_id=doc["id"], rca_md=rca.to_markdown(doc), rca_pdf=pdf, rca_error=err)
    say(f"Ready: old order {o['orderId'][:8]} ({c['sig'].split('|')[1]}) prepared like before in "
        f"{time.time() - t0:.1f} s")


def _learn_legacy(c):
    """An old order whose error type the AI has not analysed yet: one model call, as before."""
    rec, t0 = c["rec"], time.time()
    say(f"Learning an error type for old orders with the AI: {c['sig'].split('|', 1)[1][:80]} (one model call)")
    logs, _src = splunk_client.order_logs(rec["orderId"])
    data = learn_order_type(c["sop"], rec["last_error"], logs)
    if not (data.get("what_happened") or data.get("cause")):
        raise ValueError("the AI answer was empty")
    secs = round(time.time() - t0, 1)
    k = event_store.know_get(c["sig"])
    old = (k or {}).get("data") or {}
    event_store.know_put(c["sig"], "order", _type_label(c), dict(old, **{x: data.get(x) for x in NARRATIVE}), secs)
    say(f"Learned {_type_label(c)} in {secs} s")


# ------------------------------------------------------------------ talking to the model: never a half answer
class AnswerCut(Exception):
    """The model stopped at its answer-length limit: the answer is incomplete and is never used."""


class BadAnswer(Exception):
    """The answer is not complete JSON with every required field."""


class OutOfRoom(Exception):
    """Prompt + answer would not fit the model's context (Ollama would silently drop the start of the prompt)."""


class OutOfBudget(Exception):
    """The investigation used all of its model calls."""


def _tokens(messages):
    return int(sum(len(m["content"]) for m in messages) / agent.CHARS_PER_TOKEN) + 6 * len(messages)


def _room(messages):
    return agent.NUM_CTX - _tokens(messages) - 48


def _call(messages, schema, num_predict, timeout, required):
    """ONE model call. Returns (data, info). Raises AnswerCut / BadAnswer / OutOfRoom / requests errors."""
    if _room(messages) < num_predict:
        raise OutOfRoom(f"prompt {_tokens(messages)} tokens + answer {num_predict} > {agent.NUM_CTX}")
    t0 = time.time()
    r = requests.post(f"{agent.OLLAMA_URL}/api/chat", timeout=timeout, json={
        "model": agent.MODEL, "stream": False, "keep_alive": agent.KEEP_ALIVE, "format": schema, "messages": messages,
        "options": {"temperature": 0.1, "num_predict": num_predict, "num_ctx": agent.NUM_CTX}})
    r.raise_for_status()
    j = r.json()
    info = {"seconds": round(time.time() - t0, 1), "prompt_tokens": j.get("prompt_eval_count"),
            "answer_tokens": j.get("eval_count"), "load_seconds": round((j.get("load_duration") or 0) / 1e9, 1),
            "done_reason": j.get("done_reason") or "stop", "num_predict": num_predict}
    if info["done_reason"] == "length":
        raise AnswerCut(info)
    try:
        data = json.loads((j.get("message") or {}).get("content") or "")
    except ValueError:
        raise BadAnswer(info) from None
    if not isinstance(data, dict) or any(k not in data for k in required):
        raise BadAnswer(info)
    return data, info


# ------------------------------------------------------------------ the record of what really happened
class Flow:
    """The investigation timeline: every event is written when it HAPPENS, by the code that did it."""

    def __init__(self, prev=None):
        prev = prev or {}
        self.detected = prev.get("detected") or _now()
        self.trigger = prev.get("trigger")
        self.events, self.llm, self.sources = [], [], {}
        self.agents = None                  # multi-agent workflow: status of every agent (workflow/context.py)
        self.parents = None                 # multi-agent workflow: the 6 parent agents (27-Nov)

    def add(self, kind, short, text=None, t=None, source="", agent=None):
        self.events.append({"t": t or _now(), "kind": kind, "agent": agent or kind, "short": short,
                            "text": text or short, "source": source})

    def to_dict(self, state):
        d = {"state": state, "detected": self.detected, "trigger": self.trigger,
             "finished": _now() if state in ("done", "error") else None, "events": self.events, "llm": self.llm,
             "sources": list(self.sources.values()), "v": FLOW_VERSION, "plan": ""}
        if self.agents:
            d.update(workflow="multi", agents=[{k: v for k, v in a.items() if k != "t0"}
                                               for a in self.agents.values()])
            if self.parents:
                d["parents"] = [{k: v for k, v in p.items() if k != "t0"} for p in self.parents.values()]
        return d


def _steps(f):
    return [(e["t"], e["text"]) for e in f.events]


DECIDE_SYSTEM = (
    "You are the AI agent of the IO operations team. You investigate ONE failed IO order. You decide which evidence "
    "to collect, one tool at a time. TOOLS (read only, they run for this order):\n"
    + "\n".join(f"- {n}: {d}" for n, d in tools.TOOLS.items())
    + "\nRULES: pick the tool that answers what you still need to know; choose 'finish' as soon as the evidence "
    "explains the failure; never pick a tool you already used; use only facts from the tool results; when the Splunk result shows a STACK "
    "TRACE, get_source_code reads the code at the deployed version. Reply ONLY with "
    "JSON: action, query (only for search_sop_knowledge: the error text or code), reason (one short sentence, at most "
    "15 words).")

RCA_TASK = (
    "Evidence collection has ended. Write the RCA for this order as JSON, using ONLY the evidence lines above and "
    "citing their ids (E1, E2 ...):\n"
    "- summary: 2 sentences, what failed and why\n"
    "- observations: up to 4 facts the evidence shows, each with the ids of the evidence lines that show it\n"
    "- where: where it failed - service, class, method, file and line as the evidence shows them - with ids\n"
    "- code_explanation: what the source code there does and how it explains the runtime error, with ids (empty "
    "text if no CODE lines were collected)\n"
    "- root_cause: the most probable root cause in 1-2 sentences, with the ids it is based on\n"
    "- unverified: up to 3 things the evidence does NOT prove yet\n"
    "- next_steps: up to 3 things an engineer should check next\n"
    "- impact: 1 sentence on the business and user impact\n"
    "{fixes}"
    "Never invent IDs, numbers, names, file names, line numbers, configuration values or times. HISTORY lines are "
    "earlier cases, not evidence for this order: never base the root cause on them alone. If the evidence does not "
    "show something, put it in unverified.")
FIXES_SOP = ("- recommendations: up to 3 next actions for engineers (the approved SOP steps are added separately; do not "
             "repeat them)\n- preventive_actions: up to 3 actions that stop this error from happening again\n")
FIXES_NO_SOP = ("- recommendations and preventive_actions: empty lists - there is NO approved SOP for this error, so no "
                "fixes are given (next_steps say what to investigate)\n")

_STMT = {"type": "object", "properties": {"text": {"type": "string"},
                                          "evidence": {"type": "array", "items": {"type": "string"}}},
         "required": ["text", "evidence"]}
RCA_SCHEMA = {"type": "object", "properties": {
    "summary": {"type": "string"}, "observations": {"type": "array", "items": _STMT}, "root_cause": _STMT,
    "impact": {"type": "string"}, "recommendations": {"type": "array", "items": {"type": "string"}},
    "preventive_actions": {"type": "array", "items": {"type": "string"}}, "where": _STMT, "code_explanation": _STMT,
    "unverified": {"type": "array", "items": {"type": "string"}},
    "next_steps": {"type": "array", "items": {"type": "string"}}},
    "required": ["summary", "observations", "root_cause", "impact", "recommendations", "preventive_actions"]}
RCA_REQUIRED = RCA_SCHEMA["required"]


def decide_schema(options):
    return {"type": "object", "properties": {"action": {"type": "string", "enum": options},
                                             "query": {"type": "string"}, "reason": {"type": "string"}},
            "required": ["action", "reason"]}


def purpose_ing(purpose):
    return {"decide the next step": "deciding which evidence it needs next",
            "write the RCA": "writing the RCA content from the evidence"}.get(purpose, purpose)


class Investigation:
    """ONE failed order: its case file, its evidence, its timeline and its use of the model."""

    def __init__(self, c, s, r):
        self.c, self.s, self.r = c, s, r
        o = c["rec"]
        self.case = {"order": o, "sig": c["sig"], "snapshot": s, "signature_of": lambda x: order_signature(x)[0],
                     "logs": None, "log_src": "", "incidents": None, "sop": None, "rag": [],
                     "analysis": None, "code": None, "history": None}
        self.ev = tools.Evidence()
        m = (r or {}).get("meta") or {}
        prev = m.get("flow") if r and r["status"] in ("queued", "running") and m.get("note") else None   # waiting
        self.f = Flow(prev)
        self.f.trigger = _trigger(r) or self.f.trigger or {"by": "auto", "t": self.f.detected}
        self.t0 = time.time()
        self.calls, self.tool_path, self.partial, self.compare_rows, self.saved = 0, [], "", [], None
        self.reminded = False
        self.gaps, self.workflow = [], None             # multi-agent workflow: gaps reported, plan / verdict
        self.decision = None                            # Decision Agent (workflow/policy.py, 27-Nov)
        self.failed_at = next((h["created"] for h in o["history"] if h["status"] == "ERROR"), o["last_update"])

    # --- the case file the LLM starts from (facts of the order only)
    def case_text(self):
        o = self.c["rec"]
        mins = (analytics.now_utc() - self.failed_at).total_seconds() if self.failed_at else 0
        return (f"CASE - failed IO order (facts from the operational store):\n"
                f"order {o['orderId']} ({o['orderType']}, stack {o['stack']}, CSI app {o['csiAppId']}); "
                f"failed {_span(mins)} ago at {_ist(self.failed_at)} IST; {len(o['history'])} status records\n"
                f"error message: {_clip(o['last_error'], 300)}")

    # --- timeline helpers
    def detect(self, known, again=False):
        o = self.c["rec"]
        self.f.add("detect", "Order detected – failed IO order, " + (f"known error type ({_type_label(self.c)})"
                                                                     if known else "new error type"),
                   text=f"IO order {o['orderId']} failed at {_ist(self.failed_at)} IST (found in the operational "
                        f"store, from Kafka io-orders): {_clip(o['last_error'], 200)}",
                   t=self.failed_at.isoformat() if self.failed_at else None, source="SQLite")
        if again:
            self.f.add("trigger", "A user asked the AI agent to investigate again (saved analysis not used)",
                       t=self.f.trigger.get("t"), source="Dashboard")
        elif self.f.trigger.get("by") == "user":
            self.f.add("trigger", "A user asked about this order in the dashboard", t=self.f.trigger.get("t"),
                       source="Dashboard")

    def tool(self, name, query=None, by="AI"):
        res = tools.run(name, self.case, self.ev, query)
        who = "" if by == "AI" else "Python re-ran "
        self.f.add("tool", f"{who}{res['label']}: {res['summary']}",
                   text=f"{who or 'Tool '}{name}" + (f"(query='{query}')" if query else "") + f" on {res['source']}: "
                        f"{res['summary']} ({res['count']} record(s), {res['seconds']} s, evidence "
                        f"{', '.join(res['ids']) or 'none'})", source=res["source"])
        self.f.sources[res["label"]] = {"name": res["label"], "queried": True, "status": "ok" if res["ok"] else "error",
                                        "count": res["count"], "ref": res["source"], "t": _now(),
                                        "what": res["summary"], "short": res["summary"]}
        return res

    def save_progress(self, now=None):
        """Shown live in the dashboard. now = what is happening at this moment (e.g. a model call that takes
        minutes on a CPU server), shown as the last, still running line."""
        event_store.ai_save(self.c["key"], kind="order", question=self.c["question"], status="running",
                            started_at=self.f.detected, steps=_steps(self.f),
                            meta={"signature": self.c["sig"], "fp": self.c["fp"], "note": "investigating",
                                  "now": {"text": now, "t": _now()} if now else None,
                                  "flow": self.f.to_dict("running")})

    # --- one model call, recorded; a cut / broken answer is never used
    def ask(self, purpose, messages, schema, num_predict, timeout, required, final=False):
        for attempt in (1, 2):
            if self.calls >= MAX_LLM_CALLS and not (final and attempt == 2):
                raise OutOfBudget(f"{MAX_LLM_CALLS} LLM calls used")
            self.calls += 1
            t = _now()
            self.save_progress(f"{agent.MODEL} is {purpose_ing(purpose)} …")
            try:
                data, info = _call(messages, schema, num_predict, timeout, required)
            except (AnswerCut, BadAnswer) as e:
                info = e.args[0]
                self.f.llm.append(dict(info, purpose=purpose, t=t, ok=False))
                if isinstance(e, AnswerCut):
                    self.f.add("retry", f"AI answer reached the length limit ({info.get('answer_tokens')} tokens) – "
                                        f"not used, asked again with more room", source="LLM")
                    num_predict = min(int(num_predict * 1.7), max(num_predict, _room(messages)))
                else:
                    self.f.add("retry", "AI answer was not complete JSON – not used, asked again", source="LLM")
                continue
            self.f.llm.append(dict(info, purpose=purpose, t=t, ok=True))
            if info["load_seconds"] >= 1:
                self.f.add("llm", f"Model {agent.MODEL} loaded on the Ollama server ({info['load_seconds']} s)",
                           source="LLM")
            return data, info
        raise BadAnswer({"purpose": purpose})

    # --- the investigation loop: the LLM decides, Python runs the tool and returns the real result
    def run_loop(self, pre=False):
        msgs = [{"role": "system", "content": DECIDE_SYSTEM}, {"role": "user", "content": self.case_text()}]
        used = {r["tool"] for r in self.ev.results}
        if pre:
            msgs[1]["content"] += ("\n\nEVIDENCE ALREADY COLLECTED (Python re-checked this order against a saved case "
                                   "of this error type, and it did NOT match):\n"
                                   + "\n".join(f"{r['tool']} ({r['source']}):\n{r['text']}" for r in self.ev.results))
        msgs[1]["content"] += "\n\nWhich evidence do you need next?"
        stop = ""
        while True:
            left = [t for t in tools.TOOLS if t not in used]
            if not left:
                stop = "All tools used"
                break
            if len(self.tool_path) >= MAX_TOOL_CALLS:
                stop = f"Tool budget reached ({MAX_TOOL_CALLS} tool call{'s' if MAX_TOOL_CALLS != 1 else ''})"
                break
            if self.calls >= MAX_LLM_CALLS - 1:
                stop = f"LLM call budget reached ({MAX_LLM_CALLS - 1} decisions)"
                break
            if time.time() - self.t0 > MAX_MINUTES * 60 - FINAL_TIMEOUT:
                stop = f"Time budget reached ({MAX_MINUTES:g} min in total)"
                break
            options = left + (["finish"] if self.ev.results else [])
            try:
                d, info = self.ask("decide the next step", msgs, decide_schema(options), DECIDE_TOKENS,
                                   agent.TIMEOUT, ["action", "reason"])
            except OutOfRoom:
                stop = "The prompt is full"
                break
            action, reason = str(d.get("action")), _clip(d.get("reason") or "-", 140)
            msgs.append({"role": "assistant", "content": json.dumps(d)})
            if (action == "finish" and not self.reminded and "get_source_code" not in used
                    and (self.case.get("analysis") or {}).get("has_stack") and len(self.tool_path) < MAX_TOOL_CALLS):
                self.reminded = True          # one reminder, not forced: the AI may still finish
                self.f.add("refused", "Python reminded the AI that the logs show a stack trace and the source code "
                                      "was not read (the AI decides)", source="Python")
                msgs.append({"role": "user", "content": "NOTE: the Splunk logs show a STACK TRACE and the source "
                                                        "code was not read yet. Choose get_source_code, or finish if "
                                                        "the evidence is enough."})
                continue
            if action == "finish":
                self.f.add("finish", f"AI decided the evidence is enough – “{reason}”",
                           text=f"LLM call ({agent.MODEL}, {info['seconds']} s): finish - {reason}", source="LLM")
                break
            if action not in tools.TOOLS or action in used:
                self.f.add("refused", f"Python refused “{action}” – not allowed or already used", source="Python")
                msgs.append({"role": "user", "content": f"REFUSED: {action} is not allowed or already used. Tools "
                                                        f"left: {', '.join(left)}. Choose one of them or finish."})
                continue
            query = _clip(d.get("query"), 200) if action == "search_sop_knowledge" else None
            self.f.add("decision", f"AI chose {tools.LABELS[action]} – “{reason}”",
                       text=f"LLM call ({agent.MODEL}, {info['seconds']} s, {info.get('prompt_tokens')} prompt "
                            f"tokens): chose {action}" + (f"(query='{query}')" if query else "") + f" - {reason}",
                       source="LLM")
            res = self.tool(action, query)
            used.add(action)
            self.tool_path.append(action)
            self.save_progress()
            msgs.append({"role": "user", "content": f"RESULT of {action} ({res['source']}):\n{res['text']}\n\n"
                                                    f"Tools left: {', '.join(t for t in tools.TOOLS if t not in used) or 'none'}. "
                                                    f"Next step?"})
        code_ok = bool((self.case.get("code") or {}).get("ok")) and CODE_DIAGNOSIS_NO_SOP
        if not self.c["sop"] and not code_ok:   # no approved SOP and no code: no AI root cause, steps or fixes
            self.f.add("nosop", "No approved SOP for this error – the AI is not asked to write a root cause or fixes; "
                                "the answer shows the SOP status and the observed evidence", source="Python")
            self.save_progress()
            return {}
        if not self.c["sop"]:
            self.f.add("nosop", "No approved SOP for this error – the AI writes a code-level diagnosis from the Splunk "
                                "and source-code evidence, with no fixes (only what to investigate next)",
                       source="Python")
        if stop:
            self.f.add("budget", f"{stop} – the AI writes the RCA from the evidence collected", source="Python")
        self.save_progress()
        msgs.append({"role": "user", "content": RCA_TASK.replace("{fixes}", FIXES_SOP if self.c["sop"] else
                                                                 FIXES_NO_SOP)})
        while _room(msgs) < RCA_TOKENS:                      # make room: older results -> their one-line summary
            big = next((m for m in msgs if m["role"] == "user" and m["content"].startswith("RESULT of ")
                        and "\n(summary)" not in m["content"]), None)
            if not big:
                raise OutOfRoom("the evidence does not fit the model's context")
            name = big["content"].split(" ", 3)[2]
            res = next(r for r in self.ev.results if r["tool"] == name)
            big["content"] = f"RESULT of {name} ({res['source']}):\n(summary) {res['summary']} " \
                             f"[{', '.join(res['ids'])}]"
        ai, info = self.ask("write the RCA", msgs, RCA_SCHEMA, RCA_TOKENS, FINAL_TIMEOUT, RCA_REQUIRED, final=True)
        self.f.add("rca_ai", "AI wrote the RCA content",
                   text=f"LLM call ({agent.MODEL}, {info['seconds']} s, {info.get('prompt_tokens')} prompt tokens, "
                        f"{info.get('answer_tokens')} answer tokens): RCA content written", source="LLM")
        return ai

    # --- known error type: run the saved tool path again and compare
    def replay(self, variant):
        path = list(dict.fromkeys(list(variant.get("tool_path") or []) +
                                  ["search_splunk_logs", "search_sop_knowledge"]))
        for name in path:
            self.tool(name, by="Python")
        return tools.evidence_key(self.case, self.ev)


# ------------------------------------------------------------------ Python checks the AI's RCA content
STOP = set("this that with from were have been into when they their there which because order orders failed failure "
           "error errors could would should about after before while then than also only".split())


def _words(t):
    return {w for w in re.findall(r"[a-z]{4,}", (t or "").lower()) if w not in STOP}


def _refs(items, ev):
    found = []
    for x in items or []:
        found += [m.upper() for m in re.findall(r"[Ee]\d+", str(x))]
    found = list(dict.fromkeys(found))
    return [x for x in found if x in ev.items], [x for x in found if x not in ev.items]


def validate(ai, ev, known_text):
    """Check every statement against the evidence (evidence_validator.py): Python decides VERIFIED / PROBABLE /
    INSUFFICIENT EVIDENCE, never the model. Same result structure as before, plus the levels and the code fields."""
    return evidence_validator.validate(ai, ev, known_text)


def _portable(ai, ev):
    """The AI's RCA content with evidence ids turned into 'tool#n', so it can be checked again on another order."""
    where = {}
    for r in ev.results:
        for n, eid in enumerate(r["ids"]):
            where[eid] = f"{r['tool']}#{n}"

    def conv(stmt):
        refs, _ = _refs((stmt or {}).get("evidence"), ev)
        return {"text": (stmt or {}).get("text") or "", "evidence": [where[x] for x in refs if x in where]}
    return {"summary": ai.get("summary") or "", "observations": [conv(x) for x in ai.get("observations") or []],
            "root_cause": conv(ai.get("root_cause")), "impact": ai.get("impact") or "",
            "recommendations": ai.get("recommendations") or [],
            "preventive_actions": ai.get("preventive_actions") or []}


def _local(portable, ev):
    """The saved content with 'tool#n' turned into THIS order's evidence ids."""
    ids = {}
    for r in ev.results:
        for n, eid in enumerate(r["ids"]):
            ids[f"{r['tool']}#{n}"] = eid

    def conv(stmt):
        return {"text": stmt.get("text") or "", "evidence": [ids[x] for x in stmt.get("evidence") or [] if x in ids]}
    return dict(portable, observations=[conv(x) for x in portable.get("observations") or []],
                root_cause=conv(portable.get("root_cause") or {}))


# ------------------------------------------------------------------ the result: answer, RCA, knowledge
def sla_check(o, incs, failed_at):
    """SLA and risk - Python, never the model."""
    mins = (analytics.now_utc() - failed_at).total_seconds() / 60 if failed_at else 0
    risk = [i for i in incs if i["open"] and i["p"] == "1" and (i.get("state") == "New" or not i.get("assigned_to"))
            and (analytics.minutes_since(i["updated_t"]) or 0) > analytics.SLA_P1_MINUTES]
    if risk:
        return (f"SLA at risk: {risk[0]['number']} is P1 and still {risk[0]['state']}"
                f"{'' if risk[0].get('assigned_to') else ', unassigned'} (limit {analytics.SLA_P1_MINUTES} min)")
    if not incs:
        return (f"failed {_span(mins * 60)} ago - no open incident for this error yet at this check (the AI agent keeps checking "
                f"and updates this when one arrives)")
    return "no SLA risk: " + ", ".join(i["number"] + " " + i["state"] for i in incs)


CODE_TITLE = "Code-level investigation (Splunk + source code - not part of the approved SOP)"
LEVEL_TEXT = {"VERIFIED": "VERIFIED - confirmed by evidence", "PROBABLE": "PROBABLE - AI inference, to be confirmed",
              "INSUFFICIENT EVIDENCE": "INSUFFICIENT EVIDENCE"}


def _level(x):
    return (x or {}).get("level") or ("VERIFIED" if (x or {}).get("status") == "confirmed" else "PROBABLE")


def _cite(refs):
    return f" [{', '.join(refs)}]" if refs else ""


def code_markdown(case, fd):
    """The code-level part of the answer: runtime error and where (Splunk), the code inspected (GitHub, read only),
    the AI's location / code reading with its VERIFIED / PROBABLE label, limitations and historical cases."""
    a, code, hist = case.get("analysis") or {}, case.get("code"), case.get("history")
    if not (a.get("has_stack") or a.get("related") or code):      # e.g. the existing sample logs: section not shown
        return ""
    lines, root, loc = [], a.get("root") or {}, a.get("location")
    if root.get("exception"):
        lines.append(f"**Runtime error (Splunk):** `{root['exception']}`"
                     + (f" - {_clip(root['message'], 220)}" if root.get("message") else ""))
    if a.get("has_stack") and loc:
        lines.append(f"**Where (stack trace):** `{loc['file']}:{loc['line']}` - "
                     f"`{loc['cls'].rsplit('.', 1)[-1].split('$')[0]}.{error_analyzer.real_method(loc['method'])}()`")
    elif a.get("found"):
        lines.append("**Stack trace:** not in the logs of this order")
    for r in a.get("related") or []:
        lines.append(f"**Before the failure:** {r['level']} {_ist(analytics.parse_utc(r['timestamp']), '%H:%M:%S')} "
                     f"IST {r['service']} / {r['operation']} - `{r['exception']}`: {_clip(r['message'], 160)}")
    ret = a.get("retries") or {}
    if ret.get("attempts"):
        lines.append(f"**Retries:** {ret['attempts']} attempts" + (f" in {ret['seconds']} s" if ret.get("seconds") else "")
                     + (f", interval {ret['interval_ms']} ms" if ret.get("interval_ms") else ""))
    if a.get("appVersion") or a.get("gitCommit"):
        lines.append(f"**Running version (logs):** {a.get('appVersion') or 'unknown'} · commit "
                     f"`{(a.get('gitCommit') or 'unknown')[:7]}`")
    out = [f"#### {CODE_TITLE}", "  \n".join(lines)]
    if code:
        if code.get("ref"):
            out += ["", f"**Source code inspected:** {code.get('repo')} - {code['version_note']}"]
        for f in code.get("findings") or []:
            link = f" ([open]({f['url']}))" if f.get("url") else ""
            if f["kind"] in ("code", "search"):
                out.append(f"- `{f['path'].rsplit('/', 1)[-1]}` line {f['line']} in `{f['method']}()` (lines "
                           f"{f['start']}-{f['end']}){link}: `{_clip(f['line_text'], 140)}`"
                           + (" - *found by search, no stack trace*" if f["kind"] == "search" else "")
                           + (" - *changed on the branch since the deployed version*"
                              if f.get("changed_since_deployed") else ""))
            elif f["kind"] == "config":
                out.append(f"- `{f['path']}`{link}: " + ", ".join(f"`{kv}`" for _, kv in f["items"]))
            elif f["kind"] == "commit":
                out.append(f"- commit `{f['sha'][:7]}`{' (deployed)' if f.get('deployed') else ''} "
                           f"\"{_clip(f['message'], 90)}\" changed {', '.join(x.rsplit('/', 1)[-1] for x in f['files'])}")
        for x in code.get("limitations") or []:
            out.append(f"- *Limitation:* {x}")
    elif a.get("has_stack"):
        out += ["", "**Source code:** not inspected in this investigation (the AI decided the logs were enough)"]
    ai = []
    for key, label in (("where", "Location"), ("code_explanation", "What the code does")):
        x = fd.get(key)
        if x:
            ai.append(f"- **{label}:** {x['text']}{_cite(x['refs'])} - *{LEVEL_TEXT[_level(x)]}*")
    if ai:
        out += ["", "**Analysis of the code and logs**"] + ai
    if hist and hist.get("cases"):
        out += ["", "**Similar historical cases** (history - not evidence for this order)"]
        for r in hist["cases"]:
            out.append(f"- {r['case_id']} - order {r['order_id'][:8]} - "
                       + ("**confirmed by an engineer**" if r["verification"] == "confirmed" else
                          "*unverified AI investigation*")
                       + f" - root cause: {_clip(r['root_cause'] or 'not recorded', 160)}")
        if hist.get("conflict"):
            out.append("- **Confirmed cases disagree on the root cause** - compare with this order's evidence")
    elif hist is not None:
        out += ["", "**Similar historical cases:** none with these technical symptoms"]
    return "\n".join(out)


def order_answer(inv, fd, incs, sla, mode):
    """The answer in the pop-up: the order's facts, then the SOP status decided by code - the approved SOP entry word
    for word (root cause + all steps) or 'No approved SOP' with the observed log evidence - then the code-level
    investigation (Splunk + source code), then the AI's additional observations, labelled VERIFIED / PROBABLE.
    No approved SOP: no fixes - only the code-level reading and what to investigate next. (Evidence references and
    the SLA are in the RCA document.)"""
    o, case, sop = inv.c["rec"], inv.case, inv.c["sop"]
    logs = case["logs"]
    fp = splunk_client.failure_point(logs) if logs else None
    head = [f"**IO order {o['orderId'][:8]} failed** · {_ist(inv.failed_at)} IST · {o['orderType']} · stack {o['stack']}"]
    if fp:
        head.append(f"**Failure point (Splunk):** {fp.get('service')} / {fp.get('operation')}"
                    + (f" · {fp.get('errorCode')}" if fp.get("errorCode") else "")
                    + (f" · `{fp.get('exception')}`" if fp.get("exception") else ""))
    head.append(snow_line(incs))
    head.append(f"**Error:** {o['last_error']}")
    out = ["  \n".join(head)]
    if inv.partial and (sop or case.get("code")):
        out += ["", f"**Partial analysis:** {inv.partial}."]
    ex = fd.get("execution") or {}
    out += ["", runbook_block(ex) if ex.get("runbook") and not sop else sop_or_no_sop(sop, logs)]
    code = code_markdown(case, fd)
    if code:
        out += ["", code]
    extra = workflow_sections(fd)
    rc = fd["root_cause"]
    dec = fd.get("decision") or {}
    unknown = dec.get("rca_mode") == "unknown"            # 27-Nov: unknown error - probable cause, to be confirmed
    if not sop:                 # no approved SOP: no steps or fixes - with source code, the code-level reading only
        if (code or ex.get("runbook") or unknown) and (rc or fd.get("unverified") or fd.get("next_steps")):
            out += ["", "**Probable cause – unknown error (no approved SOP; to be confirmed by an engineer)**"
                    if unknown else "**Analysis of this order's evidence**"]
            out += [f"- {'Probable cause' if unknown else 'Root cause'}: {rc['text']}{_cite(rc['refs'])} - "
                    f"*{LEVEL_TEXT[_level(rc)]}*" if rc else f"- Root cause: *{LEVEL_TEXT['INSUFFICIENT EVIDENCE']}*"]
            if fd.get("unverified"):
                out += ["", "**Not verified yet**", _bullets(fd["unverified"])]
            if fd.get("next_steps"):
                out += ["", "**Suggested checks to confirm the cause (not part of an approved SOP)**" if unknown else
                        "**Suggested next steps (not part of the approved SOP)**", _bullets(fd["next_steps"])]
        if unknown and fd.get("suggested_fix"):          # 27-Nov: the AI's own fix for an undocumented error
            out += ["", "**AI-suggested fix – not an approved SOP; an engineer must review it before applying (never "
                        "run automatically)**"]
            out += [f"{n}. {x['text']}{_cite(x['refs'])}" for n, x in enumerate(fd["suggested_fix"], 1)]
        return "\n".join(out + extra)
    ai = []
    if fd["summary"]:
        ai += [fd["summary"]]
    if fd["confirmed"] or fd["unconfirmed"]:
        ai += ["", "**What the evidence shows**"]
        ai += [f"- {x['text']} *(VERIFIED - confirmed by evidence)*" for x in fd["confirmed"]]
        ai += [f"- {x['text']} *(PROBABLE - AI inference, to be confirmed)*" for x in fd["unconfirmed"]]
    if rc:
        ai += ["", f"**Analysis of this order's evidence** ({LEVEL_TEXT[_level(rc)]})", f"- {rc['text']}"]
    elif code:
        ai += ["", f"**Root cause status:** {LEVEL_TEXT['INSUFFICIENT EVIDENCE']}"]
    if fd.get("unverified"):
        ai += ["", "**Not verified yet**", _bullets(fd["unverified"])]
    if fd.get("next_steps"):
        ai += ["", "**Suggested next steps (not part of the approved SOP)**", _bullets(fd["next_steps"])]
    if fd["recommendations"]:
        ai += ["", "**AI suggestions (not in the SOP - need approval)**", _bullets(fd["recommendations"])]
    if fd["impact"]:
        ai += ["", f"**Impact:** {fd['impact']}"]
    if fd["preventive"]:
        ai += ["", "**Preventive actions**", _bullets(fd["preventive"])]
    out += ["", f"#### {agent.AI_OBS_TITLE}"] + (ai or ["No additional observations."])
    return "\n".join(out + extra)


def runbook_block(ex):
    """No approved SOP, but an APPROVED automated runbook covered the ticket (Task Executor)."""
    lines = [f"**Approved runbook {ex['runbook']}:** {ex.get('title') or ''}"]
    lines += [f"{n}. {x}" for n, x in enumerate(ex.get("steps") or [], 1)]
    return "\n".join(lines)


def workflow_sections(fd):
    """Multi-agent workflow extras: the Task Executor's action, similar historical incidents, the ServiceNow update.
    Python facts only (the AI's comparison of past incidents is labelled and was checked by Python)."""
    out, ex, h, up = [], fd.get("execution") or {}, fd.get("hist_incidents"), fd.get("snow_update")
    dec = fd.get("decision") or {}
    if dec.get("rca_mode") == "insufficient":         # 27-Nov: no RCA call - what was tried, what to collect
        out += ["", "**Insufficient evidence – no root cause can be given yet**", "What was tried:"]
        out += [f"- {x}" for x in dec.get("tried") or []]
        out += ["", "What to collect:"] + [f"- {x}" for x in dec.get("collect") or []]
    if dec.get("recommend"):
        out += ["", f"**Runbook recommended for an engineer's approval (not run):** {', '.join(dec['recommend'])} – "
                    f"{(dec.get('remediation') or {}).get('why') or ''}"]
    g = dec.get("group") or {}
    if g.get("burst"):
        out += ["", f"**Possible common incident:** {g['burst_count']} orders failed with the same signature within "
                    f"{g['burst_window_min']} min ({', '.join(g['orders'][:8])} and this one) – "
                    f"`{(dec.get('signature') or {}).get('key', '')}`. Each order is investigated on its own; check "
                    f"whether one underlying problem explains them."]
    elif g.get("orders"):
        out += ["", f"**Same failure as:** {', '.join(g['orders'][:8])} (within {g['dup_window_min']} min, same "
                    f"signature) – shown for information; this order was investigated on its own."]
    if dec.get("deployment"):
        out += ["", f"**Deployment:** {dec['deployment']}"]
    if ex.get("runbook"):
        pre, after = ex.get("precheck") or {}, ex.get("verify") or {}
        out += ["", f"**Automated action – Task Executor ({ex['runbook']})**"]
        out.append(f"- Pre-check: {'UP' if pre.get('up') else 'DOWN'} – port "
                   f"{'open' if pre.get('port_open') else 'closed'}, HTTP {pre.get('http_status') or 'no answer'}"
                   + (f", container {pre['container']}" if pre.get("container") else ""))
        if ex.get("action") == "none":
            out.append("- Action: none – it was already up")
        elif ex.get("action"):
            out.append(f"- Action: `{ex['action']}` – {'OK' if ex.get('action_ok') else 'FAILED'}")
            out.append(f"- Verification: {'**UP**' if ex.get('verified_up') else '**STILL DOWN**'} after "
                       f"{ex.get('verify_seconds') or 0:.0f} s – port {'open' if after.get('port_open') else 'closed'}, "
                       f"HTTP {after.get('http_status') or 'no answer'} {after.get('http_detail') or ''}".rstrip())
    elif ex and ex.get("reason"):
        out += ["", f"**Automated action:** none – {ex.get('reason')}"]
    if h is not None:
        out += ["", "**Similar historical incidents** (MOCK ServiceNow data – history, not evidence for this order)"]
        if h.get("error"):
            out.append(f"- Not searched: {h['error']}")
        elif not h.get("items"):
            out.append(f"- No sufficiently relevant historical incident was identified ({h.get('searched', 0)} "
                       f"resolved incidents searched).")
        for x in h.get("items") or []:
            out.append(f"- **{x['number']}** (mock) – {x['short_description']} · resolved {x.get('date') or '-'}")
            out.append(f"  - Relevance: **{x['relevance']}** · why: {x['why_match'] or '-'}")
            out.append(f"  - Previous root cause: {x['previous_root_cause'] or 'not recorded'}")
            out.append(f"  - Previous resolution: {x['previous_resolution'] or 'not recorded'} · applicable to this "
                       f"order: **{x['applicable']}**")
    if up:
        if up.get("note_verified"):
            line = f"Work note added to {up['incident']} at {up['at']} IST and verified"
            if up.get("may_resolve"):
                line += (" · incident **Resolved** (verified)" if up.get("resolve_verified") else
                         " · NOT resolved – the agent did not complete the resolution")
            elif up.get("in_progress"):
                line += " · state New → **In Progress** (left open for the support team)"
        else:
            line = (f"{up['incident']} NOT updated ({'; '.join(up.get('errors') or []) or 'no work note written'}) – "
                    f"the RCA stays here")
        out += ["", f"**ServiceNow update (ServiceNow Updater agent):** {line}"]
    return out


def _code_meta(code):
    """A short record of the code inspected, for the AI Agent page (the full findings are in rca_inputs)."""
    if not code:
        return None
    return {"repo": code.get("repo"), "ref": code.get("ref"), "ref_kind": code.get("ref_kind"), "ok": code.get("ok"),
            "version_note": code.get("version_note"), "limitations": code.get("limitations"),
            "files": [f"{f['path']}:{f.get('start')}-{f.get('end')}" for f in code.get("findings") or []
                      if f["kind"] in ("code", "search", "config")]}


def finish(inv, fd, mode, ai=None):
    """Answer, RCA PDF, ai_results row - and for a full AI investigation the saved case for later orders."""
    c, s, o, f = inv.c, inv.s, inv.c["rec"], inv.f
    s = dict(s, incidents=analytics.incident_summary())      # the incidents NOW: the investigation took minutes
    incs = analytics.incidents_for(o, s["incidents"])
    sla = sla_check(o, incs, inv.failed_at)
    f.add("sla", f"SLA checked by Python – {sla}", source="Python")
    fd_raw, fd = fd, drop_no_incident_claims(fd, incs)
    if inv.case["logs"] is None:            # the AI did not search Splunk: Python reads the logs for the facts shown
        inv.case["logs"], inv.case["log_src"] = splunk_client.order_logs(o["orderId"])
        f.add("tool", f"Python read the order's Splunk logs for the observed evidence: {len(inv.case['logs'])} log "
                      f"lines", source=str(inv.case["log_src"]).split(" - ")[0])
    answer = order_answer(inv, fd, incs, sla, mode)
    logs = inv.case["logs"]
    doc = rca.build(o, s, lambda oid_: (logs, inv.case["log_src"]) if logs is not None else
                    ([], "not searched in this investigation"), progress=None,
                    findings=dict(fd, evidence=list(inv.ev.items.values()), partial=inv.partial, mode=mode,
                                  sla=sla, saved=inv.saved, code=inv.case.get("code"),
                                  analysis=inv.case.get("analysis"), history=inv.case.get("history")))
    pdf, err = _pdf(doc)
    f.add("output", f"RCA generated – {doc['id']} (PDF)" if pdf else f"RCA generated – {doc['id']} ({err})",
          source="Python")
    flow = f.to_dict("done")
    sources = ([{"id": f"SOP-{c['sop']['key']}", "title": c["sop"]["category"], "kind": "sop", "score": 1.0,
                 "url": ""}] if c["sop"] else [])
    meta = {"steps": len(f.events), "signature": c["sig"], "flow": flow, "mode": mode, "llm_calls": len(f.llm),
            "findings": {k: v for k, v in fd.items() if k != "removed"}, "sla": sla,
            "tools": inv.tool_path, "partial": inv.partial, "fmt": ANSWER_FORMAT,
            "learned": (inv.saved or {}).get("learned_at") or _now(),
            # to rebuild the answer and the RCA document when an incident is raised / changed later (no model call)
            "code": _code_meta(inv.case.get("code")), "status": fd.get("status"),
            "workflow": inv.workflow if getattr(inv, "workflow", None) else None,
            "rca_inputs": {"fd": fd_raw, "evidence": list(inv.ev.items.values()), "logs": logs,
                           "log_src": inv.case["log_src"], "saved": inv.saved, "code": inv.case.get("code"),
                           "analysis": inv.case.get("analysis"), "history": inv.case.get("history"),
                           "failed_at": inv.failed_at.isoformat() if inv.failed_at else None}}
    event_store.ai_save(c["key"], kind="order", question=c["question"], status="done", requested=0,
                        fingerprint=c["fp"], started_at=f.detected, finished_at=event_store._now_text(),
                        seconds=round(time.time() - inv.t0, 1), steps=_steps(f), answer=answer, sources=sources,
                        meta=meta, error="", rca_id=doc["id"], rca_md=rca.to_markdown(doc), rca_pdf=pdf, rca_error=err)
    if mode == "investigated" and ai and not inv.partial:
        k = event_store.know_get(c["sig"])
        old = [v for v in ((k or {}).get("data") or {}).get("variants") or []
               if not tools.compare(tools.evidence_key(inv.case, inv.ev), v["key"])[0]]
        new = {"key": tools.evidence_key(inv.case, inv.ev),
               "tool_path": list(dict.fromkeys(r["tool"] for r in inv.ev.results)),
               "content": _portable(ai, inv.ev), "order": o["orderId"][:8], "learned_at": _now(),
               "seconds": round(time.time() - inv.t0, 1), "llm_calls": len(f.llm)}
        keep = {x: v for x, v in ((k or {}).get("data") or {}).items() if x in NARRATIVE}   # old orders use it
        event_store.know_put(c["sig"], "order", _type_label(c),
                             dict(keep, v=FLOW_VERSION, variants=[new] + old[:MAX_VARIANTS - 1]), new["seconds"])
    event_store.know_used(c["sig"])
    if mode == "investigated" and (inv.case.get("analysis") or {}).get("found"):
        try:                                # saved UNVERIFIED: an engineer confirms it (historical_io_cases.py)
            rc = fd.get("root_cause") or {}
            case_id = historical_io_cases.save_case(
                o["orderId"], c["sig"], inv.case["analysis"], root_cause=rc.get("text") or "",
                root_cause_status=fd.get("status") or "", resolution="; ".join(fd.get("next_steps") or []),
                outcome="partial" if inv.partial else "investigated", evidence_refs=rc.get("refs") or [])
            f.add("history", f"Saved as historical case {case_id} - UNVERIFIED until an engineer confirms it",
                  source="Python")
        except Exception as e:                                    # noqa: BLE001 - never stops the result
            say(f"[WARN]   historical case not saved ({type(e).__name__}: {e})")
    say(f"Ready: order {o['orderId'][:8]} ({c['sig'].split('|')[1]}) - {mode}, {len(f.llm)} LLM call(s), "
        f"{len(inv.tool_path)} tool call(s), {time.time() - inv.t0:.0f} s" + (f" - PARTIAL: {inv.partial}" if inv.partial else ""))


def incidents_changed(c, r):
    """The saved answer / RCA show other incident facts than the store has now (an incident raised or changed after
    the analysis) and they can be rebuilt without the model."""
    m = (r or {}).get("meta") or {}
    saved = saved_snow_line((r or {}).get("answer"))
    return (bool(saved) and snow_key(saved) != snow_key(snow_line(c["incs"]))
            and (m.get("mode") == "legacy" or bool(m.get("rca_inputs"))))


def refresh_incidents(c, s, r, why="incident"):
    """An incident was raised or changed AFTER the analysis: the answer's ServiceNow line, the SLA check and the RCA
    document are built again from the saved analysis and the incidents as they are now. No model call.
    why='format': the same, to show a result saved by an earlier version in the current answer format."""
    m = dict(r.get("meta") or {})
    ri, o = m["rca_inputs"], c["rec"]
    s = dict(s, incidents=analytics.incident_summary())
    incs = analytics.incidents_for(o, s["incidents"])
    failed_at = analytics.parse_utc(ri["failed_at"]) if ri.get("failed_at") else o["last_update"]
    fd = dict(ri["fd"], removed=[tuple(x) for x in ri["fd"].get("removed") or []])
    fd = drop_no_incident_claims(fd, incs)
    sla = sla_check(o, incs, failed_at)
    logs = ri.get("logs")
    inv = SimpleNamespace(c=c, case={"logs": logs, "code": ri.get("code"), "analysis": ri.get("analysis"),
                                     "history": ri.get("history")}, failed_at=failed_at, partial=m.get("partial") or "")
    answer = order_answer(inv, fd, incs, sla, m.get("mode"))
    doc = rca.build(o, s, lambda oid_: (logs, ri.get("log_src") or "") if logs is not None else
                    ([], "not searched in this investigation"), progress=None,
                    findings=dict(fd, evidence=ri.get("evidence") or [], partial=m.get("partial") or "",
                                  mode=m.get("mode"), sla=sla, saved=ri.get("saved"), code=ri.get("code"),
                                  analysis=ri.get("analysis"), history=ri.get("history")))
    pdf, err = _pdf(doc)
    now_text = snow_line(incs)[len("**ServiceNow:** "):]
    short = (f"ServiceNow incident raised / updated after the analysis – answer and RCA document {doc['id']} "
             f"updated by Python (no new AI call): {now_text}" if why == "incident" else
             f"Answer and RCA document {doc['id']} rebuilt by Python in the current SOP format (no new AI call)")
    ev = {"t": _now(), "kind": "refresh", "agent": "refresh", "short": short, "text": short, "source": "Python"}
    flow = dict(m.get("flow") or {})
    flow["events"] = list(flow.get("events") or []) + [ev]
    m.update(flow=flow, sla=sla, steps=len(flow["events"]), fmt=ANSWER_FORMAT)
    event_store.ai_save(c["key"], answer=answer, steps=list(r.get("steps") or []) + [(ev["t"], ev["text"])], meta=m,
                        rca_id=doc["id"], rca_md=rca.to_markdown(doc), rca_pdf=pdf, rca_error=err)
    say(f"Updated order {o['orderId'][:8]}: ServiceNow now {now_text} - answer and RCA document rebuilt, no AI call")


def upgrade_answer(c, s, r):
    """A result saved by an earlier version (no saved inputs): shown in the current format, by Python, no model call.
    No approved SOP -> answer and RCA document rebuilt from the facts (no AI text is used at all); approved SOP -> the
    answer rebuilt from the saved, checked AI findings (the RCA document stays as it was)."""
    m = dict(r.get("meta") or {})
    if m.get("rca_inputs"):
        return refresh_incidents(c, s, r, why="format")
    o = c["rec"]
    s = dict(s, incidents=analytics.incident_summary())
    incs = analytics.incidents_for(o, s["incidents"])
    logs, src = splunk_client.order_logs(o["orderId"])
    failed_at = next((h["created"] for h in o["history"] if h["status"] == "ERROR"), o["last_update"])
    fd = dict(validate({}, tools.Evidence(), ""), **(m.get("findings") or {}) if c["sop"] else {})
    fd = drop_no_incident_claims(fd, incs)
    sla = sla_check(o, incs, failed_at)
    inv = SimpleNamespace(c=c, case={"logs": logs}, failed_at=failed_at, partial=m.get("partial") or "")
    fields = {"answer": order_answer(inv, fd, incs, sla, m.get("mode"))}
    if not c["sop"]:
        doc = rca.build(o, s, lambda oid_: (logs, src), progress=None)
        pdf, err = _pdf(doc)
        fields.update(rca_id=doc["id"], rca_md=rca.to_markdown(doc), rca_pdf=pdf, rca_error=err)
        m["rca_inputs"] = {"fd": validate({}, tools.Evidence(), ""), "evidence": [], "logs": logs, "log_src": src,
                           "saved": None, "failed_at": failed_at.isoformat() if failed_at else None}
    short = "Answer rebuilt by Python in the current SOP format (no new AI call)"
    ev = {"t": _now(), "kind": "refresh", "agent": "refresh", "short": short, "text": short, "source": "Python"}
    flow = dict(m.get("flow") or {})
    flow["events"] = list(flow.get("events") or []) + [ev]
    m.update(flow=flow, sla=sla, fmt=ANSWER_FORMAT)
    event_store.ai_save(c["key"], steps=list(r.get("steps") or []) + [(ev["t"], ev["text"])], meta=m, **fields)
    say(f"Updated order {o['orderId'][:8]}: answer shown in the current SOP format, no AI call")


def check_line(fd):
    rc = fd["root_cause"]
    parts = [f"{fd['refs_ok']} evidence reference(s) valid"]
    if fd["bad_refs"]:
        parts.append(f"{len(fd['bad_refs'])} invalid reference(s) dropped")
    if fd["removed"]:
        parts.append(f"{len(fd['removed'])} claim(s) removed")
    parts.append(f"{len(fd['confirmed'])} VERIFIED fact(s), root cause "
                 + (_level(rc) if rc else "INSUFFICIENT EVIDENCE"))
    return "Python checked – " + ", ".join(parts)


def check_text(fd):
    return "; ".join([check_line(fd)] + [f"removed '{_clip(t, 80)}': {why}" for t, why in fd["removed"]])


def _pdf(doc):
    try:
        return rca.to_pdf(doc), ""
    except ImportError:
        return None, "The PDF needs the reportlab package: run  pip install reportlab"
    except Exception as e:                                      # noqa: BLE001
        return None, f"The PDF could not be built ({type(e).__name__}: {e})."


def _trigger(r):
    """A record someone asked for in the dashboard (requested) = a user query, at the time of the click."""
    return {"by": "user", "t": r["queued_at"] or _now()} if r and r.get("requested") else None


def _variants(sig):
    k = event_store.know_get(sig)
    return ((k or {}).get("data") or {}).get("variants") or []


def _compare_line(rows, saved, same):
    marks = " ".join(f"{label} {'✓' if ok else '✗'}" for label, ok, _, _ in rows)
    diff = "; ".join(f"{label}: now {a or 'not found'}, saved {b or 'none'}" for label, ok, a, b in rows if not ok)
    return (f"Compared with saved case {saved['order']}: {marks}" + ("" if same else " → the AI investigates this order"),
            f"Python compared this order's evidence with the saved case of order {saved['order']} (AI investigation "
            f"of {_ist(analytics.parse_utc(saved['learned_at']))} IST): " + (diff or "all fields the same"))


def reuse(inv, v, rows):
    """Known error type and the same evidence: the saved AI analysis, checked again against THIS order. No model."""
    inv.saved = v
    short, text = _compare_line(rows, v, True)
    inv.f.add("compare", short, text=text, source="Python")
    fd = validate(_local(v["content"], inv.ev), inv.ev, inv.case_text())
    inv.f.add("reuse", "Saved AI analysis reused – no LLM call",
              text=f"Reused the AI analysis of order {v['order']} ({v['llm_calls']} LLM call(s), {v['seconds']:.0f} s on "
                   f"{_ist(analytics.parse_utc(v['learned_at']))} IST) - no new LLM call", source="Knowledge")
    inv.f.add("check", check_line(fd), text=check_text(fd), source="Python")
    finish(inv, fd, "reused")


def workflow_mode():
    """'multi' (LangGraph multi-agent workflow) or 'classic' (single agent). Falls back to classic, with a warning,
    when LangGraph / LangChain are not installed."""
    mode = os.getenv("AI_WORKFLOW", WORKFLOW_DEFAULT).strip().lower()
    if mode != "multi":
        return "classic"
    try:
        import langgraph  # noqa: F401
        import langchain_ollama  # noqa: F401
    except ImportError as e:
        say(f"[WARN]   multi-agent workflow needs LangGraph + LangChain ({e}) - pip install langgraph "
            f"langchain-ollama - using the single agent")
        return "classic"
    return "multi"


def investigate_multi(inv):
    """The multi-agent investigation (LangGraph, workflow/graph.py): each agent records its own steps and status;
    the result goes through finish() like the single agent's."""
    from workflow import graph as wf
    c = inv.c
    say(f"Investigating order {c['rec']['orderId'][:8]} ({c['sig'].split('|', 1)[1][:60]}) - multi-agent workflow "
        f"(LangGraph)")
    ai, fd = wf.run(inv)
    finish(inv, fd, "investigated", ai or None)


def investigate(inv, pre=False):
    """The AI investigation (runs in the background thread): the LLM decides, Python executes and checks."""
    if workflow_mode() == "multi":
        return investigate_multi(inv)
    c = inv.c
    say(f"Investigating order {c['rec']['orderId'][:8]} ({c['sig'].split('|', 1)[1][:60]}) - the AI decides which "
        f"evidence to collect")
    inv.f.add("start", f"AI agent started the investigation – {agent.MODEL} decides which evidence to collect",
              source="AI agent")
    inv.save_progress()
    ai = None
    try:
        ai = inv.run_loop(pre=pre)
    except (requests.RequestException, BadAnswer, OutOfRoom, OutOfBudget) as e:
        reason = ("an AI call took longer than its time limit" if isinstance(e, requests.exceptions.Timeout) else
                  "the AI server could not be reached" if isinstance(e, requests.RequestException) else
                  "the AI answer was cut or incomplete twice" if isinstance(e, BadAnswer) else
                  "the evidence did not fit the model's context" if isinstance(e, OutOfRoom) else
                  f"all {MAX_LLM_CALLS} LLM calls were used")
        if not inv.ev.results and not any(x.get("ok") for x in inv.f.llm):
            raise                                           # nothing done yet: an error, tried again later
        inv.partial = f"the AI could not finish ({reason})"
        inv.f.add("partial", f"AI could not finish ({reason}) – RCA from the evidence collected, marked partial",
                  source="Python")
    fd = validate(ai, inv.ev, inv.case_text()) if ai else validate({}, inv.ev, inv.case_text())
    if ai:
        inv.f.add("check", check_line(fd), text=check_text(fd), source="Python")
    finish(inv, fd, "investigated", ai)


# ------------------------------------------------------------------ what needs doing
def candidates(s):
    """Every failed order and open alert of the last HOURS, newest first."""
    now, limit = analytics.now_utc(), timedelta(hours=HOURS)
    out = []
    for o in s["orders"]:
        if o["status"] == "ERROR" and o["last_update"] and now - o["last_update"] <= limit:
            sig, sop = order_signature(o)
            out.append({"t": o["last_update"], "key": "order:" + o["orderId"], "kind": "order", "rec": o,
                        "fp": _fp_order(o), "sig": sig, "sop": sop, "question": order_question(o),
                        "incs": analytics.incidents_for(o, s["incidents"])})
    for a in s["alerts"]:
        if a["state"] == "OPEN" and a["last_update"] and now - a["last_update"] <= limit:
            out.append({"t": a["last_update"], "key": f"alert:{a['alert_id']}", "kind": "alert", "rec": a,
                        "fp": _fp_alert(a), "sig": alert_signature(a), "sop": None, "question": alert_question(a)})
    out.sort(key=lambda x: x["t"], reverse=True)
    return out


def _needs(c, r):
    """New, changed, asked for, failed some time ago - or prepared by an earlier version of the agent."""
    m = (r or {}).get("meta") or {}
    return (r is None or r["fingerprint"] != c["fp"] or r.get("requested") or r["status"] in ("queued", "running")
            or (r["status"] == "error" and _age(r.get("finished_at") or r.get("queued_at")) >= RETRY_SECONDS)
            or (r["status"] == "done" and not m.get("signature"))
            or (r["status"] == "done" and c["kind"] == "order" and incidents_changed(c, r))
            or (r["status"] == "done" and c["kind"] == "order" and m.get("fmt") != ANSWER_FORMAT))


BUSY = {"key": None, "sig": None}           # the ONE record the background thread works on (one model user at a time)
FAILED = {}                                 # error type -> when the AI server could not be reached for it
REPLAYED = {}                               # order key -> (fingerprint, Investigation) re-checked, waiting


def mark_waiting(c, r, note, why, inv=None):
    """Not ready yet: shown as waiting in the pop-up and on the AI Agent page."""
    m = (r or {}).get("meta") or {}
    if r and r["status"] == "queued" and m.get("why") == why and m.get("fp") == c["fp"]:
        return
    meta = {"note": note, "why": why, "signature": c["sig"], "fp": c["fp"]}
    if c["kind"] == "order":
        if inv is None:
            inv = Investigation(c, {"orders": [], "incidents": []}, r)
            inv.detect(known=False)
        f = Flow({"detected": inv.f.detected, "trigger": inv.f.trigger})
        f.events = list(inv.f.events) + [{"t": _now(), "kind": "waiting", "agent": "waiting", "short": why,
                                          "text": why, "source": ""}]
        meta["flow"] = f.to_dict("running")
        keep = r and r["status"] == "queued" and r.get("queued_at")      # keep the time a user asked for it
        event_store.ai_save(c["key"], kind=c["kind"], question=c["question"], status="queued",
                            queued_at=r["queued_at"] if keep else event_store._now_text(), meta=meta, steps=_steps(f))
    else:
        event_store.ai_save(c["key"], kind=c["kind"], question=c["question"], status="queued",
                            queued_at=event_store._now_text(), meta=meta)


def start_job(job, s):
    kind, c, r, inv = job
    BUSY.update(key=c["key"], sig=c["sig"])

    def run():
        try:
            if kind == "alert":
                _learn_alert(c)
            elif kind == "legacy":
                _learn_legacy(c)
            else:
                pre = inv is not None
                me = inv or Investigation(c, s, r)
                if not pre:
                    me.detect(known=bool(_variants(c["sig"])), again=(r or {}).get("requested") == 2)
                investigate(me, pre=pre)
                REPLAYED.pop(c["key"], None)
        except Exception as e:                          # noqa: BLE001
            FAILED[c["sig"]] = event_store._now_text()
            why = ("the AI server could not be reached" if isinstance(e, requests.RequestException) else
                   f"{type(e).__name__}: {e}")
            say(f"Could not investigate {c['key']} ({why}) - trying again in {RETRY_SECONDS // 60} min")
            traceback.print_exc()
            event_store.ai_save(c["key"], kind=c["kind"], question=c["question"], status="error", requested=0,
                                finished_at=event_store._now_text(),
                                error=f"{why} - the AI agent tries again in a few minutes")
        finally:
            BUSY.update(key=None, sig=None)
    threading.Thread(target=run, daemon=True).start()


def cycle(s):
    """One round: old orders are prepared at once from memory; every new order waits for the ONE background
    investigation (asked for in the dashboard first, then in the order they failed)."""
    done, queue = 0, []
    for c in candidates(s):
        if c["key"] == BUSY["key"]:
            continue
        r = event_store.ai_get(c["key"])
        if not _needs(c, r):
            continue
        if c["kind"] == "alert":
            if r and r.get("requested") == 2 and BUSY["sig"] != c["sig"]:      # 'Ask the AI again': learn anew
                event_store.know_put(c["sig"], "alert", "", {}, 0)
                event_store.ai_save(c["key"], requested=1, status="queued")
            k = event_store.know_get(c["sig"])
            if k and k["data"]:
                prepare_alert(c, s, r)
                done += 1
            else:
                queue.append(("alert", c, r, None))
            continue
        force = (r or {}).get("requested") == 2
        same = not force and r and r["status"] == "done" and r["fingerprint"] == c["fp"] and \
            (r.get("meta") or {}).get("mode") != "legacy"
        if same and (r.get("meta") or {}).get("fmt") != ANSWER_FORMAT:
            upgrade_answer(c, s, r)             # saved by an earlier version: current format, no model call
            done += 1
            continue
        if same and incidents_changed(c, r):
            refresh_incidents(c, s, r)          # incident raised / changed after the analysis: no model call
            done += 1
            continue
        if not force and is_legacy(c):              # already failed before the agent started: prepared like before
            d, learned = narrative(c)
            if d or not c["sop"]:                   # no approved SOP: nothing for the AI to learn (no AI text)
                prepare_legacy(c, s, r, d or {}, learned)
                done += 1
            elif c["sig"] == BUSY["sig"]:
                mark_waiting(c, r, "learning", "Waiting – the AI is analysing this error type")
            else:
                queue.append(("legacy", c, r, None))
            continue
        waited = (analytics.now_utc() - c["t"]).total_seconds()
        if INCIDENT_WAIT and not c["incs"] and waited < INCIDENT_WAIT:
            mark_waiting(c, r, "incident", f"Waiting for the ServiceNow incident of this order (at most "
                                           f"{INCIDENT_WAIT} s after the failure) so the analysis includes it")
            continue
        variants = _variants(c["sig"])
        if variants and not force and REUSE_KNOWN:
            cached = REPLAYED.get(c["key"])
            if cached and cached[0] == c["fp"]:
                inv = cached[1]
            else:
                inv = Investigation(c, s, r)
                inv.detect(known=True)
                inv.replay(variants[0])
                REPLAYED[c["key"]] = (c["fp"], inv)
            now_key = tools.evidence_key(inv.case, inv.ev)
            match = None
            for v in variants:
                same, rows = tools.compare(now_key, v["key"])
                if same:
                    match = (v, rows)
                    break
            if match:
                reuse(inv, *match)
                REPLAYED.pop(c["key"], None)
                done += 1
                continue
            if c["sig"] == BUSY["sig"]:
                mark_waiting(c, r, "learning", "Waiting – the AI agent is investigating another order of this error "
                                               "type first", inv)
                continue
            if not inv.compare_rows:
                inv.compare_rows = tools.compare(now_key, variants[0]["key"])[1]
                short, text = _compare_line(inv.compare_rows, variants[0], False)
                inv.f.add("compare", short, text=text, source="Python")
            queue.append(("order", c, r, inv))
        else:
            if c["sig"] == BUSY["sig"] and not force and REUSE_KNOWN:
                mark_waiting(c, r, "learning", "Waiting – the AI agent is investigating another order of this error "
                                               "type first")
                continue
            queue.append(("order", c, r, None))
    ready = [j for j in queue if _age(FAILED.get(j[1]["sig"])) >= RETRY_SECONDS or (j[2] or {}).get("requested")]
    # asked for in the dashboard first, then old orders that need their error type learned (ready in advance),
    # then the new orders in the order they failed: one investigation after the other
    ready.sort(key=lambda j: (not (j[2] or {}).get("requested"), j[0] != "legacy", j[1]["t"].timestamp()))
    started = None
    if not BUSY["key"] and ready:
        started = ready[0]
        start_job(started, s)
    taken = {started[1]["sig"]} if started else set()
    busy_order = (started[1]["key"] if started else BUSY["key"] or "")[6:14]
    place = {id(j): n for n, j in enumerate([j for j in ready if j is not started], 1)}
    for j in queue:
        if j is started:
            continue
        c, r = j[1], j[2]
        if _age(FAILED.get(c["sig"])) < RETRY_SECONDS and not (r or {}).get("requested"):
            if not r or r["status"] != "error":
                event_store.ai_save(c["key"], kind=c["kind"], question=c["question"], status="error",
                                    finished_at=event_store._now_text(),
                                    error="the AI server could not be reached - the agent tries again in a few minutes")
            continue
        if REUSE_KNOWN and (c["sig"] in taken or c["sig"] == BUSY["sig"]):
            why = "Waiting – the AI agent is investigating another order of this error type first"
        else:
            why = (f"Waiting in queue (number {place.get(id(j), '-')}) – the AI agent is working on order "
                   f"{busy_order or '-'}; it takes the next order as soon as that one is finished")
        mark_waiting(c, r, "learning", why, j[3])
    return done


def main():
    global AGENT_START
    AGENT_START = analytics.now_utc()
    say("[START]  AI agent: investigates every NEW failed IO order in the background, one after the other - "
        + ("multi-agent workflow (LangGraph, 6 agents running 11 specialists)" if workflow_mode() == "multi" else
           "the AI decides which evidence to collect, Python runs the tools and checks the RCA") + (
        "; a known error type with the same evidence is answered at once" if REUSE_KNOWN else "")
        + (f". Orders that failed before {_ist(AGENT_START)} IST are prepared like before (AI analysis of "
                    f"their error type + RCA, no new investigation)" if LEGACY_OLD_ORDERS else ""))
    health_at = 0.0
    while True:
        busy = False
        try:
            busy = cycle(analytics.snapshot()) > 0
        except Exception as e:                          # noqa: BLE001 - e.g. the store is busy
            say(f"[WAIT]   {type(e).__name__}: {e}")
            traceback.print_exc()
        if time.time() - health_at >= 60:               # 27-Nov: one platform health line per minute (read only)
            health_at = time.time()
            try:
                import platform_health
                say(f"[HEALTH] {platform_health.line()}")
            except Exception as e:                      # noqa: BLE001 - monitoring must never stop the agent
                say(f"[HEALTH] not measured ({type(e).__name__})")
        time.sleep(1 if busy else POLL_SECONDS)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        say("[STOP]   AI agent stopped")
