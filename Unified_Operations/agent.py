import hashlib
import json
import os
import re
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

import ai_engine
import analytics
import rag
import sop_knowledge
import splunk_client

sys.path.append(str(Path(__file__).resolve().parent.parent))         # the C:/poc folder: shared demo log
from demo_log import log as demo_log  # noqa: E402

OLLAMA_URL = ai_engine.OLLAMA_URL
MODEL = os.getenv("OLLAMA_AGENT_MODEL", ai_engine.MODEL)
NUM_CTX = ai_engine.NUM_CTX
TIMEOUT = ai_engine.TIMEOUT
KEEP_ALIVE = ai_engine.KEEP_ALIVE
CHARS_PER_TOKEN = 3.5
TOOL_RESULT_CHARS = 1800          # one tool result inside the planning conversation
MAX_CONTINUATIONS = 2
# only a plain "list / show / how many" request is answered instantly by code; a question that needs judgement
# ("which order is most at risk?") goes to the agent, with the exact list given to it as evidence
EXPLICIT_LIST = re.compile(r"\b(list|show|display|give me|how many|count|number of|ids?)\b", re.I)
ORDER_WORD_ID = re.compile(r"\border\s*(?:id)?\s*[:#]?\s*([0-9a-f]{8})\b", re.I)
ALERT_WORDS = re.compile(r"\b(alerts?|appdynamics|appd|tiers?|health[- ]rule|violations?)\b", re.I)
LINK_WORDS = re.compile(r"\b(relat\w*|link\w*|correlat\w*|connect\w*|caus\w*|impact\w*)\b", re.I)


STORE = "operational store (SQLite operations.db"              # where the Kafka consumer keeps everything


def trace(text):
    """One AI step with its time, in the shared demo log logs/io_demo.log: WHAT the AI read, FROM WHERE (the
    SQLite table and the Kafka topic that filled it, the Splunk search, the SOP library), and what it found."""
    demo_log("AI", text, console=False)


def _since(t):
    return f"since {ai_engine._ist(t)}" if t else ""


NOT_IN_SOP = ("NOT IN SOP - the SOP has no entry for this error, so there are no approved resolution steps. Do not "
              "give fix steps; explain what failed and recommend escalation to the IO support team.")


def sop_block(sop):
    """The COMPLETE approved SOP entry for the model, built by code from the SOP library - never cut."""
    return (f"APPROVED SOP ENTRY [SOP-{sop['key']}] - category: {sop['category']}. This error IS covered by the "
            f"SOP (matched by Python on the order's real error).\n"
            f"SOP documented root cause"
            + (" (sample text - to be confirmed by the SOP owner)" if sop.get("root_cause_sample") else "")
            + f": {' '.join(sop.get('root_cause') or []) or '-'}\n"
            f"SOP approved troubleshooting and resolution steps ({len(sop['solution'])}):\n"
            + "\n".join(f"{n}. {x}" for n, x in enumerate(sop["solution"], 1))
            + f"\nUse this SOP entry: explain the failure and its root cause from it and from the order's evidence, "
              f"and give ALL {len(sop['solution'])} steps above exactly as written, numbered, in this order. Do not "
              f"add any other step. Never say 'Not in SOP' for this error.")


# ---- SOP status of an error: ONE wording, built by code, in the AI Assistant, the order AI Diagnosis and the RCA
NO_SOP_TITLE = "No approved SOP found for this error."
NO_SOP_TEXT = ("The identified error is not currently covered by the approved knowledge base. No verified "
               "troubleshooting or resolution steps are available. Please refer the issue to the appropriate support "
               "team for further investigation.")
AI_OBS_TITLE = "Additional AI observations (not part of the approved SOP)"


def sop_root_label(sop):
    return ("Root cause from the SOP (sample text written for the POC - to be confirmed by the SOP owner)"
            if sop.get("root_cause_sample") else "Approved root cause from the SOP")


def sop_markdown(sop):
    """The approved SOP entry: id, category, root cause and the COMPLETE resolution steps, word for word."""
    return "\n".join([f"#### SOP-{sop['key']} · {sop['category']}", "", f"**{sop_root_label(sop)}**"]
                     + [f"- {x}" for x in sop.get("root_cause") or ["-"]]
                     + ["", "**Approved troubleshooting and resolution steps**"]
                     + [f"{n}. {x}" for n, x in enumerate(sop["solution"], 1)])


def snow_line(incs):
    """The ServiceNow line of an order's answer - the SAME text in the AI Assistant, the AI agent and the pop-up.
    No incident yet is NOT a conclusion: the AI agent keeps checking and updates the analysis when one arrives."""
    return "**ServiceNow:** " + (", ".join(f"{i['number']} ({i['priority']}, {i['state']}, "
                                           f"{i.get('assigned_to') or 'unassigned'})" for i in incs)
                                 or "no open incident for this order's error yet - the AI agent keeps checking and updates "
                                    "this analysis and the RCA document when one arrives")


def order_header(o, logs, incs):
    """The facts of a failed order, by code (the same lines as the pop-up's AI Diagnosis)."""
    fp = splunk_client.failure_point(logs) if logs else None
    failed_at = next((h["created"] for h in o["history"] if h["status"] == "ERROR"), o["last_update"])
    head = [f"**IO order {o['orderId'][:8]}** · {o['status']} · failed {ai_engine._ist(failed_at)} IST · "
            f"{o['orderType']} · stack {o['stack']}"]
    if fp:
        head.append(f"**Failure point (Splunk):** {fp.get('service')} / {fp.get('operation')}"
                    + (f" · {fp.get('errorCode')}" if fp.get("errorCode") else "")
                    + (f" · `{fp.get('exception')}`" if fp.get("exception") else ""))
    head += [snow_line(incs), f"**Error:** {o['last_error']}"]
    return "  \n".join(head)


def observed_evidence(logs, limit=5):
    """Facts from the Splunk logs (WARN / ERROR lines) - observed, not a diagnosis."""
    out = []
    for e in [x for x in logs or [] if x.get("level") in ("WARN", "ERROR")][:limit]:
        t = analytics.parse_utc(e.get("timestamp"))
        out.append(f"{ai_engine._ist(t) if t else '-'} IST · {e.get('level')} · {e.get('service')} / "
                   f"{e.get('operation')}" + (f" · {e.get('errorCode')}" if e.get("errorCode") else "")
                   + (f" · {e.get('exception')}" if e.get("exception") else "")
                   + (f" – {_clip(e.get('message'), 160)}" if e.get("message") else ""))
    return out


def no_sop_markdown(logs, src=""):
    """No approved SOP: the fixed message and the observed log evidence. Nothing written by the AI."""
    ev = observed_evidence(logs)
    return "\n".join([f"#### {NO_SOP_TITLE}", "", NO_SOP_TEXT, "",
                      "**Observed evidence (Splunk logs - facts only, not a diagnosis)**"]
                     + ([f"- `{x}`" for x in ev] or ["- No WARN or ERROR log lines were found for this order."]))


NOT_IN_SOP_CLAIM = re.compile(r"\bnot (?:found )?in (?:the )?sop\b|\bno approved (?:sop|resolution)", re.I)
_STOP = {"the", "and", "for", "with", "that", "this", "from", "are", "was", "were", "has", "have", "any", "all",
         "its", "into", "your", "you", "can", "not", "but", "related", "specified", "check", "verify", "ensure"}


def _words(text):
    return {w for w in re.findall(r"[a-z0-9]+", (text or "").lower()) if len(w) > 2 and w not in _STOP}


HEADING = re.compile(r"^\s*(?:#+\s+.+|\*\*[^*]+\*\*:?(?:\s*\[SOP-[^\]]+\])?:?)\s*$")
STEP_NUM = re.compile(r"^\s*(?:\*\*)?(?:step\s*)?\d+\s*[.):-]\s+(?:\*\*)?", re.I)
BULLET = re.compile(r"^\s*[-*•]\s+")


class SopAnswerCheck:
    """Python's check of the AI's SOP answer, line by line while it streams. The AI writes the answer; Python
    validates it against the matched, approved SOP entry and the evidence:
      - a numbered step must be one of the SOP's approved steps -> shown in the approved wording, word for word;
        a step that is not in the SOP is removed (the AI must not invent fixes); a repeated step is removed;
      - a line that cites another SOP id, says 'Not in SOP', or names a system / product that is in neither the SOP
        nor the evidence is removed;
      - approved steps the AI left out are added at the end (marked as added by Python)."""

    def __init__(self, sops, allowed_text):
        self.sops = sops
        self.keys = {x["key"].upper() for x in sops}
        self.steps = [(x["key"], n, t) for x in sops for n, t in enumerate(x["solution"])]
        self.allowed = (allowed_text + "\n" + "\n".join(
            " ".join([x["category"], x.get("example") or ""] + (x.get("root_cause") or []) + x["solution"])
            for x in sops)).lower()
        self.used, self.shown_steps = set(), 0
        self.removed_steps, self.removed_lines = [], []
        self.pending = None                                   # a heading, shown once a line under it is kept
        self.in_steps = self.flushed = False
        self.added = []

    def rest(self, heading=False):
        """The approved steps the AI left out, continuing the numbered list (once)."""
        if self.flushed or not self.missing():
            return ""
        self.flushed = True
        miss = self.missing()
        head = ("**Troubleshooting and resolution steps** "
                + ", ".join(f"[SOP-{x['key']}]" for x in self.sops) + "\n") if heading else ""
        out = head + "".join(self._step(k, n, t) + "\n" for k, n, t in miss)
        return out

    def feed(self, line):
        """The text to show for one line of the AI's answer ('' = nothing yet). A heading whose lines were all
        removed is not shown. The steps the AI left out are added at the end of its step list."""
        if HEADING.match(line):
            before = self.rest() if self.in_steps else ""
            self.in_steps = False
            self.pending = line
            return before
        keep = self.line(line)
        if keep is None or (not keep.strip() and self.pending):
            return ""
        if STEP_NUM.match(keep):
            self.in_steps = True
        out = (self.pending + "\n" if self.pending else "") + keep + "\n"
        self.pending = None
        return out

    def _best(self, text, need):
        w, best = _words(text), None
        for key, n, step in self.steps:
            sw = _words(step)
            common = len(w & sw)
            score = common / max(1, len(sw))
            if common >= 2 and score >= need and (best is None or score > best[0]):
                best = (score, key, n, step)
        return best

    def _step(self, key, n, step):
        if self.flushed and (key, n) not in self.used:
            self.added.append(step)
        if (key, n) in self.used:
            return None                                       # the same approved step twice
        self.used.add((key, n))
        self.shown_steps += 1
        return f"{self.shown_steps}. {step}" + (f" [SOP-{key}]" if len(self.sops) > 1 else "")

    def line(self, line):
        """The line to show, or None when Python removes it."""
        import investigation_tools                            # (imported here: it imports this module)
        if not line.strip():
            return line
        if NOT_IN_SOP_CLAIM.search(line):
            self.removed_lines.append((line, "says 'Not in SOP' - the SOP does cover this error"))
            return None
        other = {k.upper() for k in re.findall(r"SOP-([A-Za-z0-9_]+)", line)} - self.keys
        if other:
            self.removed_lines.append((line, f"cites SOP-{', SOP-'.join(sorted(other))} - not the matched SOP"))
            return None
        m = STEP_NUM.match(line)
        if m:                                                 # a numbered step: must be an approved SOP step
            best = self._best(line[m.end():], 0.6)
            if not best:
                self.removed_steps.append(line[m.end():].strip())
                return None
            return self._step(best[1], best[2], best[3])
        if BULLET.match(line):                                # a bullet that IS an SOP step -> counted as the step
            best = self._best(BULLET.sub("", line), 0.75)
            if best:
                return self._step(best[1], best[2], best[3])
        miss = [t for t in investigation_tools.checkable(line)
                if re.fullmatch(r"[A-Za-z-]+", t) and t.lower() not in self.allowed]
        if miss:
            self.removed_lines.append((line, f"mentions {', '.join(miss)} - in neither the SOP nor the evidence"))
            return None
        return line

    def missing(self):
        return [(k, n, t) for k, n, t in self.steps if (k, n) not in self.used]

    def summary(self):
        added = len(self.added)
        parts = []
        for x in self.sops:
            parts.append(f"SOP-{x['key']} matched to the order's real error and found in the approved SOP library"
                         + (" (its root cause is sample text, to be confirmed by the SOP owner)"
                            if x.get("root_cause_sample") else ""))
        total = len(self.steps)
        parts.append(f"approved steps in the answer: {total - added} of {total} from the AI"
                     + (f", {added} added by Python" if added else ""))
        if self.removed_steps:
            parts.append(f"{len(self.removed_steps)} step(s) not in the SOP removed")
        if self.removed_lines:
            parts.append(f"{len(self.removed_lines)} statement(s) removed: "
                         + "; ".join(why for _, why in self.removed_lines[:3]))
        return "Checked by Python: " + " · ".join(parts)


def not_in_sop_banner(errors):
    """Shown by CODE at the top of an answer when an error is not covered by the SOP."""
    shown = []
    for e in errors:
        m = re.search(r"\b[A-Z]{2,5}\d{3}\b.*", e)              # from the error code on, if there is one
        shown.append(_clip(m.group(0) if m else e, 110))
    shown = list(dict.fromkeys(shown))[:3]
    return (f"> **{NO_SOP_TITLE}** (" + "; ".join(f"`{x}`" for x in shown) + ") " + NO_SOP_TEXT + "\n\n")


def data_not_found(missing, snapshot):
    """Instant answer by code when the question names an order or incident that is not in the data."""
    parts = []
    for x in missing:
        if x.upper().startswith("INC"):
            parts.append(f"incident `{x}` is not in the ServiceNow data ({len(snapshot['incidents'])} incidents loaded)")
        else:
            parts.append(f"order `{x}` is not in the IO orders data ({len(snapshot['orders'])} orders loaded from "
                         f"MongoDB via Kafka)")
    return "> **Data not found:** " + "; ".join(parts) + ". Please check the ID in the IO Orders / ServiceNow tab.\n\n"


def _clip(text, n):
    t = " ".join(str(text or "").split())
    return t if len(t) <= n else t[:n].rsplit(" ", 1)[0] + "..."


SOP_TEXT = " ".join(f"{e['example']} {' '.join(e['patterns'])}" for e in sop_knowledge.SOP)


def is_error_text(text, snapshot):
    """True when the text is (or contains) a concrete IO error: a real error message from the orders, an error
    message such as 'ATM100: ...', an exception, or an error code the SOP never mentions. A bare code that the SOP
    does use (e.g. 'ATM100' alone) is not enough - the SOP has entries for it, so the normal search decides."""
    t = " ".join((text or "").split())
    if any(o["last_error"] and " ".join(o["last_error"].split())[:40].lower() in t.lower() for o in snapshot["orders"]):
        return True
    if re.search(r"\b[A-Z]{2,5}\d{3}:\s*\S", t) or re.search(r"\b\w+Exception\b", t):
        return True
    return any(code not in SOP_TEXT for code in re.findall(r"\b[A-Z]{2,5}\d{3}\b", t))


def unknown_ids(text, snapshot):
    """Order IDs and incident numbers written in a text that do NOT exist in the dashboard data (data not found).
    An id that appears inside the data itself (e.g. an Ansible order number in an error message) is not unknown."""
    t = text or ""
    orders = [o["orderId"].lower() for o in snapshot["orders"]]
    incidents = {i["number"].upper() for i in snapshot["incidents"]}
    found = []
    for u in dict.fromkeys(m.lower() for m in ai_engine.UUID.findall(t)):
        if u not in orders:
            found.append(u)
    rest = ai_engine.UUID.sub(" ", t)
    named = {m.lower() for m in ORDER_WORD_ID.findall(rest)}
    for sid in dict.fromkeys(m.lower() for m in ai_engine.SHORT_ID.findall(rest)):
        if any(o.startswith(sid) for o in orders):
            continue
        if sid in named or (re.search(r"[a-f]", sid) and re.search(r"\d", sid)):
            found.append(sid)
    for n in dict.fromkeys(m.upper() for m in ai_engine.INC.findall(t)):
        if n not in incidents:
            found.append(n)
    if not found:
        return []
    pool = " ".join([f"{o['last_error']} {o['message']}" for o in snapshot["orders"]] +
                    [f"{i.get('short_description', '')} {i.get('description', '')}"
                     for i in snapshot["incidents"]] +
                    [a["summary"] for a in snapshot["alerts"]]).lower()
    return [x for x in found if x.lower() not in pool]


DEPTHS = {
    "simple":  {"max_steps": 1, "answer_tokens": 400, "words": 150},
    "medium":  {"max_steps": 3, "answer_tokens": 700, "words": 280},
    "complex": {"max_steps": 5, "answer_tokens": 1000, "words": 450},
}

PLANNER = (
    "You are the IO operations AI agent. You can call tools to read live data: IO orders (MongoDB), AppDynamics "
    "alerts, ServiceNow incidents, Splunk logs of an order, exact KPIs, correlations, and the knowledge base "
    "(SOP, runbooks, vendor docs). Decide which tools you need to answer the user's question completely, and call "
    "them (you may call several). Never guess data - if you need it, call a tool. Do not call a tool again with "
    "the same arguments. When the information already collected is enough, reply with the single word READY.")

ANSWER = (
    "You are the IO operations AI agent. Answer the user's question using ONLY the EVIDENCE collected by the tools "
    "below. Rules: every number, ID, name and time must come from the evidence - never invent them, and never take "
    "IDs from SOP examples. Connect the evidence: say what failed, why (based on the log lines), how the "
    "events are related, what the impact is, and what to do next. AppDynamics and IO orders are SEPARATE systems: "
    "ServiceNow incidents belong to IO orders only, so never link an AppDynamics alert to an IO order or to an "
    "incident, and never say an alert caused an order failure. For resolution steps: if the evidence contains an "
    "SOP entry for the error, give its steps exactly as written, in order, and cite its id in square brackets; use "
    "vendor documentation only for the same product and error. If the evidence says NOT IN SOP for the error, do "
    "NOT give fix steps: say 'Not in SOP: no approved resolution steps exist for this error', explain what failed "
    "from the logs, and recommend escalating to the IO support team so the error can be added to the SOP. "
    "If the evidence does not contain what the question asks, "
    "say clearly what is missing. Use short headings and bullet points. Finish every sentence - never stop "
    "mid-sentence.")


# ------------------------------------------------------------------ depth: think longer for bigger questions
def depth(question):
    q = question.lower()
    words = len(question.split())
    signals = len(re.findall(r"\b(and|also|why|compare|relat\w*|correlat\w*|impact|trend|cause|root|plan|recommend\w*|"
                             r"summar\w*|each|between|after|before|explain|analy\w*|pattern|risk|prioriti\w*)\b", q))
    score = words / 12 + signals * 0.5 + max(0, question.count("?") - 1)
    name = "simple" if score < 1.6 else "medium" if score < 3.5 else "complex"
    return name, DEPTHS[name]


# ------------------------------------------------------------------ tools (exact, Python)
def _status_ok(value, wanted):
    return not wanted or wanted.upper() in ("ANY", "ALL") or value.upper() == wanted.upper()


class Tools:
    """The agent's toolbox. Every tool returns plain text built by code from the live data."""

    def __init__(self, snapshot, log_lookup):
        self.s = snapshot
        self.log_lookup = log_lookup
        self.knowledge = {}             # chunk id -> (score, chunk), for the Sources list
        self.not_in_sop = []            # errors the SOP does not cover (shown at the top of the answer)
        self.order_sops = {}            # SOP key -> entry, for the orders read in this answer (steps added by code)
        self.sop_orders = {}            # SOP key -> the orders (first 8 characters) with that error
        self.orders_read = {}           # order id -> {o, logs, src, sop}: every order read in this answer
        self.nosop_traced = set()       # 'NOT IN SOP' already written to the demo log for these errors

    # --- helpers
    def _order(self, order_id):
        oid = str(order_id or "").strip().lower()
        if len(oid) < 6:
            return None
        return next((o for o in self.s["orders"] if o["orderId"].lower().startswith(oid)), None)

    # --- tools
    def get_overview(self):
        ok, ak, ik = self.s["order_kpis"], self.s["alert_kpis"], self.s["incident_kpis"]
        trace(f"Read the current KPIs, computed by code from the {STORE}): {ok['failed']} failed orders, "
              f"{ak['open']} open AppD alerts, {ik['open']} open incidents")
        return "EXACT KPIs AND TOP ITEMS (computed by code):\n" + analytics.build_facts(self.s, max_items=5)

    def list_orders(self, status="ANY", error_contains="", recovered=None):
        rows = [o for o in self.s["orders"] if _status_ok(o["status"], status)]
        if error_contains:
            w = error_contains.lower()
            rows = [o for o in rows if w in f"{o['error_category']} {o['last_error']}".lower()]
        if recovered in (True, "true", "yes"):
            rows = [o for o in rows if o["recovered"]]
        trace(f"Read IO orders from the {STORE}, table io_orders - filled from Kafka topic io-orders), "
              f"status={status or 'ANY'}" + (f", error contains '{error_contains}'" if error_contains else "")
              + f": {len(rows)} found")
        lines = [f"{len(rows)} IO orders (status={status or 'ANY'}"
                 + (f", error contains '{error_contains}'" if error_contains else "")
                 + (", recovered only" if recovered in (True, "true", "yes") else "") + "):"]
        for o in rows[:30]:
            lines.append(f"- {o['orderId']} | {o['status']} | {o['orderType']} | stack {o['stack']} | "
                         f"attempts {o['attempts']} (failed {o['failed_attempts']}) | last update "
                         f"{ai_engine._ist(o['last_update'])} IST | error: {o['last_error'] or '-'}")
        return "\n".join(lines)

    def get_order_details(self, order_id):
        o = self._order(order_id)
        if not o:
            return f"No order found with id '{order_id}'. Use list_orders to see the order ids."
        records, err = ai_engine._order_records(o["orderId"], self.s, self.log_lookup)
        info = self.orders_read.setdefault(o["orderId"], {"o": o, "logs": [], "src": "", "sop": None})
        trace(f"Read IO order {o['orderId'][:8]} from the {STORE}, table io_orders - filled from MongoDB via "
              f"Kafka topic io-orders): {len(o['history'])} status records "
              f"({' -> '.join(h['status'] for h in o['history'])})"
              + (f", error: {_clip(o['last_error'], 70)}" if o["last_error"] else ""))
        if self.log_lookup:
            try:
                logs, src = self.log_lookup(o["orderId"])
                info.update(logs=logs or [], src=src)
                fp = splunk_client.failure_point(logs)
                found = (f"failure at {fp.get('service')}/{fp.get('operation')} {fp.get('errorCode', '')} "
                         f"{fp.get('exception', '')}".strip() if fp else "no failure in the logs")
                query = splunk_client.query_for(o["orderId"])
                if str(src).startswith("Splunk ("):
                    trace(f"Searched Splunk live: {query} -> {len(logs)} log lines, {found}")
                elif str(src).startswith("Splunk:"):
                    trace(f"Searched Splunk live: {query} -> no log lines ({_clip(src[7:], 80)})")
                else:
                    reason = str(src).split("not available (", 1)[-1].rstrip(")")
                    trace(f"Splunk search not available ({_clip(reason, 70)}) -> read {len(logs)} log lines of the "
                          f"order from the local sample log file instead, {found}")
            except Exception:                              # tracing must never stop the answer
                pass
        links = analytics.incidents_for(o, self.s["incidents"])
        if links:
            trace(f"Read the open ServiceNow incident for this order's error from the {STORE}, table "
                  f"servicenow_incidents - filled from Kafka topic servicenow-incidents; its short description has "
                  f"the order's error): "
                  + ", ".join(f"{i['number']} ({i['priority']}, {i['state']}, "
                              f"{i['assigned_to'] or 'unassigned'})" for i in links))
        else:
            trace(f"Checked the {STORE}, table servicenow_incidents) for an open incident with this order's error: "
                  f"none")
        sop = sop_knowledge.match(err)
        if sop:
            self.order_sops[sop["key"]] = sop
            self.sop_orders.setdefault(sop["key"], []).append(o["orderId"][:8])
            info["sop"] = sop
            records += f"\nSOP MATCH for this error: {sop_block(sop)}"
            trace(f"SOP lookup in the SOP library: the error matches SOP-{sop['key']} ({sop['category']}) - its "
                  f"{len(sop['solution'])} resolution steps are given word for word")
        elif o["last_error"]:
            trace(f"SOP lookup in the SOP library: NOT IN SOP - no entry for '{_clip(o['last_error'], 60)}'")
            self.nosop_traced.add(o["last_error"])
            records += f"\nSOP STATUS: {NOT_IN_SOP}"
            self.not_in_sop.append(o["last_error"])
        return records

    def list_incidents(self, state="any", priority="any"):
        rows = self.s["incidents"]
        if state and state.lower() == "open":
            rows = [i for i in rows if i["open"]]
        elif state and state.lower() in ("resolved", "closed"):
            rows = [i for i in rows if not i["open"]]
        p = re.sub(r"\D", "", str(priority or ""))
        if p:
            rows = [i for i in rows if i["priority"].startswith(p)]
        trace(f"Read ServiceNow incidents from the {STORE}, table servicenow_incidents - filled from Kafka topic "
              f"servicenow-incidents), state={state or 'any'}, priority={priority or 'any'}: {len(rows)} found")
        lines = [f"{len(rows)} ServiceNow incidents (state={state or 'any'}, priority={priority or 'any'}):"]
        for i in rows[:30]:
            lines.append(f"- {i['number']} | {i['priority']} | {i['state']} | {i['assignment_group']} | assigned "
                         f"{i['assigned_to'] or 'UNASSIGNED'} | "
                         f"{i['short_description']}")
        return "\n".join(lines)

    def get_incident(self, number):
        inc = next((i for i in self.s["incidents"] if i["number"].upper() == str(number).upper()), None)
        trace(f"Read ServiceNow incident {number} from the {STORE}, table servicenow_incidents - filled from Kafka "
              f"topic servicenow-incidents): " + (f"{inc['priority']}, {inc['state']}, "
                                                   f"{inc['assigned_to'] or 'unassigned'}, failed orders with its "
                                                   f"error: {len(analytics.incidents_orders(inc, self.s['orders']))}"
                                                   if inc else "not found"))
        text = ai_engine._incident_records(str(number), self.s)
        return text or f"No incident found with number '{number}'."

    def list_alerts(self, state="open", severity="any", tier=""):
        rows = [a for a in self.s["alerts"] if a["state"] in ("OPEN", "CLOSED")]
        if state and state.lower() in ("open", "closed"):
            rows = [a for a in rows if a["state"] == state.upper()]
        if severity and severity.lower() not in ("any", "all"):
            rows = [a for a in rows if a["severity"].lower() == severity.lower()]
        if tier:
            rows = [a for a in rows if tier.lower() in f"{a['application']}/{a['tier']}".lower()]
        trace(f"Read AppDynamics alerts from the {STORE}, table appdynamics_alerts - filled from Kafka topic "
              f"appdynamics-alerts), state={state}" + (f", tier={tier}" if tier else "") + f": {len(rows)} found"
              + (": " + "; ".join(f"{a['tier']} - {a['health_rule'] or a['kind']} ({a['severity']}, "
                                   f"{_since(a['first_seen'])})" for a in rows[:3]) if rows else ""))
        lines = [f"{len(rows)} AppDynamics health-rule alerts (state={state or 'any'}, severity={severity or 'any'}"
                 + (f", tier contains '{tier}'" if tier else "") + "):"]
        for a in rows[:30]:
            lines.append(f"- alert {a['alert_id']} | {a['state']} | {a['severity']} | {a['application']}/{a['tier']} "
                         f"node {a['node']} | {a['health_rule'] or a['kind']} | first seen "
                         f"{ai_engine._ist(a['first_seen'])} IST, last update {ai_engine._ist(a['last_update'])} IST | "
                         f"{a['summary'][:120]}")
        return "\n".join(lines)

    def get_correlations(self):
        trace(f"Matched failed IO orders to the open incident for their error (the error in the incident's short "
              f"description): {len(self.s['links'])} order(s)"
              + (" - " + "; ".join(f"order {l['order']} -> {l['incident']}" for l in self.s["links"][:3])
                 if self.s["links"] else "")
              + f"; {len(self.s['anomalies'])} alert-rate anomalies")
        lines = ["FAILED ORDERS AND THE INCIDENT FOR THEIR ERROR (computed by code):"]
        lines += [f"- order {l['order']}: {l['incident']} ({l['priority']}, {l['incident_state']}) - {l['found_by']}: "
                  f"{l['detail']}" for l in self.s["links"]] or ["- none"]
        lines.append("ANOMALIES (alert rate vs each tier's own baseline):")
        lines += [f"- {a['tier']}: {a['last_window']} alert events in {a['window_min']} min (baseline "
                  f"{a['baseline_avg']})" for a in self.s["anomalies"]] or ["- none"]
        return "\n".join(lines)

    def search_knowledge(self, query):
        query = str(query or "")
        exact = sop_knowledge.match(query)
        if not exact and self.order_sops and query not in self.not_in_sop and is_error_text(query, self.s):
            # e.g. the exception name of an order whose error IS in the SOP: the order's SOP entry decides, not this text
            return "KNOWLEDGE: " + " ".join(f"the order's error is covered by [SOP-{k}] (see the order details)."
                                            for k in self.order_sops)
        if not exact and is_error_text(query, self.s):
            # an IO error the SOP does not cover: no other SOP entry or document is used for it (decided by code)
            self.not_in_sop.append(query)
            if query not in self.nosop_traced:
                trace(f"SOP lookup in the SOP library: NOT IN SOP - no entry for '{_clip(query, 60)}'")
                self.nosop_traced.add(query)
            return f"KNOWLEDGE: {NOT_IN_SOP}"
        results = rag.search(query, k=4)
        trace(f"Knowledge search (RAG over the SOP, runbooks and vendor docs) for '{_clip(query, 50)}': "
              + (", ".join(f"{c['id']} (relevance {s:.2f})" for s, c in results) or "nothing relevant found"))
        for s, c in results:
            if c["id"] not in self.knowledge or s > self.knowledge[c["id"]][0]:
                self.knowledge[c["id"]] = (s, c)
        if exact:       # the exact SOP entry, complete (a knowledge-base chunk is cut at 700 characters)
            rest = [(s, c) for s, c in results if c["id"] != f"SOP-{exact['key']}"][:2]
            head = (f"[SOP-{exact['key']}] {exact['category']} - this error IS covered by the SOP; the entry is given "
                    f"in full in the order details above." if exact["key"] in self.order_sops else sop_block(exact))
            return "KNOWLEDGE:\n" + head + ("\n" + rag.as_context(rest, max_chars=500) if rest else "")
        return ("KNOWLEDGE:\n" + rag.as_context(results, max_chars=700)) if results else \
            "KNOWLEDGE: no relevant SOP entry or document found for this query."

    # --- dispatcher
    def run(self, name, args):
        fn = getattr(self, name, None) if name in TOOL_NAMES else None
        if not fn:
            return f"Unknown tool '{name}'. Available tools: {', '.join(TOOL_NAMES)}."
        args = {k: v for k, v in (args or {}).items() if k in TOOL_ARGS[name]}
        try:
            return fn(**args)
        except Exception as e:                       # a tool must never crash the agent
            return f"Tool {name} failed: {type(e).__name__}: {e}"


def _tool(name, description, props=None, required=None):
    return {"type": "function", "function": {"name": name, "description": description, "parameters": {
        "type": "object", "properties": props or {}, "required": required or []}}}


TOOLS = [
    _tool("get_overview", "Exact current KPIs: service health, open/critical alerts, failed/successful orders, open "
          "incidents, SLA at risk, top issues. Use for overall health or summary questions."),
    _tool("list_orders", "List IO orders with their status, stack, attempts and last error message.",
          {"status": {"type": "string", "enum": ["ANY", "ERROR", "SUCCESS", "PENDING", "PLANNED"],
                      "description": "ERROR = failed orders"},
           "error_contains": {"type": "string", "description": "only orders whose error contains this text, "
                                                                "e.g. 'template', 'VRAA100', 'ansible'"},
           "recovered": {"type": "boolean", "description": "true = only orders that failed and then succeeded"}}),
    _tool("get_order_details", "Everything about ONE order: status history, Splunk log evidence (failed step, "
          "error code, exception, stack trace), linked incidents and the matching SOP entry.",
          {"order_id": {"type": "string", "description": "full order id or its first 8 characters"}}, ["order_id"]),
    _tool("list_incidents", "List ServiceNow incidents with priority, state, assignment group and assignee.",
          {"state": {"type": "string", "enum": ["any", "open", "resolved"]},
           "priority": {"type": "string", "enum": ["any", "P1", "P2", "P3", "P4"]}}),
    _tool("get_incident", "Details of ONE ServiceNow incident and the failed IO orders with its error.",
          {"number": {"type": "string", "description": "e.g. INC900106"}}, ["number"]),
    _tool("list_alerts", "List AppDynamics health-rule alerts with tier, node, health rule and times.",
          {"state": {"type": "string", "enum": ["open", "closed", "any"]},
           "severity": {"type": "string", "enum": ["any", "Critical", "Warning"]},
           "tier": {"type": "string", "description": "optional application/tier text, e.g. ORDER_SERVICE"}}),
    _tool("get_correlations", "Failed IO orders and the open ServiceNow incident for their error (incidents belong to "
          "IO orders only; AppDynamics is separate), plus AppDynamics alert-rate anomalies. Use when asked how things "
          "are related."),
    _tool("search_knowledge", "Search the SOP, runbooks and approved vendor documentation for how to fix an error "
          "or what an alert means.", {"query": {"type": "string", "description": "the error message or topic"}},
          ["query"]),
]
TOOL_NAMES = [t["function"]["name"] for t in TOOLS]
TOOL_ARGS = {t["function"]["name"]: set(t["function"]["parameters"]["properties"]) for t in TOOLS}
STEP_LABELS = {"get_overview": "Reading the current KPIs (operational store)",
               "list_orders": "Reading IO orders (operational store, from Kafka io-orders)",
               "get_order_details": "Reading order {order_id} (operational store) and searching Splunk for its logs",
               "list_incidents": "Reading ServiceNow incidents (operational store, from Kafka servicenow-incidents)",
               "get_incident": "Reading incident {number} (operational store)",
               "list_alerts": "Reading AppDynamics alerts (operational store, from Kafka appdynamics-alerts)",
               "get_correlations": "Matching failed IO orders to the incident for their error",
               "search_knowledge": "Searching the SOP and knowledge base for '{query}'"}


def _short(v, n=50):
    v = str(v)
    return v if len(v) <= n else v[:n].rsplit(" ", 1)[0] + "..."


def step_label(name, args):
    try:
        text = STEP_LABELS.get(name, name).format(**{k: _short(v) for k, v in (args or {}).items()})
    except (KeyError, IndexError):
        text = STEP_LABELS.get(name, name).split(" {")[0].replace(" for '", "")
    filters = ", ".join(f"{k}={v}" for k, v in (args or {}).items() if "{" + k + "}" not in STEP_LABELS.get(name, ""))
    return text + (f" ({filters})" if filters else "")


# ------------------------------------------------------------------ talking to Ollama
def _chat(messages, tools=None, num_predict=256):
    body = {"model": MODEL, "stream": False, "keep_alive": KEEP_ALIVE, "messages": messages,
            "options": {"temperature": 0.1, "num_predict": num_predict, "num_ctx": NUM_CTX}}
    if tools:
        body["tools"] = tools
    r = requests.post(f"{OLLAMA_URL}/api/chat", json=body, timeout=TIMEOUT)
    if r.status_code >= 400 and "tool" in r.text.lower():
        raise ToolsNotSupported(r.text[:200])
    r.raise_for_status()
    return r.json().get("message", {})


class ToolsNotSupported(Exception):
    """The Ollama server or model cannot do tool calling (Ollama older than 0.3, or a model without tools)."""


_JSON_CALL = re.compile(r"\{[^{}]*\"name\"\s*:\s*\"(\w+)\"[^{}]*?(\{[^{}]*\})?[^{}]*\}", re.S)


def _tool_calls(msg):
    """Tool calls from the model's reply. Small models sometimes write the call as JSON text instead of using the
    tool-call field - that is accepted too."""
    calls = []
    for c in msg.get("tool_calls") or []:
        f = c.get("function", {})
        args = f.get("arguments") or {}
        if isinstance(args, str):
            try:
                args = json.loads(args)
            except ValueError:
                args = {}
        calls.append((f.get("name", ""), args))
    if not calls:
        for m in _JSON_CALL.finditer(msg.get("content") or ""):
            try:
                obj = json.loads(m.group(0))
            except ValueError:
                continue
            args = obj.get("parameters") or obj.get("arguments") or {}
            calls.append((obj.get("name", ""), args if isinstance(args, dict) else {}))
    return [(n, a) for n, a in calls if n in TOOL_NAMES]


_answer_cache = {}


def stream_full(messages, max_tokens):
    """Stream an answer and NEVER cut it: if the model reaches max_tokens, ask it to continue where it stopped
    (up to MAX_CONTINUATIONS times). Same prompt within 15 minutes -> cached answer."""
    key = hashlib.sha256(json.dumps([messages, max_tokens, MODEL], sort_keys=True).encode()).hexdigest()
    hit = _answer_cache.get(key)
    if hit and time.time() - hit[0] < ai_engine.CACHE_MINUTES * 60:
        yield hit[1]
        return
    convo, text = list(messages), ""
    for attempt in range(MAX_CONTINUATIONS + 1):
        part, reason = "", None
        try:
            with requests.post(f"{OLLAMA_URL}/api/chat", stream=True, timeout=TIMEOUT, json={
                    "model": MODEL, "stream": True, "keep_alive": KEEP_ALIVE, "messages": convo,
                    "options": {"temperature": 0.1, "num_predict": max_tokens, "num_ctx": NUM_CTX}}) as r:
                r.raise_for_status()
                for line in r.iter_lines():
                    if not line:
                        continue
                    data = json.loads(line)
                    piece = data.get("message", {}).get("content", "")
                    if piece:
                        part += piece
                        yield piece
                    if data.get("done"):
                        reason = data.get("done_reason")
                        break
        except requests.RequestException as e:
            if not text and not part:
                yield f"AI model not reachable ({type(e).__name__}). Check OLLAMA_URL={OLLAMA_URL}."
                return
            break
        text += part
        if reason != "length":
            break
        convo = convo + [{"role": "assistant", "content": text},
                         {"role": "user", "content": "Continue exactly where you stopped. Do not repeat anything."}]
    if text:
        if len(_answer_cache) > 200:
            _answer_cache.clear()
        _answer_cache[key] = (time.time(), text)


# ------------------------------------------------------------------ number check (guardrail)
_ORDER_WORDS = {"failed": "failed", "error": "failed", "pending": "pending", "planned": "planned", "open": "open",
                "successful": "success", "succeeded": "success", "completed": "success", "recovered": "recovered"}
_INC_WORDS = {"open": "open", "p1": "critical_open", "critical": "critical_open", "p2": "high_open",
              "high": "high_open", "unassigned": "unassigned_open"}
_ALERT_WORDS = {"open": "open", "critical": "critical_open", "warning": "warning_open"}


def fact_check(text, snapshot):
    """Compare counts written by the AI ('24 pending orders', '3 open incidents') with the exact KPIs.
    Returns a correction note (markdown) or ''. The exact numbers always win over the model's text."""
    ok, ik, ak = snapshot["order_kpis"], snapshot["incident_kpis"], snapshot["alert_kpis"]
    exact_orders = {"failed": ok["failed"], "pending": ok["pending"], "planned": ok["planned"], "open": ok["open"],
                    "success": ok["success"], "recovered": ok["recovered"]}
    wrong = []
    t = (text or "").lower().replace("*", "")
    checks = [(_ORDER_WORDS, exact_orders, r"(?:io\s+)?orders?", "orders"),
              (_INC_WORDS, ik, r"(?:servicenow\s+)?incidents?", "incidents"),
              (_ALERT_WORDS, ak, r"(?:appdynamics\s+|appd\s+|health[- ]rule\s+)?(?:alerts?|violations?)", "alerts")]
    for words, exact, noun, label in checks:
        alt = "|".join(words)
        for m in re.finditer(rf"\b(\d+)\s+({alt})\s+{noun}\b|\b(\d+)\s+{noun}\s+(?:are\s+|were\s+|is\s+)?({alt})\b", t):
            n, w = (m.group(1), m.group(2)) if m.group(1) else (m.group(3), m.group(4))
            before, after = t[max(0, m.start() - 20):m.start()], t[m.end():m.end() + 25]
            if re.search(r"\b(these|those|the following|both|another|other|of the|of)\s*$", before) or \
                    re.match(r"\s*(?:(?:are|were|is|was)\s+)?(with|due|for|in|on|from|because|related|linked|caused|that|"
                             r"which|of|by|under|assigned|belong\w*)\b", after):
                continue                          # a subset ('1 failed order with a template error'), not a total
            key = words[w]
            if key in exact and int(n) != exact[key]:
                wrong.append(f"{w} {label}: **{exact[key]}** (the answer said {n})")
    wrong = list(dict.fromkeys(wrong))
    notes = []
    if wrong:
        notes.append("**Number check (exact data):** " + "; ".join(wrong) +
                     ". The dashboard numbers are computed by code and are correct.")
    bad = unknown_ids(text, snapshot)          # IDs the AI wrote that do not exist in the data
    if bad:
        notes.append("**ID check:** " + ", ".join(f"`{x}`" for x in bad) +
                     (" is" if len(bad) == 1 else " are") + " not in the dashboard data - ignore that part.")
    return "".join(f"\n\n> {n}" for n in notes)


# ------------------------------------------------------------------ AI health report (true telemetry)
STATS = {"started": time.time(), "questions": 0, "instant": 0, "seconds_total": 0.0, "last_seconds": None,
         "tools": 0, "corrections": 0, "failures": 0}


def record(seconds=0.0, tools=0, corrected=False, ok=True, instant=False):
    """Count every AI answer (chat, insights, diagnosis) for the AI health report."""
    STATS["questions"] += 1
    STATS["instant"] += 1 if instant else 0
    STATS["failures"] += 0 if ok else 1
    STATS["corrections"] += 1 if corrected else 0
    STATS["tools"] += tools
    if ok and not instant:
        STATS["seconds_total"] += seconds
        STATS["last_seconds"] = round(seconds, 1)
        STATS["last_ok_at"] = time.time()             # the AI server really answered (used by model_status)


def model_status():
    """Is the AI server up, is the model loaded in memory, CPU or GPU, Ollama version - read from Ollama itself."""
    out = {"online": False, "model": MODEL, "server": OLLAMA_URL, "installed": False, "loaded": False,
           "processor": "-", "expires": None, "version": "-"}
    try:
        tags = requests.get(f"{OLLAMA_URL}/api/tags", timeout=3).json().get("models", [])
        out["online"] = True
        out["installed"] = any(m.get("name", "").split(":")[0] == MODEL.split(":")[0] for m in tags)
        out["version"] = requests.get(f"{OLLAMA_URL}/api/version", timeout=3).json().get("version", "-")
        for m in requests.get(f"{OLLAMA_URL}/api/ps", timeout=3).json().get("models", []):
            if m.get("name", "").split(":")[0] == MODEL.split(":")[0]:
                size, vram = m.get("size") or 0, m.get("size_vram") or 0
                out["loaded"] = True
                out["processor"] = "CPU" if not vram else "GPU" if vram >= size else f"{round(100 * vram / size)}% GPU"
                out["expires"] = m.get("expires_at")
    except (requests.RequestException, ValueError):
        # a busy CPU server can be slow to answer the status call while it is writing an answer: if the model really
        # answered in the last 2 min it is online (busy), so the status never contradicts a fresh AI result
        if time.time() - STATS.get("last_ok_at", 0) < 120:
            out.update(online=True, installed=True, processor="busy")
    return out


# ------------------------------------------------------------------ AI insights for the Overview (background job)
INSIGHTS = {"status": "idle", "result": None, "started": None, "error": "", "error_at": None}
_insights_lock = threading.Lock()
SEV_RANK = {"High": 0, "Medium": 1, "Low": 2}
MAX_ISSUES = 6

INSIGHT_SCHEMA = {                                         # insights only - no recommended actions
    "type": "object",
    "properties": {"root_cause": {"type": "string"}, "impact": {"type": "string"}, "risk": {"type": "string"}},
    "required": ["root_cause", "impact", "risk"]}
INSIGHTS_TIMEOUT = float(os.environ.get("AI_INSIGHTS_TIMEOUT", 300))   # background job: may wait for the server
INSIGHTS_TOKENS = 320


def _log_point(order_id, log_lookup):
    """Failure point of one order from its logs, labelled with where the logs really came from."""
    if not log_lookup:
        return None
    try:
        logs, src = log_lookup(order_id)
    except Exception:                                     # log evidence is optional
        return None
    fp = next((e for e in logs if e.get("level") == "ERROR" and e.get("service") != "Order-Completion"), None)
    if not fp:
        return None
    label = "Splunk" if str(src).startswith("Splunk") else "Logs (local sample)"
    return label, (f"Order {order_id[:8]} failed at {fp.get('service')}/{fp.get('operation')} - "
                   f"{fp.get('errorCode', '')} {fp.get('exception', '')}").strip()


def _incident_line(i, target):
    return ("ServiceNow", f"{i['number']} ({i['priority']}, {i['state']}, "
                          f"{'assigned to ' + i['assigned_to'] if i.get('assigned_to') else 'unassigned'}) - "
                          f"{target}")


def issues(snapshot, log_lookup=None, limit=MAX_ISSUES):
    """The current problems, found and CORRELATED BY CODE (exact), most important first.
    - failed IO orders are grouped by their error (one issue per SOP entry, or per error text that is not in the SOP)
    - AppDynamics alerts are grouped by tier (one issue per tier with open health-rule violations)
    - open P1 incidents not linked to either of those become their own issue
    Each issue carries its evidence from every source (orders, logs, AppD, ServiceNow) and its own knowledge
    (the exact SOP entry, the AppD runbook, or NOT IN SOP). Thousands of records still give a handful of issues."""
    s = snapshot
    out, used_incidents = [], set()

    groups = {}
    for o in s["orders"]:                                 # newest first
        if o["status"] != "ERROR" or not o["last_error"]:
            continue
        sop = sop_knowledge.match(o["last_error"])
        key = f"SOP-{sop['key']}" if sop else "NOSOP-" + _clip(o["last_error"], 60).lower()
        groups.setdefault(key, {"sop": sop, "orders": []})["orders"].append(o)
    for key, g in groups.items():
        orders, sop = g["orders"], g["sop"]
        ids = [o["orderId"] for o in orders]
        inc = [i for i in s["incidents"] if i["open"] and analytics.incidents_orders(i, orders)]
        used_incidents.update(i["number"] for i in inc)
        ev = [("IO Orders", f"{len(ids)} order(s) failed with this error: {', '.join(x[:8] for x in ids[:5])}"
                            + (f" (+{len(ids) - 5} more)" if len(ids) > 5 else "")
                            + f" - \"{_clip(orders[0]['last_error'], 90)}\"")]
        point = _log_point(ids[0], log_lookup)
        if point:
            ev.append(point)
        ev += [_incident_line(i, "open incident for this error") for i in inc[:2]]
        out.append({"type": "orders", "sop": sop, "error": orders[0]["last_error"], "evidence": ev,
                    "severity": "High" if any(i["p"] in ("1", "2") for i in inc) or len(ids) >= 3 else "Medium",
                    "title": f"{len(ids)} failed order(s) - " + (f"{sop['category']} ({sop['key']})" if sop else
                                                                f"Not in SOP: {_clip(orders[0]['last_error'], 50)}"),
                    "knowledge_id": key if sop else "Not in SOP", "weight": len(ids) + (0 if sop else 0.5),
                    "point": point[1] if point else ""})

    for t in s["tier_health"]:
        if not (t["open_critical"] or t["open_warning"]):
            continue
        app, tier = t["application"], t["tier"]
        open_alerts = [a for a in s["alerts"] if a["state"] == "OPEN" and a["application"] == app and a["tier"] == tier]
        rules = list(dict.fromkeys(a["health_rule"] for a in open_alerts if a["health_rule"]))
        since = min((a["first_seen"] for a in open_alerts if a["first_seen"]), default=None)
        ev = [("AppDynamics", f"{t['open_critical']} critical / {t['open_warning']} warning violations open"
                              + (f" since {ai_engine._ist(since)} IST" if since else "") + f": {'; '.join(rules[:2])}")]
        ev += [("AppDynamics", f"Alert-rate anomaly: {a['last_window']} events in {a['window_min']} min (baseline "
                               f"{a['baseline_avg']})") for a in s["anomalies"]
               if a["application"] == app and a["tier"] == tier][:1]
        out.append({"type": "tier", "sop": None, "rules": rules, "evidence": ev, "tier": tier, "app": app,
                    "severity": "High" if t["open_critical"] else "Medium",
                    "title": f"{tier} ({app}) - {t['open_critical']} critical / {t['open_warning']} warning "
                             f"health-rule violations", "knowledge_id": "", "weight": 10 * t["open_critical"] +
                    t["open_warning"]})

    sla = set(s["incident_kpis"]["sla_incidents"])
    for i in [i for i in s["incidents"] if i["open"] and i["p"] == "1" and i["number"] not in used_incidents]:
        ev = [("ServiceNow", f"{i['number']} {i['priority']}, {i['state']}, group {i['assignment_group']}, "
                             f"{'assigned to ' + i['assigned_to'] if i.get('assigned_to') else 'unassigned'}"
                             + (", SLA at risk" if i["number"] in sla else "") + f": {_clip(i['short_description'], 80)}")]
        ev += [("ServiceNow", f"Linked to {l['linked_to']} {l['key'][:40]}: {l['detail']}")
               for l in s["links"] if l["incident"] == i["number"]][:1]
        out.append({"type": "incident", "sop": None, "incident": i, "evidence": ev, "severity": "High",
                    "title": f"P1 incident {i['number']} - {_clip(i['short_description'], 50)}", "knowledge_id": "",
                    "weight": 1 + (i["number"] in sla) + 2 * (len(ev) > 1)})

    # most important first: severity, then IO orders > AppD tiers > other P1 incidents, then size / correlation.
    # A mix is kept (at most 3 order errors, 2 tiers, 1 other incident) so one kind never hides the others;
    # an error that is not in the SOP comes first among equal ones (it has no approved fix).
    rank = {"orders": 0, "tier": 1, "incident": 2}
    out.sort(key=lambda x: (SEV_RANK[x["severity"]], rank[x["type"]], -x["weight"]))
    quota, chosen = {"orders": 3, "tier": 2, "incident": 1}, []
    for x in out:
        if len(chosen) < limit and quota[x["type"]] > 0:
            chosen.append(x)
            quota[x["type"]] -= 1
    chosen += [x for x in out if x not in chosen][:limit - len(chosen)]
    chosen.sort(key=lambda x: (SEV_RANK[x["severity"]], rank[x["type"]], -x["weight"]))
    for n, x in enumerate(chosen, 1):
        x["n"] = n
    return chosen, len(out)


def _issue_knowledge(x):
    """The knowledge for ONE issue - never mixed with another issue's knowledge. For a root cause the SOP's
    documented root cause is what matters (the resolution steps are not needed and would only make the prompt long)."""
    if x["type"] == "orders":
        if x["sop"]:
            return [], (f"SOP-{x['sop']['key']} ({x['sop']['category']}) documented root cause: "
                        + _clip(" ".join(x["sop"].get("root_cause") or []), 300))
        return [], NOT_IN_SOP
    if x["type"] == "tier" and x["rules"]:
        found = [(sc, c) for sc, c in rag.search("AppDynamics alert " + "; ".join(x["rules"][:2]), k=3)
                 if c.get("kind") != "sop"][:1]           # IO-order SOP entries are not about AppD alerts
        if found:
            x["knowledge_id"] = found[0][1]["id"]
            return found, rag.as_context(found, max_chars=450)
    return [], "no SOP entry or runbook - general operations guidance only"


def _code_action(x):
    """Actions decided by code (no AI text) where the AI must not invent steps."""
    if x["type"] == "orders" and not x["sop"]:
        return {"action": "Escalate to the IO support team - no SOP entry for this error",
                "detail": (f"{x['point']}. " if x.get("point") else "") +
                          "Investigate with the owning team and request an SOP entry for this error."}
    if x["type"] == "incident":
        i = x["incident"]
        if not i.get("assigned_to"):
            return {"action": f"Assign {i['number']} to {i['assignment_group']}",
                    "detail": f"P1 incident is {i['state']} and unassigned."}
    return None


def insights(snapshot, log_lookup=None):
    """Overview 'AI insights' + 'AI recommended actions'. Issues and evidence by CODE; the AI writes the root
    cause across the issues and ONE action per issue, using only that issue's knowledge (JSON output)."""
    t0 = time.time()
    iss, total = issues(snapshot, log_lookup)
    trace(f"AI insights: {total} issues found and correlated by code" + (": " + "; ".join(
        f"{x['n']}) {x['title']}" for x in iss) if iss else ""))
    base = {"issues": iss, "issues_total": total, "generated_at": datetime.now(timezone.utc), "model": MODEL,
            "sources": [], "note": ""}
    if not iss:
        record(time.time() - t0, instant=True)
        return dict(base, root_cause="No current problem found: no failed IO orders, no open AppDynamics "
                                     "health-rule violations and no open P1 incidents.", impact="", risk="",
                    actions=[], seconds=round(time.time() - t0, 1))
    retrieved, blocks = [], []
    for x in iss:
        found, text = _issue_knowledge(x)
        trace(f"AI insights: issue {x['n']} knowledge = {x['knowledge_id'] or 'none'}")
        retrieved += found
        blocks.append(f"ISSUE {x['n']} [{x['severity']}] {x['title']}\n" +
                      "\n".join(f"  - [{src}] {t}" for src, t in x["evidence"]) + f"\n  KNOWLEDGE: {text}")
    prompt = ("ISSUES (found and correlated by code from the live data - exact):\n\n" + "\n\n".join(blocks) +
              "\n\nTask: as the IO operations analyst return JSON with: root_cause - the most probable root cause "
              "of the current situation in 2-3 sentences, connecting ONLY the issues above and naming them as "
              "(issue 1), (issue 2); impact - one sentence on the business and user impact; risk - the main risk to "
              "watch in one sentence. Do not recommend actions. Do NOT write any counts or numbers of orders, "
              "alerts or incidents - the verified counts are shown next to your text; refer to the issues as "
              "(issue 1), (issue 2) and by their category or tier name. Use only names and IDs that appear in the "
              "issues. Never mention a tier, order or incident that is not listed above.")
    data = _insight_call([{"role": "system", "content": ANSWER}, {"role": "user", "content": prompt}])

    issue_text = " ".join(f"{x['title']} {' '.join(t for _, t in x['evidence'])}" for x in iss)
    removed = 0
    for k in ("root_cause", "impact", "risk"):           # a sentence with a number that is not in the data is removed
        data[k], n = _drop_unverified_numbers(str(data.get(k) or ""), issue_text)
        removed += n
    if not data["root_cause"].strip():
        raise ValueError("the AI root cause contained numbers that are not in the data")
    ai_text = " ".join([data.get("root_cause", ""), data.get("impact", ""), data.get("risk", "")])
    bad_ids = unknown_ids(ai_text, snapshot)
    note = (f"\n\n> **ID check:** {', '.join(f'`{x}`' for x in bad_ids)} not in the dashboard data - ignore that part."
            if bad_ids else "")
    if removed:
        note += (f"\n\n> **Number check:** {removed} sentence(s) of the AI text were removed because they contained a "
                 f"number that is not in the data. The verified counts are shown by the dashboard.")
    stray = [t["tier"] for t in snapshot["tier_health"]
             if re.search(rf"\b{re.escape(t['tier'])}\b", ai_text) and t["tier"] not in issue_text]
    if stray:
        note += (f"\n\n> **Name check:** the AI mentioned {', '.join(dict.fromkeys(stray))}, which is not part of the "
                 f"issues found - ignore that part.")
    seconds = time.time() - t0
    trace(f"AI insights ready in {seconds:.0f} s - root cause, impact and risk written by {MODEL}")
    record(seconds, tools=sum(len(x["evidence"]) for x in iss), corrected=bool(note))
    return dict(base, root_cause=data.get("root_cause", ""), impact=data.get("impact", ""), risk=data.get("risk", ""),
                actions=[], sources=rag.sources(list({c["id"]: (sc, c) for sc, c in sorted(retrieved,
                                                                   key=lambda x: x[0])}.values())),
                note=note, seconds=round(seconds, 1))


def _drop_unverified_numbers(text, issue_text):
    """Remove every sentence that contains a number which does not appear in the issues' data.
    Issue references '(issue 2)' and codes inside words (VRAA100, APP_1001, INC900225) are not counted as numbers."""
    allowed = set(re.findall(r"(?<![\w.])\d+(?:\.\d+)?(?![\w.])", issue_text))
    keep, dropped = [], 0
    for sent in re.split(r"(?<=[.!?])\s+", text.strip()):
        bare = re.sub(r"\(?\bissues?\s+\d+(?:\s*(?:,|and|&)\s*\d+)*\)?", "", sent, flags=re.I)
        nums = re.findall(r"(?<![\w.])\d+(?:\.\d+)?(?![\w.])", bare)
        if any(n not in allowed for n in nums):
            dropped += 1
            continue
        keep.append(sent)
    return " ".join(keep).strip(), dropped


def _insight_call(messages):
    """One AI call for the insights. An answer cut at its length limit or not complete JSON is never used: it is
    asked again once with more room; if it still fails, the job fails (and is retried later) - a broken text is never
    shown as an insight."""
    room = INSIGHTS_TOKENS
    for attempt in (1, 2):
        r = requests.post(f"{OLLAMA_URL}/api/chat", timeout=INSIGHTS_TIMEOUT, json={
            "model": MODEL, "stream": False, "keep_alive": KEEP_ALIVE, "format": INSIGHT_SCHEMA,
            "messages": messages, "options": {"temperature": 0.1, "num_predict": room, "num_ctx": NUM_CTX}})
        r.raise_for_status()
        body = r.json()
        content = body.get("message", {}).get("content", "")
        try:
            data = json.loads(content)
        except ValueError:
            data = None
        if body.get("done_reason") != "length" and isinstance(data, dict) and str(data.get("root_cause", "")).strip():
            return data
        trace(f"AI insights: answer {'cut at the length limit' if body.get('done_reason') == 'length' else 'incomplete'}"
              f" - not used" + (", asked again with more room" if attempt == 1 else ""))
        room = int(room * 1.7)
    raise ValueError("the AI answer was cut or incomplete twice")


def _insight_error(e):
    """A short, plain reason for the dashboard."""
    if isinstance(e, requests.Timeout):
        return f"the AI server did not answer within {INSIGHTS_TIMEOUT:.0f} s (busy or slow)"
    if isinstance(e, requests.ConnectionError):
        return "the AI server could not be reached"
    if isinstance(e, requests.HTTPError) and e.response is not None:
        return f"the AI server returned an error (HTTP {e.response.status_code})"
    return f"{type(e).__name__}: {str(e)[:160]}"


def start_insights(snapshot, log_lookup=None):
    """Run insights() in the background so the dashboard stays live. Only one job at a time."""
    with _insights_lock:
        if INSIGHTS["status"] == "running":
            return False
        INSIGHTS.update(status="running", started=time.time(), error="")

    def job():
        try:
            INSIGHTS.update(status="done", result=insights(snapshot, log_lookup))
        except Exception as e:                  # shown on the dashboard, never a traceback
            record(ok=False)
            INSIGHTS.update(status="error", error=_insight_error(e), error_at=time.time())

    threading.Thread(target=job, daemon=True).start()
    return True


# ------------------------------------------------------------------ the agent
def run(question, history, snapshot, log_lookup=None):
    """Answer one question (see _run). Every step is also written with its time to logs/io_demo.log, so the log
    shows what the AI read (Kafka data, Splunk logs, SOP), in which order, and when."""
    trace(f"Question received: {_clip(question, 160)}")
    tool_steps = tuple(v.split("{")[0] for v in STEP_LABELS.values())      # those trace their own details
    words = {"Writing the answer": f"{MODEL} on the Ollama server is writing the answer, using only the data "
                                   f"read above (store, Splunk, SOP)",
             "Deciding what to check next...": f"{MODEL} on the Ollama server decides which data to read next"}
    for kind, value in _run(question, history, snapshot, log_lookup):
        if kind == "step" and not value.startswith(tool_steps):
            trace(words.get(value, value))
        elif kind == "meta":
            trace(f"Answer ready in {value.get('seconds')} s ({value.get('steps')} data reads, model "
                  f"{value.get('model')})")
        yield kind, value


def _run(question, history, snapshot, log_lookup=None):
    """Answer one question. Yields events for the dashboard:
         ("step", text)      a step the agent is taking (shown live, like 'thinking')
         ("token", text)     a piece of the answer (streamed)
         ("sources", list)   knowledge used, for the Sources list
         ("meta", dict)      depth, steps, seconds, model
    """
    t0 = time.time()
    level, cfg = depth(question)

    # fast paths: instant, no model needed
    intent = ai_engine.classify(question, snapshot)
    pasted = [o for o in snapshot["orders"] if o["last_error"]
              and " ".join(o["last_error"].split())[:40].lower() in " ".join(question.split()).lower()]
    if intent == "health" and is_error_text(question, snapshot):
        intent = "knowledge"                      # 'JOB Status' inside a pasted error is not a health question
    if intent == "greeting":
        yield "token", ai_engine.GREETING_REPLY
        record(instant=True)
        yield "meta", {"depth": "instant", "steps": 0, "seconds": round(time.time() - t0, 1), "model": "-"}
        return
    missing = unknown_ids(question, snapshot)              # IDs in the question that are not in the data
    known_inc = {i["number"].upper() for i in snapshot["incidents"]}
    if missing and intent != "order" and not any(n.upper() in known_inc for n in ai_engine.INC.findall(question)):
        yield "step", "Checking the IDs in the question against the live data"
        yield "token", data_not_found(missing, snapshot).strip()
        record(instant=True)
        yield "meta", {"depth": "instant", "steps": 1, "seconds": round(time.time() - t0, 1), "model": "code"}
        return
    if intent == "data" and level == "simple" and EXPLICIT_LIST.search(question):
        yield "step", "Reading the live data (exact list, no AI needed)"
        yield "token", ai_engine.answer_data(question, snapshot)
        record(instant=True)
        yield "meta", {"depth": "instant", "steps": 1, "seconds": round(time.time() - t0, 1), "model": "code"}
        return

    tools = Tools(snapshot, log_lookup)
    evidence, done = [], set()

    def call(name, args, auto=False):
        key = (name, json.dumps(args, sort_keys=True))
        if key in done:
            return None
        done.add(key)
        label = step_label(name, args)
        result = tools.run(name, args)
        evidence.append((label, result))
        return label + (" (automatic)" if auto else ""), result

    # 1. what is obvious from the question is collected at once (saves the small model planning steps)
    ids = {m.lower() for m in ai_engine.UUID.findall(question)} | {m.lower() for m in ai_engine.SHORT_ID.findall(question)}
    ids |= {o["orderId"].lower() for o in pasted[:2]}      # a pasted error message -> the order(s) that had it
    specific = False
    for o in snapshot["orders"]:
        if o["orderId"].lower() in ids or o["orderId"][:8].lower() in ids:
            specific = True
            step = call("get_order_details", {"order_id": o["orderId"]}, auto=True)
            if step:
                yield "step", step[0]
            if o["last_error"]:
                step = call("search_knowledge", {"query": o["last_error"]}, auto=True)
                if step:
                    yield "step", step[0]
    for num in {m.upper() for m in ai_engine.INC.findall(question)}:
        specific = True
        step = call("get_incident", {"number": num}, auto=True)
        if step:
            yield "step", step[0]
        inc = next((i for i in snapshot["incidents"] if i["number"].upper() == num), None)
        o = next(iter(analytics.incidents_orders(inc, snapshot["orders"])), None) if inc else None
        if o:                                   # the incident's IO order: its error and SOP entry, like the pop-up
            for name, args in (("get_order_details", {"order_id": o["orderId"]}),
                               ("search_knowledge", {"query": o["last_error"]})):
                if name == "search_knowledge" and not o["last_error"]:
                    continue
                step = call(name, args, auto=True)
                if step:
                    yield "step", step[0]
    asked = [tools.orders_read[k] for k in list(tools.orders_read)]   # the orders the question is about
    auto = []
    if intent == "data":
        evidence.append(("Exact list from the live data", ai_engine.answer_data(question, snapshot)))
        yield "step", "Reading the live data (exact list)"
        if re.search(r"\borders?\b", question, re.I) and ai_engine.NOT_DATA.search(question):
            # 'list failed orders and explain why / how to fix': the resolution of every distinct error
            failed_only = bool(re.search(r"fail", question, re.I))
            errors = list(dict.fromkeys(o["last_error"] for o in snapshot["orders"] if o["last_error"]
                                        and (o["status"] == "ERROR" or not failed_only)))[:5]
            auto += [("search_knowledge", {"query": e}) for e in errors]
    if intent == "health":
        auto.append(("get_overview", {}))
    if (intent == "knowledge" or sop_knowledge.match(question) or is_error_text(question, snapshot)) and not pasted:
        auto.append(("search_knowledge", {"query": question}))
    if ALERT_WORDS.search(question):              # 'is it related to the AppDynamics alert?'
        auto.append(("list_alerts", {"state": "open"}))
    if LINK_WORDS.search(question) and (specific or ALERT_WORDS.search(question)):
        auto.append(("get_correlations", {}))
    for name, args in auto:
        step = call(name, args, auto=True)
        if step:
            yield "step", step[0]

    # 2. agent loop: the LLM decides which tools to call
    summary, hist = ai_engine._history(history)
    planning = [{"role": "system", "content": PLANNER + (f"\n{summary}" if summary else "")}] + hist
    first = f"QUESTION: {question}"
    if evidence:
        first += "\n\nALREADY COLLECTED:\n" + "\n\n".join(f"[{l}]\n{r[:TOOL_RESULT_CHARS]}" for l, r in evidence)
    planning.append({"role": "user", "content": first})
    # a question about a named order / incident already has its evidence: plan more only for a complex question
    rounds = cfg["max_steps"]
    if evidence and (level == "simple" or specific):
        rounds = 1 if (specific and level == "complex") else 0
    for _ in range(rounds):
        yield "step", "Deciding what to check next..."
        try:
            msg = _chat(planning, tools=TOOLS)
        except ToolsNotSupported:
            yield "step", f"Model {MODEL} cannot call tools on this server - answering from what was collected"
            break
        except requests.RequestException as e:
            yield "step", f"Model not reachable ({type(e).__name__}) - answering from what was collected"
            break
        calls = _tool_calls(msg)
        new = []
        for name, args in calls[:3]:
            step = call(name, args)
            if step:
                new.append((name, args, step))
        if not new:
            break
        planning.append({"role": "assistant", "content": msg.get("content") or "",
                         "tool_calls": [{"function": {"name": n, "arguments": a}} for n, a, _ in new]})
        for name, _, (label, result) in new:
            yield "step", label
            planning.append({"role": "tool", "content": result[:TOOL_RESULT_CHARS], "tool_name": name})
    if not evidence:                              # the model chose nothing: give it the overview at least
        step = call("get_overview", {}, auto=True)
        yield "step", step[0]

    # 3. final answer from ALL evidence, sized to the question, never cut
    budget = int(min(16000, max(3000, (NUM_CTX - cfg["answer_tokens"] - 700) * CHARS_PER_TOKEN)))
    block, used = [], 0
    for label, result in evidence:
        piece = f"### {label}\n{result}"
        if used + len(piece) > budget:
            piece = piece[:max(0, budget - used)]
        if piece:
            block.append(piece)
            used += len(piece)
    now = datetime.now(ai_engine.IST).strftime("%d-%b-%Y %H:%M IST")
    final = [{"role": "system", "content": ANSWER + (f"\n{summary}" if summary else "")}] + hist + [{
        "role": "user", "content": f"Current time: {now}\nQUESTION: {question}\n\nEVIDENCE:\n" + "\n\n".join(block) +
        f"\n\nWrite a complete answer in at most {cfg['words']} words."}]
    # The SOP status is decided by CODE (sop_knowledge.match), never by the model:
    #   a failed order / error with NO approved SOP -> the fixed 'No approved SOP' message + observed log evidence,
    #       no model text at all (no steps, fixes, recommendations or guessed root cause);
    #   an approved SOP match -> the COMPLETE SOP entry is given to llama3.2, which writes the whole answer
    #       (diagnosis, root cause, the SOP's steps, impact); Python checks it while it streams (SopAnswerCheck).
    failed = [x for x in asked if x["o"]["last_error"]]
    q_sop = None if asked or intent == "data" else sop_knowledge.match(question)
    q_nosop = not asked and intent != "data" and not q_sop and is_error_text(question, snapshot)
    top = data_not_found(missing, snapshot) if missing else ""
    if (failed and any(not x["sop"] for x in failed)) or q_nosop:
        parts = [top.strip()] if top else []
        for x in failed:
            o = x["o"]
            parts.append(order_header(o, x["logs"], analytics.incidents_for(o, snapshot["incidents"]))
                         + "\n\n" + (sop_markdown(x["sop"]) if x["sop"] else no_sop_markdown(x["logs"], x["src"])))
        if q_nosop:
            parts.append(f"#### {NO_SOP_TITLE}\n\n{NO_SOP_TEXT}")
        yield "step", ("No approved SOP for this error - the answer is the SOP status and the observed evidence "
                       "(no AI steps)")
        yield "token", "\n\n---\n\n".join(parts)
        record(time.time() - t0, tools=len(evidence), instant=True)
        yield "meta", {"depth": "SOP check", "steps": len(evidence), "seconds": round(time.time() - t0, 1),
                       "model": "code"}
        return
    sop_list = [x["sop"] for x in failed if x["sop"]] or ([q_sop] if q_sop else [])
    sop_list = list({x["key"]: x for x in sop_list}.values())
    check = None
    if sop_list:                       # approved SOP: llama3.2 writes the answer FROM it, Python checks the answer
        keys = ", ".join(f"[SOP-{x['key']}]" for x in sop_list)
        final[-1]["content"] += (
            f"\n\nThe order's error is covered by the approved SOP {keys} (complete entry in the evidence). The "
            "order facts (order, failure point, ServiceNow, error) are already shown above your answer. Write the "
            "answer with these parts, using only the SOP entry and the evidence:\n"
            "**Diagnosis** - one or two sentences: what failed for this order, from the evidence.\n"
            f"**Root cause** - one or two sentences: the SOP's documented root cause {keys}, matched to this order.\n"
            f"**Troubleshooting and resolution steps** {keys} - ALL the SOP's approved steps, numbered, exactly as "
            "written, in order. No other step.\n"
            "**Impact** - one sentence.\n"
            "Keep it short. Never say 'Not in SOP'.")
        check = SopAnswerCheck(sop_list, "\n".join(f"{label}\n{result}" for label, result in evidence) + "\n" + question)
    yield "step", "Writing the answer"
    yield "sources", rag.sources(sorted(tools.knowledge.values(), key=lambda x: -x[0]))
    if sop_list:                       # the order facts (data, from Python) above the AI's answer
        parts = [top.strip()] if top else []
        parts += [order_header(x["o"], x["logs"], analytics.incidents_for(x["o"], snapshot["incidents"]))
                  for x in failed if x["sop"]]
        top = "\n\n".join(parts) + ("\n\n" if parts else "")
    elif tools.not_in_sop:
        top += not_in_sop_banner(tools.not_in_sop)
    if top:                                               # decided by code, always at the top of the answer
        yield "token", top
    answer, shown, buf = "", "", ""
    for piece in stream_full(final, cfg["answer_tokens"]):
        answer += piece
        if not check:
            shown += piece
            yield "token", piece
            continue
        buf += piece                                      # SOP case: the AI's answer line by line, checked
        while "\n" in buf:
            line, buf = buf.split("\n", 1)
            out = check.feed(line)
            if out:
                shown += out
                yield "token", out
    if check:
        out = check.feed(buf) if buf.strip() else ""
        if out:
            shown += out
            yield "token", out
        add = check.rest(heading=not check.shown_steps)   # approved steps the AI left out: never dropped
        if add:
            add = ("\n" if check.in_steps else "\n\n") + add
            shown += add
            yield "token", add
        demo_log("AI", check.summary(), console=False)    # the check is logged, not shown in the answer
    note = fact_check(shown, snapshot)
    if note:
        yield "token", note
    record(time.time() - t0, tools=len(evidence), corrected=bool(note),
           ok=not answer.startswith("AI model not reachable"))
    yield "meta", {"depth": level, "steps": len(evidence), "seconds": round(time.time() - t0, 1), "model": MODEL}
