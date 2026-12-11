import os

import ai_agent

from .. import llm
from .. import policy
from .. import registry as R
from .base import Agent

SYSTEM = ("You are the RCA analyst of the IO operations team. Other agents collected the evidence for ONE failed IO "
          "order. Correlate it and write the RCA. Use ONLY the evidence lines given and cite their ids (E1, E2 ...). "
          "Never invent IDs, numbers, names, file names, line numbers, configuration values or times. Short, precise "
          "sentences.")
# SHORT RCA (24-Nov, for the demo on a CPU model): strong points only - a small prompt (the evidence is capped) and a
# short answer make the call several times faster. AI_WF_RCA_TOKENS / AI_WF_EVIDENCE_CHARS change the size.
RCA_TOKENS = int(os.getenv("AI_WF_RCA_TOKENS", "380"))
EVIDENCE_CHARS = int(os.getenv("AI_WF_EVIDENCE_CHARS", "2200"))
LINE_CHARS = 240
TASK = ("Write a SHORT RCA as JSON - only the strongest points, no repetition:\n"
        "- summary: 1 sentence, what failed and why\n"
        "- root_cause: the most probable root cause in 1 sentence, {text, evidence ids}\n"
        "- observations: at most 2 key facts the evidence shows, each {text, evidence ids}\n"
        "- impact: 1 short sentence\n"
        "- unverified: at most 1 thing the evidence does NOT prove yet\n"
        "- next_steps: at most 2 things an engineer should check next\n"
        "{fixes}"
        "History lines (similar failures) are not evidence for this order: never base the root cause on them alone.")
TASK_UNKNOWN = ("This error has NO approved SOP and NO approved runbook. Write a SHORT diagnosis as JSON - only the "
                "strongest points:\n"
                "- summary: 1 sentence, what failed and the probable reason\n"
                "- root_cause: the most PROBABLE cause in 1 sentence, {text, evidence ids}; base it on the failure-point "
                "log line (the ERROR line, exception or stack trace) of THIS order\n"
                "- observations: at most 2 key facts the evidence shows, each {text, evidence ids}\n"
                "- impact: 1 short sentence\n"
                "- unverified: at most 1 thing the evidence does NOT prove yet\n"
                "- next_steps: at most 3 checks an engineer should make to confirm the cause\n"
                "- suggested_fix: up to 4 steps an engineer could take to FIX the probable cause, using your own "
                "engineering knowledge and THIS order's evidence - safest first (checks and low-risk changes before "
                "restarts or configuration changes); each {text, evidence ids} citing the log or code line the step "
                "addresses; never delete, drop or wipe data. They are reviewed by an engineer, never run automatically\n"
                "- recommendations and preventive_actions: empty lists\n"
                "History lines (similar failures) are not evidence for this order: never base the cause on them.")
FIX_TOKENS = int(os.getenv("AI_WF_FIX_TOKENS", "200"))   # extra answer room for the fix steps (unknown errors)
FIXES_SOP = ("- recommendations: at most 2 next actions (the approved SOP steps are added separately; do not repeat "
             "them)\n- preventive_actions: at most 1 action\n")
_STMT = ai_agent._STMT
SCHEMA = {"type": "object", "properties": {
    "summary": {"type": "string"}, "observations": {"type": "array", "items": _STMT}, "root_cause": _STMT,
    "impact": {"type": "string"}, "recommendations": {"type": "array", "items": {"type": "string"}},
    "preventive_actions": {"type": "array", "items": {"type": "string"}},
    "unverified": {"type": "array", "items": {"type": "string"}},
    "next_steps": {"type": "array", "items": {"type": "string"}}},
    "required": ["summary", "observations", "root_cause", "impact", "recommendations", "preventive_actions"]}
# unknown errors only (27-Nov): the same RCA + the AI-suggested fix steps
SCHEMA_UNKNOWN = {"type": "object", "properties": dict(SCHEMA["properties"],
                                                       suggested_fix={"type": "array", "items": _STMT}),
                  "required": SCHEMA["required"] + ["suggested_fix"]}
ORDER = ["search_splunk_logs", "ticket_executor", "search_sop_knowledge", "get_servicenow_incidents", "get_source_code",
         "get_order_history", "find_similar_failures"]      # priority when the evidence budget is reached


def evidence_block(ev, cited, limit=None, budget=None):
    """Evidence lines, most important first (code lines the code agent cited first of all), each line shortened, at
    most 'budget' characters in all. Every line keeps its evidence id; the validator checks against ALL evidence."""
    items = sorted(ev.items.values(), key=lambda x: (ORDER.index(x["tool"]) if x["tool"] in ORDER else 9,
                                                       x["id"] not in cited, int(x["id"][1:])))
    out, used = [], 0
    for x in items:
        text = " ".join(x["text"].split())
        cap = (limit if (limit and x["tool"] == "get_source_code" and x["id"] not in cited) else
               int(LINE_CHARS * 1.5) if x["id"] in cited else LINE_CHARS)
        if len(text) > cap:
            text = text[:cap] + " ..."
        line = f"[{x['id']}] {text}"
        if budget and used + len(line) > budget and out:
            continue                                    # does not fit: leave it out, smaller lines may still fit
        out.append(line)
        used += len(line)
    return out


class RcaAnalyst(Agent):
    id = "rca_analyst"
    doing = "combining the evidence of all agents and writing the RCA"

    def run(self, state, ctx):
        inv, f = ctx.inv, state.get("findings") or {}
        code = f.get("code_investigator") or {}
        sop = inv.case.get("sop") or inv.c["sop"]
        code_ok = bool(code.get("ok")) and ai_agent.CODE_DIAGNOSIS_NO_SOP
        runbook = bool((state.get("execution") or {}).get("runbook"))      # an approved runbook acted / checked
        decided = (state.get("decision") or {}).get("rca_mode")
        mode = self.mode(sop, runbook, decided)
        if mode == policy.MODE_INSUFFICIENT or (not decided and not sop and not code_ok and not runbook):
            why = ("insufficient evidence – no approved SOP or runbook, no log lines and no source code for this order"
                   if decided else "no approved SOP and no source-code evidence")
            ctx.event(self.id, "nosop", f"{why[0].upper() + why[1:]} – the AI is not asked to write a root cause or "
                                        f"fixes; the answer shows what was tried and what to collect", source="Python")
            return {"rca": {}, "findings": {self.id: {"written": False, "mode": mode}}, **self.mode_used(state, mode),
                    "_status": R.COMPLETED,
                    "_output": f"no AI root cause – {why} (rule)"}
        c = state.get("classification") or {}
        head = (inv.case_text() + f"\nCLASSIFICATION: {c.get('category')} ("
                + (f"SOP-{c['sop_key']}" if c.get("sop_key") else "no approved SOP") + ")")
        cited = set()
        reading = []
        for key, label in (("where", "Where it failed"), ("code_explanation", "What the code does")):
            st = code.get(key) or {}
            if st.get("text"):
                cited.update(str(x).upper() for x in st.get("evidence") or [])
                reading.append(f"{label}: {st['text']} [{', '.join(st.get('evidence') or [])}]")
        gaps = getattr(inv, "gaps", None) or []
        task = (TASK_UNKNOWN if mode == policy.MODE_UNKNOWN else
                TASK.replace("{fixes}", FIXES_SOP if sop or runbook else ai_agent.FIXES_NO_SOP))
        if mode == policy.MODE_UNKNOWN:
            ctx.event(self.id, "decision", "Unknown error (no approved SOP) – the AI writes the PROBABLE cause, "
                                           "suggested checks and a suggested fix for an engineer to review (never run "
                                           "automatically)", source="Decision policy")
        schema, tokens = ((SCHEMA_UNKNOWN, RCA_TOKENS + FIX_TOKENS) if mode == policy.MODE_UNKNOWN else
                          (SCHEMA, RCA_TOKENS))

        def messages(limit):
            body = head + "\n\nEVIDENCE (collected by the agents):\n" + "\n".join(
                evidence_block(inv.ev, cited, limit, EVIDENCE_CHARS))
            if reading:
                body += "\n\nSOURCE CODE INVESTIGATOR'S READING (AI, checked later):\n" + "\n".join(reading)
            if gaps:
                body += "\n\nGAPS (agents that could not finish):\n" + "\n".join(gaps)
            return [{"role": "system", "content": SYSTEM}, {"role": "user", "content": body + "\n\n" + task}]
        msgs = None
        for limit in (200, 120):                     # make room: shorten code the code agent did not cite
            msgs = messages(limit)
            if ai_agent._room(msgs) >= tokens:
                break
        ai, info = llm.ask(ctx, self.id, "writing the RCA", msgs, schema, tokens,
                           ai_agent.FINAL_TIMEOUT, schema["required"])
        for key in ("where", "code_explanation"):    # the code agent's reading goes to the validator with the RCA
            if code.get(key):
                ai[key] = code[key]
        rc = (ai.get("root_cause") or {}).get("text") or ""
        return {"rca": ai, "findings": {self.id: {"written": True, "mode": mode}}, **self.mode_used(state, mode),
                "_status": R.COMPLETED,
                "_output": f"RCA written from {len(inv.ev.items)} evidence lines ({info['seconds']} s)"
                           + (f" · root cause: {rc[:150]}" if rc else ""),
                "_detail": [f"Summary: {ai.get('summary') or ''}", f"Root cause (AI, to be validated): {rc}"]}

    @staticmethod
    def mode(sop, runbook, decided):
        """The RCA mode used: the SOP and the runbook's measured facts first (as before); otherwise the Decision
        Agent's decision (unknown / insufficient). Without a decision (older callers) -> None: the old rule."""
        if sop:
            return policy.MODE_KNOWN
        if runbook:
            return policy.MODE_RUNBOOK
        if not decided:
            return None
        return policy.MODE_INSUFFICIENT if decided == policy.MODE_INSUFFICIENT else policy.MODE_UNKNOWN

    @staticmethod
    def mode_used(state, mode):
        """The decision record follows the mode really used (e.g. the runbook was allowed, but the Task Executor's
        AI found that no runbook fits -> the RCA is written as an unknown error)."""
        d = state.get("decision") or {}
        if not mode or not d or d.get("rca_mode") == mode:
            return {}
        rule = (f"RCA mode {mode} (was {d.get('rca_mode')}): "
                + ("no runbook acted - investigated as an unknown error" if mode == policy.MODE_UNKNOWN else
                   "set by the evidence available to the RCA"))
        return {"decision": dict(d, rca_mode=mode, mode_text=policy.MODE_TEXT[mode],
                                 rules=list(d.get("rules") or []) + [rule])}
