import re

import ai_agent
import evidence_validator

from .. import policy
from .. import registry as R
from .base import Agent

PASSED, WARN, NOT_PASSED = "PASSED", "PASSED WITH WARNINGS", "NOT PASSED"
FACT_TOOLS = ("search_splunk_logs", "ticket_executor")            # the failure point / measured runbook facts


DESTRUCTIVE = re.compile(r"\b(delete|drop|truncate|purge|wipe|rm\s+-r|format\s+the|kill\s+-9|reset\s+--hard|"
                         r"force[- ]push|uninstall|decommission|destroy)\b", re.I)


def fix_steps(steps, ev, known_text):
    """-> (kept, removed): kept = [{text, refs, level}] that cite this order's evidence and name nothing unknown."""
    v = evidence_validator.validate({"observations": [x for x in steps or [] if isinstance(x, dict)][:4]}, ev,
                                    known_text)
    kept, removed = [], [(t, why.replace("mentions", "fix step mentions", 1)) for t, why in v["removed"]]
    for st in v["confirmed"] + v["unconfirmed"]:
        own = [r for r in st["refs"] if ev.items[r].get("tool") not in evidence_validator.HISTORY_TOOLS]
        if DESTRUCTIVE.search(st["text"]):
            removed.append((st["text"], "fix step would destroy data or force a change - not suggested"))
        elif not own:
            removed.append((st["text"], "fix step cites no evidence of this order"))
        else:
            kept.append({"text": st["text"], "refs": st["refs"], "level": st["level"]})
    order = {x.get("text"): n for n, x in enumerate(steps or []) if isinstance(x, dict)}
    kept.sort(key=lambda x: order.get(x["text"], 99))
    return kept, removed


def cap(fd, why):
    """Lower a VERIFIED root cause to PROBABLE (the rest of the findings stay as they are)."""
    rc = fd.get("root_cause")
    if not rc or rc.get("level") != evidence_validator.VERIFIED:
        return False
    fd["root_cause"] = dict(rc, level=evidence_validator.PROBABLE, status="likely", capped=why)
    fd["status"] = evidence_validator.PROBABLE
    return True


class RcaValidator(Agent):
    id = "rca_validator"
    doing = "checking every RCA statement against the evidence"

    def run(self, state, ctx):
        inv, ai = ctx.inv, state.get("rca") or {}
        fd = evidence_validator.validate(ai, inv.ev, inv.case_text())
        if ai:
            ctx.event(self.id, "check", ai_agent.check_line(fd), text=ai_agent.check_text(fd), source="Python")
        mode = ((state.get("findings") or {}).get("rca_analyst") or {}).get("mode")
        rc = fd.get("root_cause") or {}
        if rc and not any(inv.ev.items[r].get("tool") in FACT_TOOLS for r in rc.get("refs") or [] if r in inv.ev.items):
            if cap(fd, "the root cause does not cite this order's failure-point log line or a measured fact"):
                ctx.event(self.id, "check", "Root cause cites no log line of this order and no measured fact – "
                                            "PROBABLE, not VERIFIED", source="Python")
        if mode == policy.MODE_UNKNOWN and ai.get("suggested_fix"):
            kept, gone = fix_steps(ai["suggested_fix"], inv.ev, inv.case_text())
            fd["suggested_fix"] = kept
            fd["removed"] = list(fd.get("removed") or []) + gone
            ctx.event(self.id, "check", f"AI-suggested fix: {len(kept)} step(s) kept"
                                        + (f", {len(gone)} removed (" + "; ".join(w for _, w in gone) + ")"
                                           if gone else "") + " – for an engineer's review, never run automatically",
                      source="Python")
        if mode == policy.MODE_UNKNOWN and cap(fd, "unknown error – no approved SOP; probable cause to be confirmed"):
            ctx.event(self.id, "check", "Unknown error (no approved SOP) – the root cause is a PROBABLE cause, to be "
                                        "confirmed by an engineer", source="Decision policy")
        status = fd["status"]
        if inv.partial or not ai:
            verdict = NOT_PASSED
            why = inv.partial or ("insufficient evidence – no root cause can be given; what to collect is listed"
                                  if mode == policy.MODE_INSUFFICIENT else "no AI root cause was written")
        elif status == evidence_validator.VERIFIED:
            verdict, why = PASSED, "root cause VERIFIED by the evidence"
        elif status == evidence_validator.PROBABLE:
            verdict, why = WARN, ("unknown error – PROBABLE cause, to be confirmed by an engineer"
                                  if mode == policy.MODE_UNKNOWN else "root cause PROBABLE – AI inference, to be "
                                                                       "confirmed")
        else:
            verdict, why = NOT_PASSED, "no supported root cause (INSUFFICIENT EVIDENCE)"
        removed = len(fd["removed"])
        out = (f"{verdict} – {why} · {fd['refs_ok']} evidence reference(s) valid · {len(fd['confirmed'])} VERIFIED, "
               f"{len(fd['unconfirmed'])} PROBABLE fact(s)" + (f" · {removed} unsupported claim(s) removed"
                                                                if removed else ""))
        detail = [f"Removed: '{t[:100]}' – {w}" for t, w in fd["removed"]]
        val = {"verdict": verdict, "why": why, "status": status, "removed": removed, "mode": mode,
               "publishable": verdict in (PASSED, WARN)}
        ex = state.get("execution") or {}
        if ex.get("runbook") and ex.get("action"):     # the executor's facts are Python measurements, not AI text
            detail.append(f"Task Executor facts (measured by Python, not AI): {ex.get('action')} - "
                          + ("verified up" if ex.get("verified_up") else "NOT verified up"))
        return {"validation": dict(val, fd=fd), "findings": {self.id: val},
                "_status": R.COMPLETED, "_output": out, "_detail": detail}
