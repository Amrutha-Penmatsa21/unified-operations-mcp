from datetime import datetime, timedelta, timezone

import runbooks

from .. import llm
from .. import registry as R
from .base import Agent

TOOL = "ticket_executor"
IST = timezone(timedelta(hours=5, minutes=30))
SYSTEM = ("You are the Task Executor of the IO operations team. Read the ticket and choose the ONE approved runbook "
          "that fits it, or NONE if none clearly fits. You cannot run anything yourself and you cannot change a "
          "runbook. Reply with JSON: runbook (an id from the list, or NONE) and reason (one sentence).")


def _now():
    return datetime.now(IST).strftime("%H:%M:%S")


def _facts(h):
    return (f"port {h['url'].split('//')[1].split('/')[0]} {'open' if h['port_open'] else 'closed'}, HTTP "
            + (f"{h['http_status']} from {h['http_detail']}" if h["http_status"] else f"no answer ({h['http_detail']})")
            + (f", container {h['container']}" if h.get("container") else ""))


class TicketExecutor(Agent):
    id = "ticket_executor"
    doing = "choosing the approved runbook for this failure and running its fixed steps"

    def keeps_evidence(self, ctx):
        return True

    def evidence(self, ctx, text):
        with ctx.lock:
            eid = ctx.inv.ev.add(TOOL, "Task Executor (runbook, Python checks)", text)
        ctx.event(self.id, "action", text, source="Runbook")
        return eid

    def run(self, state, ctx):
        t, c = state.get("ticket") or {}, state.get("classification") or {}
        cands = [rb for rb in (runbooks.get(i) for i in c.get("runbooks") or []) if rb]
        if not cands:
            return {"_status": R.SKIPPED, "_output": "no approved runbook for this failure"}
        s = (state.get("findings") or {}).get("splunk_detective") or {}
        ticket = (f"Incident {t.get('incident') or '-'}: {t.get('short_description') or '-'}\n"
                  f"Description: {(t.get('description') or '-')[:300]}\nOrder error: {(t.get('error') or '')[:300]}\n"
                  f"Failing step (Splunk): {s.get('failure') or '-'} {s.get('exception') or ''}")
        options = "\n".join(f"- {rb['id']}: {rb['title']} - use when: {rb['when']}" for rb in cands)
        ids = [rb["id"] for rb in cands] + ["NONE"]
        data, _ = llm.ask(ctx, self.id, "choosing the approved runbook",
                          [{"role": "system", "content": SYSTEM},
                           {"role": "user", "content": f"TICKET:\n{ticket}\n\nAPPROVED RUNBOOKS:\n{options}"}],
                          {"type": "object", "properties": {"runbook": {"type": "string", "enum": ids},
                                                            "reason": {"type": "string"}},
                           "required": ["runbook", "reason"]}, 90, None, ["runbook", "reason"])
        choice, reason = data.get("runbook"), str(data.get("reason") or "")[:200]
        rb = next((r for r in cands if r["id"] == choice), None)
        ex = {"runbook": None, "reason": reason, "action": None, "verified_up": False, "resolve_allowed": False}
        state_out = {"execution": ex, "findings": {self.id: {"runbook": choice}}}
        if not rb:
            ctx.event(self.id, "decision", f"AI chose no runbook – {reason}", source="LLM")
            return dict(state_out, _status=R.COMPLETED, _output=f"no approved runbook fits this failure – {reason}")
        ex.update(runbook=rb["id"], title=rb["title"], steps=rb["steps"], target=rb["target"])
        ctx.event(self.id, "decision", f"AI chose runbook {rb['id']} – {reason}", source="LLM")
        if not rb.get("auto"):
            return dict(state_out, _status=R.SKIPPED,
                        _output=f"{rb['id']} needs a human approval before it runs – not run automatically")
        target = rb["target"]
        before = runbooks.health(target)
        ex["precheck"] = before
        self.evidence(ctx, f"PRE-CHECK {_now()} IST {target.get('expect')} at {target['host']}:{target['port']}: "
                           f"{'UP' if before['up'] else 'DOWN'} - {_facts(before)}")
        if before["up"]:
            ex.update(action="none", verified_up=True, already_up=True)
            return dict(state_out, _status=R.COMPLETED,
                        _output=f"{rb['id']}: {target.get('expect')} is already up – no action taken")
        ok, cmd, out = runbooks.restart(target)
        ex.update(action=cmd, action_ok=ok, action_output=out, action_at=_now())
        self.evidence(ctx, f"ACTION {_now()} IST runbook {rb['id']}: {cmd} -> {'OK' if ok else 'FAILED'}"
                           + (f" ({out[:120]})" if out and not ok else ""))
        if not ok:
            return dict(state_out, _status=R.FAILED, _output=f"{rb['id']}: '{cmd}' failed – {out[:120]}")
        up, waited, after, checks = runbooks.wait_until_up(target, rb.get("verify_timeout_s", 90))
        ex.update(verified_up=up, verify=after, verify_seconds=waited, verify_checks=checks,
                  resolve_allowed=bool(up and rb.get("resolve_on_success")), close_code=rb.get("close_code"))
        self.evidence(ctx, f"VERIFY {_now()} IST {target.get('expect')} {'UP' if up else 'STILL DOWN'} after "
                           f"{waited:.0f} s ({checks} check(s)) - {_facts(after)}")
        if not up:
            return dict(state_out, _status=R.FAILED,
                        _output=f"{rb['id']}: {cmd} ran, but {target.get('expect')} is still down after {waited:.0f} s")
        return dict(state_out, _status=R.COMPLETED,
                    _output=f"{rb['id']}: {cmd} – {target.get('expect')} verified UP after {waited:.0f} s "
                            f"({_facts(after)})")
