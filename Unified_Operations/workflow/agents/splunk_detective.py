"""
4. SPLUNK LOG DETECTIVE AGENT - the order's logs in Splunk (index main, by Order ID), read only. Python only.

Uses the existing tool search_splunk_logs (splunk_client + error_analyzer): failure point (service / operation),
error code, exception, the stack trace (file / class / method / line), warnings before the failure, retries, and
the deployed version (appVersion, gitCommit) - pure parsing, nothing guessed. Every line becomes evidence (E1 ...).
The interpretation is left to the RCA Analyst, which sees the evidence of all agents together.
"""
from .. import registry as R
from ..context import RetryableSourceError
from .base import Agent


class SplunkLogDetective(Agent):
    id = "splunk_detective"
    doing = "searching Splunk for this order's logs, exception and stack trace"

    def run(self, state, ctx):
        res = ctx.tool(self.id, "search_splunk_logs")
        if not res["ok"]:
            if ctx.attempts.get(self.id, 0) < 2:
                raise RetryableSourceError(res["summary"])
            return {"findings": {self.id: {"ok": False}}, "_status": R.FAILED, "_output": res["summary"]}
        a, f = ctx.inv.case.get("analysis") or {}, res["facts"]
        loc = a.get("location") if a.get("has_stack") else None
        found = {"ok": True, "lines": res["count"], "live": f.get("live"), "failure": f.get("failure"),
                 "error_code": f.get("code"), "exception": f.get("exception"), "has_stack": bool(a.get("has_stack")),
                 "location": f"{loc['file']}:{loc['line']}" if loc else None, "application": a.get("application"),
                 "git_commit": a.get("gitCommit"), "app_version": a.get("appVersion"),
                 "retries": (a.get("retries") or {}).get("attempts") or (a.get("retries") or {}).get("loop")}
        parts = [f"{res['count']} log lines"]
        if found["failure"]:
            parts.append(f"failed at {found['failure']}" + (f" ({found['error_code']})" if found["error_code"] else ""))
        if found["exception"]:
            parts.append(found["exception"].rsplit(".", 1)[-1])
        parts.append(f"stack trace → {found['location']}" if loc else "no stack trace")
        if found["git_commit"]:
            parts.append(f"deployed commit {found['git_commit'][:7]}")
        status, gap = R.COMPLETED, None
        if not res["count"]:
            status, parts, gap = R.PARTIAL, ["no log lines found for this order"], "no log lines found for this order"
        elif not found["live"]:
            status, gap = R.PARTIAL, "Splunk not reachable – a local copy of the logs was used"
            parts.append("Splunk not reachable – local copy of the logs used")
        detail = [ctx.inv.ev.items[i]["text"][:200] for i in res["ids"][:4]]
        return {"findings": {self.id: found}, "_status": status, "_output": " · ".join(parts), "_detail": detail,
                "_gap": gap}
