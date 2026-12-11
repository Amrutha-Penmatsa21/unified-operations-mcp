from .. import correlation, policy
from .. import registry as R
from .base import Agent

INVESTIGATORS = ("splunk_detective", "code_investigator", "sop_agent", "historical_agent")
history_enabled, executor_enabled, updater_enabled = (policy.history_enabled, policy.executor_enabled,
                                                      policy.updater_enabled)


class CoordinatorPlan(Agent):
    id = "coordinator"
    doing = "deciding which specialised agents investigate this record (decision policy, checkpoint 1)"

    def skip_reason(self, state, ctx):
        return ""

    def run(self, state, ctx):
        t, c = state.get("ticket") or {}, state.get("classification") or {}
        plan, rules = policy.checkpoint1(t, c)
        for agent_id, p in plan.items():
            if p["run"] is False:
                ctx.skip(agent_id, p["why"])
        for rule in rules:
            ctx.event(self.id, "decision", f"Checkpoint 1 – {rule}", source="Decision policy")
        runs = [R.short(a) for a, p in plan.items() if p["run"] is True]
        cond = [R.short(a) for a, p in plan.items() if p["run"] == "conditional"]
        out = ("runs: " + ", ".join(runs) + (" · conditional: " + ", ".join(cond) if cond else "")
               + f" · {c.get('category') or 'category unknown'} · {policy.label(c)}")
        return {"plan": plan, "decision": {"label": policy.label(c), "plan_rules": rules},
                "findings": {self.id: {"plan": {a: p["run"] for a, p in plan.items()}, "label": policy.label(c)}},
                "_status": R.COMPLETED, "_output": out,
                "_detail": [f"{R.NAME[a]}: {'runs' if p['run'] is True else p['run']} - {p['why']}"
                            for a, p in plan.items()] + [f"Checkpoint 1: {r}" for r in rules]}


class CoordinatorCollect(Agent):
    id = "coordinator"
    doing = "combining the results of the investigation agents (decision policy, checkpoint 2)"

    def skip_reason(self, state, ctx):
        return ""

    def __call__(self, state, config):
        """Not a second agent: the Coordinator's second step (its status stays one line on the dashboard)."""
        ctx = config["configurable"]["ctx"]
        st = {a: ctx.agents[a]["status"] for a in INVESTIGATORS}
        done = [R.short(a) for a, s in st.items() if s == R.COMPLETED]
        gaps = [f"{R.short(a)} {s.lower()}: {ctx.agents[a].get('gap') or ctx.agents[a]['output']}"
                for a, s in st.items() if s in (R.FAILED, R.PARTIAL)]
        text = (f"results combined – {len(done)} agent(s) completed ({', '.join(done) or 'none'})"
                + (f"; gaps the RCA must report: {'; '.join(gaps)}" if gaps else "") + " → RCA Analyst")
        ctx.event(self.id, "route", text, source="Coordinator")
        d = policy.checkpoint2(state, ctx.inv)
        try:                                     # similar failures + deployment note (grouping only, Python)
            sig = correlation.signature((state.get("findings") or {}).get("splunk_detective"), state.get("ticket"))
            corr = correlation.correlate(sig, getattr(ctx.inv, "failed_at", None), ctx.inv.c["key"])
            d.update({k: corr[k] for k in ("signature", "failed_at", "group", "deployment")})
            d["rules"] = d["rules"] + corr["rules"]
        except Exception as e:                   # noqa: BLE001 - grouping is information only; never stop the workflow
            d["rules"] = d["rules"] + [f"Similar failures: not checked ({type(e).__name__})"]
        for rule in d["rules"]:
            ctx.event(self.id, "decision", f"Checkpoint 2 – {rule}", source="Decision policy")
        update = {"findings": {"coordinator_collect": {"completed": done, "gaps": gaps}},
                  "decision": dict(state.get("decision") or {}, **d)}
        plan = state.get("plan") or {}
        if (plan.get("ticket_executor") or {}).get("run") is True and not d["remediation"]["allowed"]:
            why = d["remediation"]["why"]
            ctx.skip("ticket_executor", why)
            update["plan"] = dict(plan, ticket_executor={"run": False, "why": why})
        with ctx.lock:
            ctx.agents[self.id]["detail"] = (list(ctx.agents[self.id]["detail"]) + [text]
                                             + [f"Checkpoint 2: {r}" for r in d["rules"]])
            ctx.agents[self.id]["output"] = (ctx.agents[self.id]["output"] + f" · checkpoint 2: {d['mode_text']}")
        ctx.inv.decision = update["decision"]
        if gaps and not ctx.inv.partial:
            ctx.inv.gaps = gaps
        return update
