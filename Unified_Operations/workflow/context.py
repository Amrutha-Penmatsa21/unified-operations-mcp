"""
The RUN CONTEXT of one investigation: the objects every agent works on, shared safely between agents that run in
parallel (LangGraph runs the Splunk, SOP and historical agents at the same time, in threads).

  inv      the Investigation of ai_agent.py: the order (case file), the evidence (E1, E2 ...), the timeline (Flow) and
           the use of the model - the SAME objects the single agent used, so the answer, the RCA PDF and the
           dashboard work unchanged
  agents   the status of every agent (Pending / Running / Completed / Skipped / Failed / Partial), its output and
           timing - saved with the timeline, shown live on the dashboard's AI Agent page

The LangGraph state (workflow/state.py) carries what the agents hand to each other (ticket, classification, plan,
findings, RCA, validation); this context carries the large objects (logs, code, evidence) and the live record.
"""
import threading
import time

import investigation_tools as tools

from . import registry as R


class RetryableSourceError(Exception):
    """A data source (Splunk, GitHub ...) failed on the first attempt: LangGraph runs the agent once more."""


def _now():
    import ai_agent                        # late import: ai_agent imports this package
    return ai_agent._now()


class RunContext:
    def __init__(self, inv):
        self.inv = inv
        self.lock = threading.RLock()
        self.agents = R.initial()
        self.parents = R.initial_parents()  # the 6 parent agents (27-Nov): status rolled up from their specialists
        self.attempts = {}
        inv.f.agents = self.agents          # saved with the timeline (Flow.to_dict)
        inv.f.parents = self.parents
        add = inv.ev.add

        def locked_add(*a, **k):            # evidence ids E1, E2 ... stay unique when agents run in parallel
            with self.lock:
                return add(*a, **k)
        inv.ev.add = locked_add

    # ---------------------------------------------------------------- the live record
    def event(self, agent_id, kind, short, text=None, source=""):
        """One line in the timeline, tagged with the agent that did it."""
        import ai_agent
        name = R.NAME.get(agent_id, "Workflow")
        with self.lock:                     # one line at a time, also in the terminal (agents run in parallel)
            self.inv.f.add(kind, short, text=f"[{name}] {text or short}", source=source, agent=agent_id)
            ai_agent.say(f"{R.short(agent_id) if agent_id in R.NAME else 'Workflow'}: {text or short}")

    def start(self, agent_id, doing):
        with self.lock:
            a = self.agents[agent_id]
            a.update(status=R.RUNNING, started=a["started"] or _now(), t0=time.time())
        self.event(agent_id, "agent_start", f"started – {doing}", source="Agent")
        self.progress(f"{R.NAME[agent_id]}: {doing} …")

    def finish(self, agent_id, status, output, detail=None, gap=None):
        with self.lock:
            a = self.agents[agent_id]
            secs = round(time.time() - a.pop("t0"), 1) if a.get("t0") else 0.0
            a.update(status=status, finished=_now(), seconds=secs, output=output, detail=list(detail or []),
                     gap=gap or (output if status in (R.FAILED, R.PARTIAL) else ""))
        self.event(agent_id, "agent_done", f"{status.lower()} – {output}",
                   text=f"{status}: {output}" + (f" ({secs} s)" if secs else ""), source="Agent")
        self.progress()

    def skip(self, agent_id, why):
        with self.lock:
            self.agents[agent_id].update(status=R.SKIPPED, finished=_now(), seconds=0.0, output=why)
        self.event(agent_id, "agent_skip", f"skipped – {why}", text=f"Skipped: {why}", source="Coordinator")

    # ---------------------------------------------------------------- parent agents (Python only)
    def parent_start(self, pid):
        with self.lock:
            p = self.parents[pid]
            p.update(status=R.RUNNING, started=p["started"] or _now(), t0=time.time())
        kids = ", ".join(R.short(a) for a in R.CHILDREN[pid])
        self.event(pid, "parent_start", f"started – {kids}", source="Parent agent")

    def parent_finish(self, pid):
        """Roll the specialists' statuses up into the parent's status and one result line."""
        with self.lock:
            p = self.parents[pid]
            kids = {a: self.agents[a]["status"] for a in R.CHILDREN[pid]}
            status = R.rollup(kids.values())
            secs = round(time.time() - p.pop("t0"), 1) if p.get("t0") else 0.0
            out = " · ".join(f"{R.short(a)} {s.lower()}" for a, s in kids.items())
            p.update(status=status, finished=_now(), seconds=secs, output=out)
        self.event(pid, "parent_done", f"{status.lower()} – {out}", text=f"{status}: {out} ({secs} s)",
                   source="Parent agent")
        self.progress()
        return status

    def parent_skip(self, pid, why):
        with self.lock:
            if self.parents[pid]["status"] not in (R.PENDING, R.RUNNING):
                return
            self.parents[pid].update(status=R.SKIPPED, finished=_now(), seconds=0.0, output=why)
            self.parents[pid].pop("t0", None)

    def progress(self, now=None):
        with self.lock:
            self.inv.save_progress(now)

    # ---------------------------------------------------------------- tools (read only, investigation_tools.py)
    def tool(self, agent_id, name, query=None):
        """Run one approved read-only tool for this order; the result keeps its evidence ids."""
        res = tools.run(name, self.inv.case, self.inv.ev, query)
        self.inv.tool_path.append(name)
        with self.lock:
            self.inv.f.sources[res["label"]] = {"name": res["label"], "queried": True,
                                                "status": "ok" if res["ok"] else "error", "count": res["count"],
                                                "ref": res["source"], "t": _now(), "what": res["summary"],
                                                "short": res["summary"]}
        self.event(agent_id, "tool", f"{res['label']}: {res['summary']}",
                   text=f"Tool {name}" + (f"(query='{query}')" if query else "") + f" on {res['source']}: "
                        f"{res['summary']} ({res['count']} record(s), {res['seconds']} s, evidence "
                        f"{', '.join(res['ids']) or 'none'})", source=res["source"])
        return res

    def attempt(self, agent_id):
        """How many times this agent has started (LangGraph RetryPolicy runs it again after a source error)."""
        with self.lock:
            self.attempts[agent_id] = self.attempts.get(agent_id, 0) + 1
            return self.attempts[agent_id]

    def llm_ok(self):
        return any(x.get("ok") for x in self.inv.f.llm)
