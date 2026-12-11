"""
BASE of every agent: one LangGraph node with its own identity, status, record and error handling.

    status   Running while it works, then Completed / Partial / Failed / Skipped (never left Running)
    record   every step goes into the timeline tagged with the agent's name (dashboard + demo log)
    errors   - a data source that fails the first time -> RetryableSourceError -> LangGraph runs the agent again
               (RetryPolicy in graph.py); the second failure is recorded and the workflow goes on (Partial / Failed)
             - the AI server cannot be reached before ANY model call worked -> the whole investigation stops and
               ai_agent tries again in a few minutes (as the single agent did)
             - any other problem in one agent -> that agent is Failed, the other agents go on
"""
import requests

import ai_agent

from .. import registry as R
from ..context import RetryableSourceError


class Agent:
    id = ""                          # registry id
    doing = ""                       # what it does, for the 'started' line

    def __call__(self, state, config):
        ctx = config["configurable"]["ctx"]
        why = self.skip_reason(state, ctx)
        if why:
            if ctx.agents[self.id]["status"] != R.SKIPPED:      # the Coordinator may have recorded it already
                ctx.skip(self.id, why)
            return {"status": {self.id: R.SKIPPED}, "findings": {self.id: {"skipped": why}}}
        ctx.attempt(self.id)
        ctx.start(self.id, self.doing)
        try:
            update = self.run(state, ctx) or {}
        except RetryableSourceError:
            ctx.agents[self.id]["status"] = R.PENDING
            ctx.event(self.id, "retry", "a data source failed – LangGraph runs this agent once more", source="Agent")
            raise
        except requests.exceptions.ConnectionError:
            if not ctx.llm_ok():
                ctx.finish(self.id, R.FAILED, "the AI server could not be reached")
                raise
            return self._failed(ctx, "the AI server could not be reached", partial=True)
        except (requests.RequestException, ai_agent.BadAnswer, ai_agent.OutOfRoom, ai_agent.OutOfBudget) as e:
            reason = ("an AI call took longer than its time limit" if isinstance(e, requests.exceptions.Timeout) else
                      "the AI server answered with an error" if isinstance(e, requests.RequestException) else
                      "the AI answer was cut or incomplete twice" if isinstance(e, ai_agent.BadAnswer) else
                      "the evidence did not fit the model's context" if isinstance(e, ai_agent.OutOfRoom) else
                      f"all {ai_agent.MAX_LLM_CALLS} LLM calls were used")
            return self._failed(ctx, reason, partial=True)
        except Exception as e:                       # noqa: BLE001 - one agent must never stop the others
            return self._failed(ctx, f"{type(e).__name__}: {e}")
        status = update.pop("_status", R.COMPLETED)
        output = update.pop("_output", "")
        detail = update.pop("_detail", [])
        ctx.finish(self.id, status, output, detail, gap=update.pop("_gap", None))
        update["status"] = {self.id: status}
        return update

    def _failed(self, ctx, reason, partial=False):
        ctx.finish(self.id, R.PARTIAL if partial and self.keeps_evidence(ctx) else R.FAILED, reason)
        return {"status": {self.id: ctx.agents[self.id]["status"]}, "findings": {self.id: {"error": reason}}}

    def keeps_evidence(self, ctx):
        """Partial = the agent's evidence was collected, only its AI step failed."""
        return False

    def skip_reason(self, state, ctx):
        """Text = the agent is not needed for this record (decided by the Coordinator's plan)."""
        p = (state.get("plan") or {}).get(self.id)
        if p is not None and p.get("run") is False:
            return p.get("why") or "not needed for this record"
        return ""

    def run(self, state, ctx):
        raise NotImplementedError
