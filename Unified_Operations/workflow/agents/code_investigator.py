"""
5. SOURCE CODE INVESTIGATOR AGENT - traces the runtime error into the application source code. Python + LLM.

Runs only when the Splunk Log Detective found the DEPLOYED COMMIT (gitCommit) and an exception: without the running
version, the code read could differ from what ran (Coordinator rule).
  Python   code_intelligence + github_client (read only, nothing is executed): the methods of the stack-trace frames
           at the deployed commit, the configuration keys these classes read, and the commits that changed them.
           GitHub not reachable the first time -> LangGraph runs the agent once more.
  LLM      ONE call: where exactly it failed and what that code does, in relation to the runtime error - each
           statement citing the evidence ids it is based on. The RCA Validator checks every file, line, method and
           configuration key it names against the evidence.
"""
import ai_agent
import code_intelligence

from .. import llm
from .. import registry as R
from ..context import RetryableSourceError
from .base import Agent

SYSTEM = ("You are a senior Java engineer investigating ONE failed IO order. Use ONLY the evidence lines given (Splunk "
          "runtime evidence and source code at the deployed commit). Reply with JSON:\n"
          "- where: the exact place it failed - class, method, file and line as the evidence shows them\n"
          "- code_explanation: what that code does and how it explains the runtime error (configuration and commits "
          "too, if the evidence shows them)\n"
          "Each is {text, evidence} where evidence = the ids (E1, E2 ...) of the lines it is based on. 1-2 sentences "
          "each. Never invent file names, line numbers, methods, values or commits.")
_STMT = {"type": "object", "properties": {"text": {"type": "string"},
                                          "evidence": {"type": "array", "items": {"type": "string"}}},
         "required": ["text", "evidence"]}
SCHEMA = {"type": "object", "properties": {"where": _STMT, "code_explanation": _STMT},
          "required": ["where", "code_explanation"]}


class SourceCodeInvestigator(Agent):
    id = "code_investigator"
    doing = "reading the source code at the deployed commit (GitHub, read only)"

    def skip_reason(self, state, ctx):
        why = super().skip_reason(state, ctx)
        if why:
            return why
        s = (state.get("findings") or {}).get("splunk_detective") or {}
        if not s.get("ok"):
            return "no Splunk evidence to trace into the code"
        if not (s.get("exception") or s.get("has_stack")):
            return "the logs show no exception to trace into the code"
        if not s.get("git_commit"):
            return "the logs do not say which version was deployed – the code read could differ from what ran"
        if not code_intelligence.repo_config(s.get("application")):
            return f"no source repository configured for application '{s.get('application') or 'unknown'}'"
        return ""

    def keeps_evidence(self, ctx):
        return bool((ctx.inv.case.get("code") or {}).get("ok"))

    def run(self, state, ctx):
        res = ctx.tool(self.id, "get_source_code")
        code = ctx.inv.case.get("code") or {}
        if code.get("error") == "unavailable" and ctx.attempts.get(self.id, 0) < 2:
            with ctx.lock:                       # the failed attempt's lines are not kept as evidence
                for i in res["ids"]:
                    ctx.inv.ev.items.pop(i, None)
                if res in ctx.inv.ev.results:
                    ctx.inv.ev.results.remove(res)
            raise RetryableSourceError(res["summary"])
        if not code.get("ok"):
            return {"findings": {self.id: {"ok": False, "why": res["summary"]}}, "_status": R.FAILED,
                    "_output": res["summary"]}
        splunk_ids = [i for i, x in ctx.inv.ev.items.items() if x["tool"] == "search_splunk_logs"]
        lines = [f"[{i}] {ctx.inv.ev.items[i]['text']}" for i in splunk_ids + res["ids"]]
        msgs = [{"role": "system", "content": SYSTEM},
                {"role": "user", "content": ctx.inv.case_text() + "\n\nEVIDENCE:\n" + "\n".join(lines)}]
        while ai_agent._room(msgs) < 300 and len(lines) > 2:          # keep it in the model's context
            lines.pop()
            msgs[1]["content"] = ctx.inv.case_text() + "\n\nEVIDENCE:\n" + "\n".join(lines)
        data, _ = llm.ask(ctx, self.id, "tracing the error into the code", msgs, SCHEMA, 300, None,
                          ["where", "code_explanation"])
        n = len([f for f in code["findings"] if f["kind"] in ("code", "search")])
        where = (data.get("where") or {}).get("text") or ""
        out = (f"{n} code location(s) at {code['ref_kind']} commit {code['ref'][:7]}"
               + (", configuration" if any(f["kind"] == "config" for f in code["findings"]) else "")
               + (f" · {where[:140]}" if where else ""))
        return {"findings": {self.id: {"ok": True, "where": data.get("where"),
                                       "code_explanation": data.get("code_explanation"),
                                       "ref": code["ref"][:7], "locations": n}},
                "_status": R.COMPLETED, "_output": out,
                "_detail": [f"Where (AI): {where}",
                            f"What the code does (AI): {(data.get('code_explanation') or {}).get('text') or ''}"]}
