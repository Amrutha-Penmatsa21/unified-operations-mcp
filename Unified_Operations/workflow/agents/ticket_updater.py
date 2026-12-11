"""
ServiceNow Ticket Updater Agent.

Preserves the existing Unified Operations workflow:

- Uses validated investigation findings.
- Writes one work note per investigation.
- Checks AI-generated incident references.
- Prevents unsupported remediation claims.
- Verifies work notes after writing.
- Moves New incidents to In Progress.
- Resolves only after verified approved remediation.
- Preserves the original SnowClient by default.

Phase 7 MCP integration:

USE_SERVICENOW_MCP_WRITE=false:
    Existing SnowClient.

USE_SERVICENOW_MCP_WRITE=true:
    ServiceNow MCP compatibility bridge.

MCP resolution remains unavailable.
"""

import json
import os
import re
from datetime import datetime, timedelta, timezone

from langchain_core.messages import (
    HumanMessage,
    SystemMessage,
    ToolMessage,
)
from langchain_core.tools import StructuredTool
from pydantic import BaseModel, Field

from snow_table_client import SnowClient, SnowError, work_notes
from mcp_integration.servicenow_write_bridge import (
    ServiceNowMCPWriteClient,
)

import incident_match

from .. import llm
from .. import policy
from .. import registry as R
from .base import Agent


IST = timezone(timedelta(hours=5, minutes=30))
IN_PROGRESS = "In Progress"
MAX_TURNS = 3
NUM_PREDICT = 160

CLAIM = re.compile(
    r"\b(restarted|has been (?:fixed|resolved|restored)|"
    r"is (?:now )?(?:up|running|restored)|fixed)\b",
    re.I,
)

SYSTEM = (
    "You are the ServiceNow Updater of the IO operations team. "
    "The investigation is finished and validated; the work note "
    "is prepared from it. Call write_work_note with a 1-2 sentence "
    "summary for the engineers: what failed and why. "
    "Use ONLY the facts below - no new facts, "
    "no other incident numbers. {resolve}"
)


# ============================================================
# MCP BACKEND SELECTION
# ============================================================

def get_ticket_client():
    """
    Select the ServiceNow backend.

    Default:
        Existing SnowClient.

    Optional:
        ServiceNow MCP compatibility bridge.
    """

    enabled = (
        os.getenv(
            "USE_SERVICENOW_MCP_WRITE",
            "false"
        ).strip().lower() == "true"
    )

    if enabled:
        return ServiceNowMCPWriteClient()

    return SnowClient()


# ============================================================
# TOOL ARGUMENT SCHEMAS
# ============================================================

class NoteArgs(BaseModel):
    summary: str = Field(
        description=(
            "1-2 sentences for the engineers: "
            "what failed and why"
        )
    )


class NoteResolveArgs(NoteArgs):
    resolution_notes: str = Field(
        description=(
            "What the automated action did and how "
            "it was verified, in 1-2 sentences"
        )
    )


def _text(x, n=400):
    return " ".join(str(x or "").split())[:n]


# ============================================================
# TICKET UPDATER AGENT
# ============================================================

class TicketUpdater(Agent):

    id = "ticket_updater"

    doing = (
        "writing the validated investigation "
        "to the incident's work notes"
    )

    def keeps_evidence(self, ctx):
        return False

    # ========================================================
    # AGENT CONTEXT
    # ========================================================

    def context(self, state, ctx):

        t = state.get("ticket") or {}
        v = state.get("validation") or {}

        fd = v.get("fd") or {}
        ex = state.get("execution") or {}

        hist = (
            (getattr(ctx.inv, "hist_incidents", None) or {})
            .get("items") or []
        )

        rc = fd.get("root_cause") or {}

        mode = (
            (state.get("decision") or {})
            .get("rca_mode")
        )

        if mode == policy.MODE_UNKNOWN:
            head = (
                "PROBABLE CAUSE "
                "(unknown error, no approved SOP - "
                "to be confirmed)"
            )
        else:
            head = (
                f"ROOT CAUSE "
                f"({rc.get('level') or fd.get('status') or '-'})"
            )

        lines = [
            (
                f"INCIDENT {t.get('incident')}: "
                f"{t.get('short_description')}"
            ),
            f"ERROR: {_text(t.get('error'), 220)}",
        ]

        if rc.get("text"):
            lines.append(
                f"{head}: {rc['text']}"
            )

        elif mode == policy.MODE_INSUFFICIENT:
            lines.append(
                "ROOT CAUSE: not established - "
                "insufficient evidence, the note lists "
                "what to collect"
            )

        else:
            lines.append(
                "ROOT CAUSE: not established"
            )

        if ex.get("runbook"):
            lines.append(
                f"AUTOMATED ACTION ({ex['runbook']}): "
                + self.action_text(ex)
            )

        return "\n".join(lines), hist, ex, fd, v

    # ========================================================
    # MAIN AGENT EXECUTION
    # ========================================================

    def run(self, state, ctx):

        t = state.get("ticket") or {}

        sys_id = t.get("sys_id")
        number = t.get("incident")

        if not sys_id:
            return {
                "_status": R.SKIPPED,
                "_output": (
                    "no incident sys_id - "
                    "an incident is never created"
                ),
            }

        text, hist, ex, fd, v = self.context(
            state,
            ctx
        )

        client = get_ticket_client()

        try:
            state_now = client.get(sys_id).get("state") or ""

        except SnowError:
            state_now = ""

        # Never update closed incidents.
        if state_now.lower() in incident_match.CLOSED:

            ctx.inv.snow_update = {
                "incident": number,
                "sys_id": sys_id,
                "note_written": False,
                "note_verified": False,
                "resolved": False,
                "resolve_verified": False,
                "state": state_now,
                "closed_before": True,
                "errors": [],
                "turns": 0,
                "at": datetime.now(IST).strftime(
                    "%d-%b %H:%M:%S"
                ),
            }

            return {
                "update": ctx.inv.snow_update,
                "_status": R.SKIPPED,
                "_output": (
                    f"{number} is already {state_now} - "
                    "not updated (an incident is updated "
                    "only while it is open)"
                ),
            }

        order_id = t.get("order_id")

        others = (
            incident_match.shared_with(order_id, number)
            if order_id else []
        )

        allowed = {number} | {
            h["number"]
            for h in hist
        }

        decision = state.get("decision") or {}

        # Only verified approved remediation can resolve.
        may_resolve = (
            bool(ex.get("resolve_allowed"))
            and decision.get("rca_mode") not in (
                policy.MODE_UNKNOWN,
                policy.MODE_INSUFFICIENT,
            )
        )

        ai_link = "AI" in (t.get("found_by") or "")

        if may_resolve and ai_link:

            may_resolve = False

            ctx.event(
                self.id,
                "route",
                (
                    f"{number} was matched to this error "
                    "by the AI - work note only, "
                    "not resolved automatically "
                    "(an engineer confirms the incident "
                    "is for this error)"
                ),
                source="Decision policy",
            )

        # MCP resolution is not implemented.
        # Keep the incident open for engineer review.
        if (
            isinstance(client, ServiceNowMCPWriteClient)
            and may_resolve
        ):

            may_resolve = False

            ctx.event(
                self.id,
                "route",
                (
                    "Verified remediation was reported, "
                    "but ServiceNow MCP resolution is "
                    "not enabled. The incident will "
                    "remain open for engineer review."
                ),
                source="Decision policy",
            )

        done = {
            "note_id": None,
            "note_verified": False,
            "resolved": False,
            "resolve_verified": False,
            "errors": [],
        }

        # ====================================================
        # WRITE WORK NOTE
        # ====================================================

        def write_work_note(summary, resolution_notes=""):

            if done["note_id"]:
                return json.dumps({
                    "error": (
                        "a work note was already written "
                        "for this investigation"
                    )
                })

            summary = _text(summary)

            if others:
                note = self.also_note(
                    t, fd, v, ex, decision, others
                )

            else:

                problem = (
                    self.check(summary, allowed, ex)
                    or self.check_resolution(
                        resolution_notes,
                        allowed
                    )
                )

                if problem:
                    return json.dumps({
                        "error": problem,
                        "fix": (
                            "rewrite the note without it "
                            "and call write_work_note again"
                        ),
                    })

                note = self.format_note(
                    summary,
                    t,
                    fd,
                    v,
                    ex,
                    hist,
                    ctx,
                    decision,
                )

            rec = client.add_work_note(
                sys_id,
                note
            )

            notes = work_notes(rec)

            new = notes[-1] if notes else {}

            check = client.get(sys_id)

            done["note_id"] = new.get("id")

            done["note_verified"] = (
                bool(new.get("id"))
                and any(
                    n.get("id") == new.get("id")
                    for n in work_notes(check)
                )
            )

            done["note"] = note

            if (
                done["note_verified"]
                and not others
                and order_id
            ):
                incident_match.note_written(order_id)

            out = {
                "written": True,
                "verified": done["note_verified"],
                "incident": check.get("number"),
            }

            if may_resolve and done["note_verified"]:
                out.update(resolve(resolution_notes))

            elif done["note_verified"]:
                out.update(
                    in_progress(check.get("state"))
                )

            return json.dumps(out)

        # ====================================================
        # NEW -> IN PROGRESS
        # ====================================================

        def in_progress(state_before):

            done["state_before"] = state_before

            if state_before != "New":
                return {
                    "state": state_before,
                    "state_changed": False,
                }

            try:
                client.set_state(
                    sys_id,
                    IN_PROGRESS
                )

                state_now = client.get(sys_id).get("state")

            except SnowError as error:

                done["errors"].append(
                    f"state change failed: {error}"
                )

                return {
                    "state_changed": False,
                    "error": str(error),
                }

            done["in_progress"] = (
                state_now == IN_PROGRESS
            )

            return {
                "state_changed": True,
                "state": state_now,
            }

        # ====================================================
        # VERIFIED REMEDIATION RESOLUTION
        # ====================================================

        def resolve(resolution_notes):

            text_ = (
                _text(resolution_notes, 300)
                or "Automated runbook action completed and verified."
            )

            notes = (
                f"{text_} Verified: "
                f"{self.executor_facts(ex)} "
                "(MOCK / POC)"
            )

            try:
                client.resolve(
                    sys_id,
                    ex.get("close_code")
                    or "Solved (Permanently)",
                    notes,
                )

                state_now = client.get(sys_id).get("state")

            except SnowError as error:

                done["errors"].append(
                    f"resolve failed: {error}"
                )

                return {
                    "resolved": False,
                    "error": str(error),
                }

            done["resolved"] = True

            done["resolve_verified"] = (
                state_now == "Resolved"
            )

            return {
                "resolved": True,
                "resolve_verified": done["resolve_verified"],
                "state": state_now,
            }

        # ====================================================
        # LLM TOOL REGISTRATION
        # ====================================================

        funcs = {
            "write_work_note": write_work_note
        }

        tools = [
            StructuredTool.from_function(
                write_work_note,
                name="write_work_note",
                args_schema=(
                    NoteResolveArgs
                    if may_resolve
                    else NoteArgs
                ),
                description=(
                    "Write ONE work note to the incident "
                    "of this investigation"
                    + (
                        " and give the resolution notes - "
                        "the verified fix closes it"
                        if may_resolve
                        else ""
                    )
                ),
            )
        ]

        resolve_txt = (
            (
                "The automated action was VERIFIED: "
                "also fill resolution_notes "
                "(1-2 sentences) - the incident "
                "is resolved with them."
            )
            if may_resolve
            else "Do not resolve the incident."
        )

        msgs = [
            SystemMessage(
                SYSTEM.replace(
                    "{resolve}",
                    resolve_txt
                )
            ),
            HumanMessage(
                "FACTS:\n" + text
            ),
        ]

        turns = 0

        # ====================================================
        # SHARED INCIDENT NOTE
        # ====================================================

        if others:

            done["also"] = others

            try:
                out = write_work_note("")

            except SnowError as error:

                done["errors"].append(str(error))

                out = json.dumps({
                    "error": str(error)
                })

            ctx.event(
                self.id,
                "tool",
                (
                    "ServiceNow: one-line "
                    "'also affected' note - "
                    f"{_text(out, 140)}"
                ),
                source="ServiceNow (mock)",
            )

        # ====================================================
        # LLM WORK NOTE GENERATION
        # ====================================================

        while (
            turns < MAX_TURNS
            and not done["note_verified"]
            and not others
        ):

            turns += 1

            msg = llm.ask_tools(
                ctx,
                self.id,
                "writing the work note summary",
                msgs,
                tools,
                NUM_PREDICT,
            )

            msgs.append(msg)

            calls = getattr(
                msg,
                "tool_calls",
                None
            ) or []

            if not calls:

                msgs.append(
                    HumanMessage(
                        "Call write_work_note now."
                    )
                )

                continue

            for call in calls:

                name = call.get("name")
                args = dict(call.get("args") or {})

                try:
                    if name in funcs:
                        out = funcs[name](**args)
                    else:
                        out = json.dumps({
                            "error": f"no tool {name}"
                        })

                except SnowError as error:

                    done["errors"].append(str(error))

                    out = json.dumps({
                        "error": str(error)
                    })

                except TypeError as error:

                    out = json.dumps({
                        "error": f"wrong arguments: {error}"
                    })

                ctx.event(
                    self.id,
                    "tool",
                    (
                        f"ServiceNow tool {name}: "
                        f"{_text(out, 160)}"
                    ),
                    source=(
                        "ServiceNow MCP"
                        if isinstance(
                            client,
                            ServiceNowMCPWriteClient
                        )
                        else "ServiceNow (mock)"
                    ),
                )

                msgs.append(
                    ToolMessage(
                        content=out,
                        tool_call_id=(
                            call.get("id") or name
                        ),
                    )
                )

        return self.finish_update(
            ctx,
            client,
            sys_id,
            number,
            done,
            may_resolve,
            turns,
        )

    # ========================================================
    # PYTHON VALIDATION
    # ========================================================

    def check(self, summary, allowed, ex):

        for number in re.findall(
            r"\bINC\d+\b",
            summary
        ):

            if number not in allowed:
                return (
                    f"{number} was not retrieved "
                    "in this investigation"
                )

        verified = (
            ex.get("verified_up")
            and ex.get("action") not in (None, "none")
        )

        if not verified and CLAIM.search(summary):
            return (
                "the summary claims a fix or restart, "
                "but no automated action was verified"
            )

        if not summary:
            return "the summary is empty"

        return ""

    @staticmethod
    def check_resolution(notes, allowed):

        for number in re.findall(
            r"\bINC\d+\b",
            notes or ""
        ):

            if number not in allowed:
                return (
                    f"{number} was not retrieved "
                    "in this investigation"
                )

        return ""

    @staticmethod
    def executor_facts(ex):

        after = ex.get("verify") or {}

        return (
            f"{ex.get('action')} at "
            f"{ex.get('action_at')} IST; "
            f"{(ex.get('target') or {}).get('expect')} "
            "up after "
            f"{ex.get('verify_seconds', 0):.0f} s "
            f"(port "
            f"{'open' if after.get('port_open') else 'closed'}, "
            f"HTTP {after.get('http_status')} "
            f"from {after.get('http_detail')})"
        )

    def action_text(self, ex):

        if ex.get("action") == "none":
            return (
                "pre-check found it already up - "
                "no action taken"
            )

        if ex.get("verified_up"):
            return self.executor_facts(ex)

        return (
            f"{ex.get('action')} - "
            "NOT verified up, needs an engineer"
        )

    @staticmethod
    def confidence(v, fd):

        level = (
            (fd.get("root_cause") or {})
            .get("level") or ""
        )

        if (
            v.get("publishable")
            and "VERIFIED" in level
        ):
            return (
                "High - root cause verified "
                "by the evidence"
            )

        if (
            v.get("publishable")
            and fd.get("root_cause")
        ):
            return (
                "Medium - probable root cause, "
                "to be confirmed"
            )

        return "Low - root cause not established"

    # ========================================================
    # WORK NOTE FORMATTING
    # ========================================================

    def format_note(
        self,
        summary,
        t,
        fd,
        v,
        ex,
        hist,
        ctx,
        decision=None,
    ):

        now = datetime.now(IST).strftime(
            "%d-%b-%Y %H:%M"
        )

        sop = (
            ctx.inv.case.get("sop")
            or ctx.inv.c.get("sop")
        )

        s = ctx.inv.case.get("analysis") or {}
        rc = fd.get("root_cause") or {}
        d = decision or {}
        mode = d.get("rca_mode")

        lines = [
            (
                "[IO AI Agent - automated investigation "
                f"| {now} IST | MOCK / POC]"
            ),
            (
                f"Incident {t.get('incident')} "
                f"| IO order {t.get('order_id')} "
                "| RCA validation: "
                f"{v.get('verdict') or 'not run'}"
            ),
        ]

        if d.get("mode_text"):
            lines.append(
                f"Error type: {d.get('label')} "
                f"| {d['mode_text']}"
            )

        if "AI" in (t.get("found_by") or ""):
            lines.append(
                "This incident was matched to the "
                "order's error by the AI "
                "(its short description is not the "
                "same text) - an engineer confirms "
                "it is for this error; "
                "it is not resolved automatically."
            )

        lines += [
            "",
            f"Summary: {summary}",
            (
                "Error observed: "
                f"{_text(t.get('error'), 300)}"
            ),
        ]

        if (
            mode == policy.MODE_UNKNOWN
            and rc.get("text")
        ):

            lines.append(
                "Probable cause "
                "(unknown error - no approved SOP; "
                "to be confirmed by an engineer): "
                f"{_text(rc['text'], 300)}"
            )

        elif mode == policy.MODE_INSUFFICIENT:

            lines.append(
                "Root cause: not established - "
                "insufficient evidence for this order"
            )

            lines += [
                "What was tried:"
            ] + [
                f"- {_text(x, 200)}"
                for x in d.get("tried") or []
            ]

            lines += [
                "What to collect:"
            ] + [
                f"- {x}"
                for x in d.get("collect") or []
            ]

        else:

            if rc.get("text"):

                lines.append(
                    "Root cause "
                    f"({rc.get('level') or fd.get('status') or 'as investigated'}): "
                    f"{_text(rc['text'], 300)}"
                )

            else:

                lines.append(
                    "Root cause: not established - "
                    "see the RCA document"
                )

        findings = [
            x
            for x in (
                (fd.get("confirmed") or [])[:2]
                + (fd.get("unconfirmed") or [])[:1]
            )
            if x.get("text")
        ]

        if findings:

            lines.append(
                "Key findings (validated RCA):"
            )

            lines += [
                (
                    f"- {_text(x['text'], 250)} "
                    f"({x.get('level') or '-'})"
                )
                for x in findings
            ]

        if ex.get("runbook"):

            lines += [
                "Automated action (approved runbook):",
                (
                    f"- {ex['runbook']}: "
                    f"{self.action_text(ex)}"
                ),
            ]

        rel = [
            h
            for h in hist
            if h.get("relevance") != "Not Relevant"
        ][:3]

        if (
            hist is not None
            and (
                getattr(
                    ctx.inv,
                    "hist_incidents",
                    None
                ) or {}
            ).get("searched") is not None
        ):

            lines.append(
                "Similar past incidents "
                "(mock ServiceNow history - "
                "not evidence for this order):"
            )

            lines += (
                [
                    (
                        f"- {h['number']}: "
                        f"{h['relevance']}; "
                        "previous resolution applicable: "
                        f"{h['applicable']}"
                    )
                    for h in rel
                ]
                or [
                    "- none sufficiently relevant"
                ]
            )

        g = d.get("group") or {}

        if g.get("orders"):

            prefix = (
                "Possible common incident: "
                if g.get("burst")
                else "Same failure signature as: "
            )

            window = (
                g["burst_window_min"]
                if g.get("burst")
                else g["dup_window_min"]
            )

            lines.append(
                prefix
                + "orders "
                + ", ".join(g["orders"][:8])
                + f" (within {window} min) - "
                "each order is investigated "
                "on its own"
            )

        if d.get("deployment"):
            lines.append(d["deployment"])

        if d.get("recommend"):

            lines.append(
                "Runbook recommended for an engineer's "
                "approval (NOT run - the logs did not "
                "confirm its symptom): "
                + ", ".join(d["recommend"])
            )

        if fd.get("next_steps"):

            heading = (
                "Suggested checks to confirm the cause:"
                if mode == policy.MODE_UNKNOWN
                else "Recommended next steps (RCA):"
            )

            lines.append(heading)

            lines += [
                f"- {_text(x, 250)}"
                for x in fd["next_steps"][:3]
            ]

        if (
            mode == policy.MODE_UNKNOWN
            and fd.get("suggested_fix")
        ):

            lines.append(
                "AI-suggested fix "
                "(not an approved SOP - an engineer "
                "must review it before applying; "
                "never run automatically):"
            )

            lines += [
                f"{n}. {_text(x['text'], 250)}"
                for n, x in enumerate(
                    fd["suggested_fix"][:4],
                    1
                )
            ]

        if sop:

            lines.append(
                f"Approved SOP: SOP-{sop['key']} "
                f"({len(sop['solution'])} steps - "
                "see the RCA document)"
            )

        else:
            lines.append(
                "Approved SOP: none for this error"
            )

        if s.get("gitCommit"):

            lines.append(
                "Deployed version (from the logs): "
                f"commit {str(s['gitCommit'])[:7]}"
            )

        lines.append(
            f"Confidence: {self.confidence(v, fd)}"
        )

        return "\n".join(lines)

    # ========================================================
    # SHARED INCIDENT NOTE
    # ========================================================

    @staticmethod
    def also_note(
        t,
        fd,
        v,
        ex,
        decision,
        others,
    ):

        now = datetime.now(IST).strftime(
            "%d-%b-%Y %H:%M"
        )

        rc = (
            (fd.get("root_cause") or {})
            .get("text")
        )

        parts = [
            (
                f"[IO AI Agent | {now} IST | MOCK / POC] "
                "Also affected: IO order "
                f"{t.get('order_id')} failed with "
                "the same error "
                f"({t.get('error_code') or _text(t.get('error'), 60)})."
            ),
            (
                "RCA validation: "
                f"{v.get('verdict') or 'not run'}."
            ),
        ]

        if (decision or {}).get("label"):
            parts.append(
                f"Error type: {decision['label']}."
            )

        if rc:
            parts.append(
                "Same root cause as investigated: "
                f"{_text(rc, 160)}"
            )

        if (
            ex.get("runbook")
            and ex.get("action") not in (
                None,
                "none",
            )
        ):

            parts.append(
                f"Automated action {ex['runbook']}: "
                f"{ex['action']} - "
                + (
                    "verified up."
                    if ex.get("verified_up")
                    else "NOT verified up."
                )
            )

        parts.append(
            "Full investigation: the note of order "
            f"{others[0][:8]}."
        )

        return " ".join(parts)

    # ========================================================
    # FINAL SERVICENOW VERIFICATION
    # ========================================================

    def finish_update(
        self,
        ctx,
        client,
        sys_id,
        number,
        done,
        may_resolve,
        turns,
    ):

        try:
            rec = client.get(sys_id)

            final_ok = (
                any(
                    n.get("id") == done["note_id"]
                    for n in work_notes(rec)
                )
                if done["note_id"]
                else False
            )

            state = rec.get("state")

        except SnowError as error:

            done["errors"].append(str(error))

            final_ok = False
            state = "unknown"

        upd = {
            "incident": number,
            "sys_id": sys_id,
            "note_written": bool(done["note_id"]),
            "note_verified": final_ok,
            "resolved": done["resolved"],
            "resolve_verified": (
                done["resolve_verified"]
                and state == "Resolved"
            ),
            "state": state,
            "may_resolve": may_resolve,
            "turns": turns,
            "errors": done["errors"],
            "note": done.get("note"),
            "state_before": done.get("state_before"),
            "in_progress": (
                bool(done.get("in_progress"))
                and state == IN_PROGRESS
            ),
            "at": datetime.now(IST).strftime(
                "%d-%b %H:%M:%S"
            ),
        }

        ctx.inv.snow_update = upd

        if not upd["note_verified"]:

            why = (
                "; ".join(done["errors"])
                or "the agent did not write a work note"
            )

            return {
                "update": upd,
                "_status": R.FAILED,
                "_output": (
                    f"{number} NOT updated - "
                    f"{why[:160]} "
                    "(the RCA stays in the dashboard)"
                ),
            }

        if done.get("also"):

            out = (
                "one-line note "
                "(also affected - full note by order "
                f"{done['also'][0][:8]}) "
                f"added to {number} and verified"
            )

        else:

            out = (
                f"work note added to {number} "
                "and verified"
            )

        if may_resolve:

            if upd["resolve_verified"]:
                out += (
                    " - incident Resolved (verified)"
                )

            else:

                reason = next(
                    (
                        error
                        for error in done["errors"]
                        if error.startswith("resolve failed")
                    ),
                    "",
                )

                out += (
                    " - NOT resolved - "
                    + (
                        reason
                        or "ServiceNow does not show Resolved"
                    )
                )

            ok = upd["resolve_verified"]

        elif done.get("state_before") == "New":

            if upd["in_progress"]:

                out += (
                    f" - state New to {IN_PROGRESS} "
                    "(verified)"
                )

            else:

                reason = next(
                    (
                        error
                        for error in done["errors"]
                        if error.startswith(
                            "state change failed"
                        )
                    ),
                    "",
                )

                out += (
                    f" - state NOT changed to "
                    f"{IN_PROGRESS} - "
                    + (
                        reason
                        or f"ServiceNow shows {state}"
                    )
                )

            ok = upd["in_progress"]

        else:

            out += f" - state left as {state}"
            ok = True

        return {
            "update": upd,
            "_status": (
                R.COMPLETED
                if ok
                else R.PARTIAL
            ),
            "_output": out,
        }