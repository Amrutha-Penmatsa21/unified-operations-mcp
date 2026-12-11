import io
import json
import re
from datetime import datetime

import requests

import agent
import ai_engine
import analytics
import journey
import sop_knowledge
import splunk_client

RCA_WORDS = re.compile(r"\b(rca|root[- ]cause[- ]analysis|root cause report|rca (report|document))\b", re.I)

SCHEMA = {"type": "object", "properties": {
    "summary": {"type": "string"}, "impact": {"type": "string"},
    "root_cause": {"type": "array", "items": {"type": "string"}},
    "preventive_actions": {"type": "array", "items": {"type": "string"}}},
    "required": ["summary", "impact", "preventive_actions"]}

SYSTEM = ("You are an IT operations engineer writing a short, factual Root Cause Analysis (RCA). Use ONLY the facts "
          "given. Never invent IDs, times, names or numbers. Write plain, precise sentences.")


def _ist(t, fmt="%d-%b-%Y %H:%M:%S"):
    return t.astimezone(ai_engine.IST).strftime(fmt) if t else "-"


def find_order(question, snapshot):
    """The order an RCA question is about: an order id (full or first 8 characters) or an incident number."""
    q = question or ""
    ids = {m.lower() for m in ai_engine.UUID.findall(q)} | {m.lower() for m in ai_engine.SHORT_ID.findall(q)}
    for o in snapshot["orders"]:
        if o["orderId"].lower() in ids or o["orderId"][:8].lower() in ids:
            return o
    for n in ai_engine.INC.findall(q):
        inc = next((i for i in snapshot["incidents"] if i["number"].upper() == n.upper()), None)
        if inc:
            found = analytics.incidents_orders(inc, snapshot["orders"])
            if found:
                return found[0]
    return None


def build(order, snapshot, log_lookup, progress=None, narrative=None, findings=None):
    """Collect the facts (code), then let the AI write the narrative parts. Returns a dict for to_pdf().
    narrative = what the AI agent already learned for this error type (cause, impact, preventive actions, root cause
    if not in the SOP): then no model call is needed and the document is ready at once.
    findings = the AI agent's investigation, already CHECKED by Python (ai_agent.validate): summary, facts confirmed
    by evidence, root cause (confirmed / likely), impact, suggestions, preventive actions + the evidence list
    (E1, E2 ...). Then no model call is needed either, and the document shows which statement rests on which
    evidence."""
    def step(text):
        agent.trace(f"RCA: {text}")
        if progress:
            progress(text)

    oid = order["orderId"]
    step(f"RCA requested for IO order {oid[:8]}")
    step(f"Read IO order {oid[:8]} from the operational store (table io_orders - filled from Kafka topic io-orders): "
         f"{len(order['history'])} status records")
    logs, src = log_lookup(oid) if log_lookup else ([], "no log lookup")
    fp = splunk_client.failure_point(logs)
    live = str(src).startswith("Splunk (")
    step((f"Searched Splunk live: {splunk_client.query_for(oid)} -> {len(logs)} log lines" if live else
          f"Read {len(logs)} log lines from the local copy (Splunk not reachable)")
         + (f", failure at {fp.get('service')}/{fp.get('operation')} {fp.get('errorCode', '')}" if fp else ""))
    incs = analytics.incidents_for(order, snapshot["incidents"])
    step("Read the open ServiceNow incident for this error (same error in its short description) from the "
         "operational store: "
         + (", ".join(f"{i['number']} ({i['priority']}, {i['state']})" for i in incs) or "none"))
    sop = sop_knowledge.match(order["last_error"]) if order["last_error"] else None
    step(f"SOP lookup: {'SOP-' + sop['key'] + ' (' + sop['category'] + ') - root cause and solution columns' if sop else 'NOT IN SOP'}")

    failed_at = next((h["created"] for h in order["history"] if h["status"] == "ERROR"), order["last_update"])
    timeline = [(h["created"], "MongoDB", f"Order {h['status']}" + (f" - {agent._clip(h['message'], 110)}" if h.get("message") else ""))
                for h in order["history"]]
    if logs:
        timeline.append((analytics.parse_utc(logs[0].get("timestamp")), "Splunk",
                         f"First log line: {logs[0].get('service')} / {logs[0].get('operation')}"))
    if fp:
        timeline.append((analytics.parse_utc(fp.get("timestamp")), "Splunk",
                         f"Failure logged: {fp.get('service')} / {fp.get('operation')} {fp.get('errorCode', '')}"))
    for i in incs:
        for v in journey.incident_versions(i["number"], oid):
            timeline.append((v["t"], "ServiceNow", f"{i['number']} {v['state']} ({v['priority']})"
                             + (f" - {v['assigned_to']}" if v.get("assigned_to") else "")))
    timeline = sorted([x for x in timeline if x[0]], key=lambda x: x[0])
    evidence = [e for e in logs if e.get("level") in ("WARN", "ERROR")][:5]

    facts = (f"IO order {oid}, type {order['orderType']}, stack {order['stack']}, CSI app {order['csiAppId']}.\n"
             f"Status path: {' -> '.join(h['status'] for h in order['history'])}. Failed at {_ist(failed_at)} IST.\n"
             f"Error message: {order['last_error']}\n"
             f"Failure point in the logs: " + (f"{fp.get('service')}/{fp.get('operation')} {fp.get('errorCode', '')} "
                                               f"{fp.get('exception', '')}" if fp else "not found") + "\n"
             f"Linked incidents: " + ("; ".join(f"{i['number']} {i['priority']} {i['state']} "
                                                f"{i.get('assigned_to') or 'unassigned'}" for i in incs) or "none") + "\n"
             + (f"SOP category: {sop['category']}\nSOP root cause: {' '.join(sop['root_cause'])}\n" if sop else
                "NOT IN SOP: no approved root cause or resolution.\nLog evidence:\n" + ai_engine.select_evidence(logs, 12)))
    task = ("Return JSON with: summary - 2 sentences: what failed and why; impact - 1 sentence on the business and "
            "user impact of this failed order; preventive_actions - 2 or 3 short actions that would stop this error "
            "from happening again (not the fix steps)"
            + ("." if sop else "; root_cause - 2 or 3 sentences: the most probable root cause, based only on the log "
                               "evidence.") + "\n\nFACTS:\n" + facts)
    ai, ai_ok = {}, True
    if findings is not None:
        step("Used the AI agent's investigation (checked by Python against the evidence)")
        ai = {"summary": findings.get("summary"), "impact": findings.get("impact"),
              "preventive_actions": findings.get("preventive") or []}
        ai_ok = not findings.get("partial")
    elif narrative:
        step("Used the AI agent's analysis of this error type for the summary, impact and preventive actions")
        ai = {"summary": f"IO order {oid[:8]} failed at {_ist(failed_at)} IST"
                         + (f" at {fp.get('service')} / {fp.get('operation')}" if fp else "")
                         + f". {narrative.get('cause') or ''}".rstrip(),
              "impact": narrative.get("impact"), "preventive_actions": narrative.get("preventive_actions") or [],
              "root_cause": narrative.get("root_cause") or []}
    elif sop:
        step(f"{agent.MODEL} on the Ollama server is writing the summary, impact and preventive actions from these "
             "facts")
    else:
        step(f"{agent.NO_SOP_TITLE} No AI text: the document shows the SOP status, the facts and the observed "
             "evidence")
    try:
        if narrative or findings is not None or not sop:
            raise StopIteration                      # nothing to ask the model (no approved SOP: never)

        r = requests.post(f"{agent.OLLAMA_URL}/api/chat", timeout=agent.TIMEOUT, json={
            "model": agent.MODEL, "stream": False, "keep_alive": agent.KEEP_ALIVE, "format": SCHEMA,
            "messages": [{"role": "system", "content": SYSTEM}, {"role": "user", "content": task}],
            "options": {"temperature": 0.1, "num_predict": 450, "num_ctx": agent.NUM_CTX}})
        r.raise_for_status()
        ai = json.loads(r.json().get("message", {}).get("content") or "{}")
    except StopIteration:
        pass
    except (requests.RequestException, ValueError) as e:
        ai_ok = False
        step(f"AI not reachable ({type(e).__name__}) - the document uses the facts only")

    if not sop:                                      # no approved SOP: nothing written by the AI in this document
        ai = {}
    category = sop["category"] if sop else order["error_category"] or "Not in SOP"
    rca = {
        "id": f"RCA-{oid[:8].upper()}-{datetime.now(ai_engine.IST):%Y%m%d}",
        "generated": datetime.now(ai_engine.IST), "model": agent.MODEL, "ai_ok": ai_ok,
        "title": f"{category} - IO order {oid[:8]}",
        "summary": ai.get("summary") or (f"IO order {oid[:8]} failed at {_ist(failed_at)} IST with: "
                                         f"{order['last_error'][:160]}"),
        "details": [("IO order", oid), ("Order type / stack", f"{order['orderType']} / {order['stack']}"),
                    ("CSI app", order["csiAppId"]), ("Error category", category),
                    ("Error code", (fp or {}).get("errorCode") or (re.findall(r"\b[A-Z]{2,5}\d{3}\b",
                                                                              order["last_error"]) or ["-"])[0]),
                    ("Failed at", f"{_ist(failed_at)} IST"),
                    ("Failure point", f"{fp.get('service')} / {fp.get('operation')}" if fp else "-"),
                    ("ServiceNow incident", ", ".join(f"{i['number']} ({i['priority']}, {i['state']}, "
                                                      f"{i.get('assigned_to') or 'unassigned'})" for i in incs)
                     or "no open incident for this error yet (the AI agent keeps checking)")],
        "error": order["last_error"],
        "impact": ai.get("impact") or "The requested IO order was not fulfilled and needs action before it can be "
                                      "resubmitted.",
        "timeline": [(_ist(t, "%d-%b %H:%M:%S"), src_, text) for t, src_, text in timeline],
        "root_cause": sop["root_cause"] if sop else [x for x in ai.get("root_cause") or [] if x][:3],
        "root_cause_label": agent.sop_root_label(sop) if sop else agent.NO_SOP_TITLE,
        "evidence": [f"{_ist(analytics.parse_utc(e.get('timestamp')), '%H:%M:%S')} IST {e.get('level')} {e.get('service')}/{e.get('operation')}: "
                     f"{(e.get('message') or '')[:150]}"
                     + (f" [{e.get('errorCode')}]" if e.get("errorCode") else "") for e in evidence],
        "log_source": f"Splunk index=main - {splunk_client.query_for(oid)}" if live else "local copy of the order logs",
        "exception": (fp or {}).get("exception", ""),
        "corrective": sop["solution"] if sop else [],
        "sop_ref": f"SOP-{sop['key']}" if sop else "No approved SOP",
        "no_sop": not sop,
        "preventive": [x for x in ai.get("preventive_actions") or [] if x][:3],
        "findings": None,
    }
    if findings is not None:
        rca["findings"] = {k: findings.get(k) for k in ("confirmed", "unconfirmed", "root_cause", "recommendations",
                                                         "removed", "partial", "mode", "sla", "where",
                                                         "code_explanation", "unverified", "next_steps", "status",
                                                         "suggested_fix")}
        # 27-Nov: an unknown error's AI analysis (probable cause, checks, AI-suggested fix) - kept for section 7b
        if ((findings.get("decision") or {}).get("rca_mode") == "unknown"
                and (findings.get("root_cause") or findings.get("suggested_fix"))):
            rca["unknown_ai"] = {"root_cause": findings.get("root_cause"), "checks": findings.get("next_steps") or [],
                                 "fix": findings.get("suggested_fix") or []}
        rca["code"], rca["analysis"], rca["history"] = (findings.get("code"), findings.get("analysis"),
                                                        findings.get("history"))
        rca["wf"] = {k: findings.get(k) for k in ("hist_incidents", "execution", "snow_update", "verdict",
                                                  "decision")}
        rca["evidence_refs"] = [(x["id"], x["source"], x["text"] if "\n" not in x["text"] else
                                 x["text"].split("\n", 1)[0] + " (excerpt in section 6c)")
                                for x in findings.get("evidence") or []]
        rca["details"].append(("SLA", findings.get("sla") or "-"))
        code_ok = bool((findings.get("code") or {}).get("ok")) or \
            bool((findings.get("execution") or {}).get("runbook"))       # an approved runbook: facts + AI reading
        if not sop and not code_ok:                  # no approved SOP: no AI statements, only the evidence
            rca["findings"].update(confirmed=[], unconfirmed=[], root_cause=None, recommendations=[], where=None,
                                   code_explanation=None, unverified=[], next_steps=[])
            rca["root_cause"] = []
        elif not sop:                                # no SOP, but source code: the code-level reading, no fixes
            rca["findings"].update(recommendations=[])
            rca["root_cause"] = []
    step(f"RCA document {rca['id']} ready")
    return rca


LEVELS = {"VERIFIED": "VERIFIED - confirmed by evidence", "PROBABLE": "PROBABLE - AI inference, to be confirmed",
          "INSUFFICIENT EVIDENCE": "INSUFFICIENT EVIDENCE"}


def _lvl(x):
    return (x or {}).get("level") or ("VERIFIED" if (x or {}).get("status") == "confirmed" else "PROBABLE")


def code_lines(r, include_root=None):
    """The source-code investigation as plain lines (markdown preview and PDF). The root cause is listed here only
    when the document has no SOP root-cause section (no approved SOP)."""
    include_root = r.get("no_sop") if include_root is None else include_root
    code, a, fd, hist = r.get("code"), r.get("analysis") or {}, r.get("findings") or {}, r.get("history")
    if not (a.get("has_stack") or a.get("related") or code):
        return None
    out = {"runtime": [], "code": [], "ai": [], "limits": [], "history": [], "snippets": []}
    root, loc = a.get("root") or {}, a.get("location")
    if root.get("exception"):
        out["runtime"].append(f"Runtime error: {root['exception']}" + (f" - {root['message'][:220]}"
                                                                       if root.get("message") else ""))
    if a.get("has_stack") and loc:
        method = re.sub(r"^lambda\$(\w+)\$\d+$", r"\1", loc["method"] or "")
        out["runtime"].append(f"Where (stack trace): {loc['file']}:{loc['line']} - {loc['cls']}.{method}()")
    elif a.get("found"):
        out["runtime"].append("Stack trace: not in the logs of this order")
    for w in a.get("related") or []:
        out["runtime"].append(f"Before the failure: {w['level']} {w['service']}/{w['operation']} - {w['exception']}: "
                              f"{(w['message'] or '')[:160]}")
    if a.get("appVersion") or a.get("gitCommit"):
        out["runtime"].append(f"Running version (logs): {a.get('appVersion') or 'unknown'}, commit "
                              f"{(a.get('gitCommit') or 'unknown')[:12]}")
    if code:
        if code.get("ref"):
            out["code"].append(f"Repository {code.get('repo')} - {code.get('version_note')}")
        for f in code.get("findings") or []:
            if f["kind"] in ("code", "search"):
                out["code"].append(f"{f['path']} lines {f['start']}-{f['end']} - {f['method']}() - line {f['line']}: "
                                   f"{f['line_text'][:120]}" + (" (found by search, no stack trace)"
                                                               if f["kind"] == "search" else ""))
                out["snippets"].append((f"{f['path']} @ {(f.get('ref') or '')[:7]}", f["text"]))
            elif f["kind"] == "config":
                out["code"].append(f"{f['path']}: " + ", ".join(kv for _, kv in f["items"]))
            elif f["kind"] == "commit":
                out["code"].append(f"Commit {f['sha'][:7]}{' (deployed)' if f.get('deployed') else ''} "
                                   f"\"{f['message'][:90]}\" changed {', '.join(f['files'])}")
                if f.get("text"):
                    out["snippets"].append((f"commit {f['sha'][:7]} - changed lines", f["text"]))
        out["limits"] = list(code.get("limitations") or [])
    for key, label in (("where", "Location"), ("code_explanation", "What the code does")):
        x = fd.get(key)
        if x:
            out["ai"].append(f"{label}: {x['text']} {_refs(x.get('refs'))} - {LEVELS[_lvl(x)]}")
    rc = fd.get("root_cause")
    if include_root:
        out["ai"].append(f"Root cause: {rc['text']} {_refs(rc.get('refs'))} - {LEVELS[_lvl(rc)]}" if rc else
                         "Root cause: INSUFFICIENT EVIDENCE - not established from the evidence")
    out["ai"] += [f"Not verified yet: {x}" for x in fd.get("unverified") or []]
    out["ai"] += [f"To investigate next: {x}" for x in fd.get("next_steps") or []]
    for c in (hist or {}).get("cases") or []:
        out["history"].append(f"{c['case_id']} order {c['order_id'][:8]} - "
                              + ("confirmed by an engineer" if c["verification"] == "confirmed" else
                                 "unverified AI investigation") + f" - root cause: {c['root_cause'] or 'not recorded'}")
    if (hist or {}).get("conflict"):
        out["history"].append("Confirmed cases disagree on the root cause")
    return out


def to_markdown(r):
    """A short preview of the RCA for the chat."""
    lines = [f"**{r['id']}** - {r['title']}", "", f"**Summary:** {r['summary']}", ""]
    cl = code_lines(r)
    if cl:
        lines += ["**Source-code investigation (Splunk + GitHub, read only - not an approved SOP):**"]
        lines += [f"- {x}" for x in cl["runtime"] + cl["code"] + cl["ai"]]
        lines += [f"- Limitation: {x}" for x in cl["limits"]]
        lines += [f"- History (not evidence for this order): {x}" for x in cl["history"]] + [""]
    wl = wf_lines(r)
    for title, key in (("Decision (Decision Agent - Python policy)", "decision"),
                       ("Automated action (Task Executor)", "action"),
                       ("Similar historical incidents (MOCK ServiceNow data - history, not evidence)", "history"),
                       ("ServiceNow update", "update")):
        if wl[key]:
            lines += [f"**{title}:**"] + [f"- {x}" for x in wl[key]] + [""]
    fd = r.get("findings")
    if r.get("no_sop"):                              # no approved SOP: the fixed message and the observed evidence
        lines += [f"**{agent.NO_SOP_TITLE}**", agent.NO_SOP_TEXT, "",
                  "**Observed evidence (Splunk logs - facts only, not a diagnosis):**"]
        lines += [f"- `{x}`" for x in r["evidence"]] or ["- No WARN or ERROR log lines were found for this order."]
        u = r.get("unknown_ai")
        if u:
            lines += ["", "**AI analysis of this unknown error - PROBABLE, not an approved SOP:**"]
            if u.get("root_cause"):
                lines.append(f"- Probable cause: {u['root_cause']['text']} {_refs(u['root_cause']['refs'])}".rstrip())
            lines += [f"- Check: {x}" for x in u.get("checks") or []]
            if u.get("fix"):
                lines += ["", "**AI-suggested fix - an engineer must review it before applying (never run "
                              "automatically):**"]
                lines += [f"{n}. {x['text']} {_refs(x['refs'])}".rstrip() for n, x in enumerate(u["fix"], 1)]
        if fd and r.get("evidence_refs"):
            lines += ["", "**Evidence references:**"] + [f"- **{i}** - {src} - {t}" for i, src, t in r["evidence_refs"]]
        return "\n".join(lines)
    if fd:
        lines += [f"**{r['root_cause_label']} ({r['sop_ref']}):**"] + [f"- {x}" for x in r["root_cause"] or ["none"]]
        lines += ["", f"**Approved corrective actions ({r['sop_ref']}):**"]
        lines += [f"{n}. {x}" for n, x in enumerate(r["corrective"], 1)] + ["", f"**{agent.AI_OBS_TITLE}:**", ""]
    if fd:
        if fd.get("partial"):
            lines += [f"**Partial investigation:** {fd['partial']}", ""]
        if fd.get("confirmed"):
            lines += ["**VERIFIED by evidence:**"] + [f"- {x['text']} {_refs(x['refs'])}".rstrip() for x in fd["confirmed"]]
            lines.append("")
        rc = fd.get("root_cause")
        lines += [(f"**Analysis of this order's evidence - {LEVELS[_lvl(rc)]}:**" if rc
                   else "**Analysis of this order's evidence - INSUFFICIENT EVIDENCE:**"),
                  f"- {rc['text']} {_refs(rc['refs'])}".rstrip() if rc else "- not determined from the evidence", ""]
    if not fd:
        lines += [f"**Root cause** ({r['root_cause_label']}):"] + [f"- {x}" for x in r["root_cause"] or ["none"]]
        lines += ["", f"**Corrective actions** ({r['sop_ref']}):"] + \
            [f"{n}. {x}" for n, x in enumerate(r["corrective"], 1)]
    if fd and fd.get("recommendations"):
        lines += ["", "**AI suggestions - not in SOP, need approval:**"] + [f"- {x}" for x in fd["recommendations"]]
    if r["preventive"]:
        lines += ["", "**Preventive actions:**"] + [f"- {x}" for x in r["preventive"]]
    if fd and r.get("evidence_refs"):
        lines += ["", "**Evidence references:**"] + [f"- **{i}** - {src} - {t}" for i, src, t in r["evidence_refs"]]
    return "\n".join(lines)


def _refs(refs):
    return f"[{', '.join(refs)}]" if refs else ""


def wf_lines(r):
    """Multi-agent workflow sections for the RCA: automated action, similar historical incidents, ServiceNow update."""
    wf = r.get("wf") or {}
    ex, h, up = wf.get("execution") or {}, wf.get("hist_incidents"), wf.get("snow_update")
    out = {"action": [], "history": [], "update": [], "decision": []}
    dec = wf.get("decision") or {}
    if dec.get("rca_mode"):                          # 27-Nov: the Decision Agent's policy decisions, with the rules
        out["decision"] = [f"Error type: {dec.get('label')} - {dec.get('mode_text')}"] + list(dec.get("rules") or [])
        if dec.get("recommend"):
            out["decision"].append(f"Runbook recommended for an engineer's approval (not run): "
                                   f"{', '.join(dec['recommend'])}")
        out["decision"] += [f"Tried: {x}" for x in dec.get("tried") or []]
        out["decision"] += [f"To collect: {x}" for x in dec.get("collect") or []]
        if dec.get("parents"):
            from workflow import registry as wf_registry
            out["decision"].append("Agents: " + ", ".join(f"{wf_registry.NAME.get(p, p)} {st}"
                                                          for p, st in dec["parents"].items()))
    if ex.get("runbook"):
        pre, after = ex.get("precheck") or {}, ex.get("verify") or {}
        out["action"] = [f"Runbook {ex['runbook']} - {ex.get('title') or ''}",
                         f"Pre-check: {'UP' if pre.get('up') else 'DOWN'} - HTTP {pre.get('http_status') or 'no answer'}"
                         + (f", container {pre['container']}" if pre.get("container") else ""),
                         "Action: none (already up)" if ex.get("action") == "none" else
                         f"Action: {ex.get('action')} - {'OK' if ex.get('action_ok') else 'FAILED'}"]
        if ex.get("action") not in (None, "none"):
            out["action"].append(f"Verification: {'UP' if ex.get('verified_up') else 'STILL DOWN'} after "
                                 f"{ex.get('verify_seconds') or 0:.0f} s - HTTP {after.get('http_status') or '-'} "
                                 f"{after.get('http_detail') or ''}")
    if h is not None:
        if not h.get("items"):
            out["history"] = [h.get("error") or f"No sufficiently relevant historical incident was identified "
                                                f"({h.get('searched', 0)} resolved incidents searched)."]
        for x in h.get("items") or []:
            out["history"].append(f"{x['number']} (MOCK) - {x['short_description']} - relevance {x['relevance']}; "
                                  f"why: {x['why_match'] or '-'}; previous root cause: "
                                  f"{x['previous_root_cause'] or 'not recorded'}; previous resolution: "
                                  f"{x['previous_resolution'] or 'not recorded'}; applicable: {x['applicable']}")
    if up:
        out["update"] = [f"Work note on {up['incident']}: {'added and verified' if up.get('note_verified') else 'NOT added'}"
                         + (f"; incident {'Resolved (verified)' if up.get('resolve_verified') else 'not resolved'}"
                            if up.get("may_resolve") else
                            "; state New -> In Progress (left open for the support team)" if up.get("in_progress")
                            else "") + f" ({up.get('at')} IST)"]
    return out


def to_pdf(r):
    """The RCA as a PDF (bytes). Raises ImportError if reportlab is not installed."""
    from reportlab.lib import colors
    from reportlab.lib.enums import TA_LEFT
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.lib.units import mm
    from reportlab.platypus import (KeepTogether, ListFlowable, ListItem, Paragraph, Preformatted, SimpleDocTemplate,
                                    Spacer, Table, TableStyle)

    navy, ink, muted, line = colors.HexColor("#13294a"), colors.HexColor("#1e293b"), colors.HexColor("#64748b"), \
        colors.HexColor("#d7dfea")
    accent, soft = colors.HexColor("#4338ca"), colors.HexColor("#eef2ff")
    st = {
        "h": ParagraphStyle("h", fontName="Helvetica-Bold", fontSize=11, textColor=accent, spaceBefore=9,
                            spaceAfter=4, leading=14),
        "b": ParagraphStyle("b", fontName="Helvetica", fontSize=9.2, textColor=ink, leading=12.6, alignment=TA_LEFT),
        "s": ParagraphStyle("s", fontName="Helvetica", fontSize=8, textColor=muted, leading=10.5),
        "m": ParagraphStyle("m", fontName="Courier", fontSize=7.6, textColor=ink, leading=9.8),
        "k": ParagraphStyle("k", fontName="Helvetica-Bold", fontSize=8.4, textColor=muted, leading=11),
    }

    def p(text, style="b"):
        t = (str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("→", "->")
             .replace("·", "-"))
        return Paragraph(t, st[style])

    def bullets(items, numbered=False):
        return ListFlowable([ListItem(p(x), leftIndent=12) for x in items], bulletType="1" if numbered else "bullet",
                            start="1" if numbered else None, leftIndent=12, bulletFontSize=8.5,
                            bulletColor=accent)

    def section(title, *flow):
        return KeepTogether([p(title, "h")] + list(flow))

    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=16 * mm, rightMargin=16 * mm, topMargin=14 * mm,
                            bottomMargin=14 * mm, title=r["id"], author="IO Service Health AI agent")
    head = Table([[Paragraph("<font color='#a5b4fc' size='8'><b>ROOT CAUSE ANALYSIS</b></font><br/>"
                             f"<font color='white' size='14'><b>{p(r['title']).text}</b></font>", st["b"]),
                   Paragraph(f"<font color='white' size='8.5'><b>{r['id']}</b><br/>"
                             f"{r['generated']:%d-%b-%Y %H:%M} IST<br/>Status: Draft for review"
                             f"{' - PARTIAL' if (r.get('findings') or {}).get('partial') else ''}</font>", st["b"])]],
                 colWidths=[128 * mm, 50 * mm])
    head.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, -1), navy), ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                              ("LEFTPADDING", (0, 0), (-1, -1), 10), ("RIGHTPADDING", (0, 0), (-1, -1), 10),
                              ("TOPPADDING", (0, 0), (-1, -1), 9), ("BOTTOMPADDING", (0, 0), (-1, -1), 9)]))
    story = [head, Spacer(1, 6)]

    summ = Table([[p(r["summary"])]], colWidths=[178 * mm])
    summ.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, -1), soft), ("LINEBEFORE", (0, 0), (0, -1), 3, accent),
                              ("LEFTPADDING", (0, 0), (-1, -1), 9), ("TOPPADDING", (0, 0), (-1, -1), 7),
                              ("BOTTOMPADDING", (0, 0), (-1, -1), 7)]))
    story.append(section("1. Summary", summ))

    det = Table([[p(k, "k"), p(v)] for k, v in r["details"]] + [[p("Error message", "k"), p(r["error"])]],
                colWidths=[38 * mm, 140 * mm])
    det.setStyle(TableStyle([("LINEBELOW", (0, 0), (-1, -1), 0.4, line), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                             ("TOPPADDING", (0, 0), (-1, -1), 3), ("BOTTOMPADDING", (0, 0), (-1, -1), 3)]))
    story.append(section("2. Incident details", det))
    story.append(section("3. Impact", p(r["impact"])))

    tl = Table([[p("Time (IST)", "k"), p("System", "k"), p("Event", "k")]] +
               [[p(t, "s"), p(s, "s"), p(e)] for t, s, e in r["timeline"]], colWidths=[27 * mm, 24 * mm, 127 * mm])
    tl.setStyle(TableStyle([("LINEBELOW", (0, 0), (-1, -1), 0.4, line), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                            ("TOPPADDING", (0, 0), (-1, -1), 2.5), ("BOTTOMPADDING", (0, 0), (-1, -1), 2.5)]))
    story.append(section("4. Timeline", tl))

    fd = r.get("findings")
    if r.get("no_sop"):                              # no approved SOP: SOP status + observed evidence, no AI text
        story.append(section("5. SOP status", p(agent.NO_SOP_TITLE, "k"), Spacer(1, 3), p(agent.NO_SOP_TEXT)))
        ev = [p(f"Source: {r['log_source']}", "s")] + ([p(r["exception"], "m")] if r["exception"] else []) + \
            [p(x, "m") for x in r["evidence"] or ["No WARN or ERROR log lines were found for this order."]]
        story.append(section("6. Observed evidence (Splunk logs - facts only, not a diagnosis)", *ev))
        if fd and r.get("evidence_refs"):
            rows = [[p("Ref", "k"), p("Source", "k"), p("Evidence", "k")]] + \
                [[p(i, "s"), p(src, "s"), p(t, "m")] for i, src, t in r["evidence_refs"]]
            et = Table(rows, colWidths=[12 * mm, 44 * mm, 122 * mm], repeatRows=1)
            et.setStyle(TableStyle([("LINEBELOW", (0, 0), (-1, -1), 0.4, line), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                                    ("TOPPADDING", (0, 0), (-1, -1), 2.5), ("BOTTOMPADDING", (0, 0), (-1, -1), 2.5)]))
            story.append(section("6b. Evidence collected by the AI agent", et))
    elif fd:
        rc = fd.get("root_cause")
        parts = [p(f"{r['root_cause_label']} ({r['sop_ref']})", "k"), bullets(r["root_cause"] or ["None."]),
                 Spacer(1, 6), p(agent.AI_OBS_TITLE, "h")]
        if fd.get("partial"):
            parts += [p(f"Partial investigation: {fd['partial']}.", "k"), Spacer(1, 3)]
        parts += [p("VERIFIED by evidence", "k"),
                  bullets([f"{x['text']} {_refs(x['refs'])}" for x in fd.get("confirmed") or []] or
                          ["No statement could be confirmed from the evidence."]), Spacer(1, 4),
                  p(f"Analysis of this order's evidence - {LEVELS[_lvl(rc)]}" if rc
                    else "Analysis of this order's evidence - INSUFFICIENT EVIDENCE", "k"),
                  bullets([f"{rc['text']} {_refs(rc['refs'])}" if rc else "Not determined from the evidence."])]
        if fd.get("unconfirmed"):
            parts += [Spacer(1, 4), p("PROBABLE - not confirmed by the evidence", "k"),
                      bullets([f"{x['text']} {_refs(x['refs'])}" for x in fd["unconfirmed"]])]
        story.append(section("5. Root cause", *parts))
        rows = [[p("Ref", "k"), p("Source", "k"), p("Evidence", "k")]] + \
            [[p(i, "s"), p(src, "s"), p(t, "m")] for i, src, t in r.get("evidence_refs") or []]
        if len(rows) == 1:
            rows.append([p("-", "s"), p("-", "s"), p("No evidence was collected.", "s")])
        et = Table(rows, colWidths=[12 * mm, 44 * mm, 122 * mm], repeatRows=1)
        et.setStyle(TableStyle([("LINEBELOW", (0, 0), (-1, -1), 0.4, line), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                                ("TOPPADDING", (0, 0), (-1, -1), 2.5), ("BOTTOMPADDING", (0, 0), (-1, -1), 2.5)]))
        story.append(section("6. Evidence references", et))
    else:
        story.append(section("5. Root cause", p(r["root_cause_label"], "s"), Spacer(1, 3),
                             bullets(r["root_cause"] or ["Not determined from the available evidence."])))
        ev = [p(f"Source: {r['log_source']}", "s")] + ([p(r["exception"], "m")] if r["exception"] else []) + \
            [p(x, "m") for x in r["evidence"]]
        story.append(section("6. Evidence", *ev))
    cl = code_lines(r)
    if cl:
        import textwrap
        flow = []
        for title, key in (("Runtime error (Splunk)", "runtime"), ("Source code inspected (GitHub, read only)", "code"),
                           ("Analysis", "ai")):
            if cl[key]:
                flow += [p(title, "k"), bullets(cl[key]), Spacer(1, 4)]
        for name, text in cl["snippets"]:
            wrapped = "\n".join(w for ln in text.splitlines() for w in (textwrap.wrap(ln, 108, subsequent_indent="      ")
                                                                       or [""]))
            box = Table([[p(name, "s")], [Preformatted(wrapped, st["m"])]], colWidths=[178 * mm])
            box.setStyle(TableStyle([("BACKGROUND", (0, 1), (-1, -1), colors.HexColor("#f8fafc")),
                                     ("BOX", (0, 0), (-1, -1), 0.4, line), ("TOPPADDING", (0, 0), (-1, -1), 3),
                                     ("BOTTOMPADDING", (0, 0), (-1, -1), 3)]))
            flow += [box, Spacer(1, 4)]
        if cl["limits"]:
            flow += [p("Limitations", "k"), bullets(cl["limits"]), Spacer(1, 4)]
        if cl["history"]:
            flow += [p("Similar historical cases (history - not evidence for this order)", "k"), bullets(cl["history"])]
        story.append(p("6c. Source-code investigation (not part of the approved SOP)", "h"))
        story += flow
    wl = wf_lines(r)
    for title, key in (("6d. Automated action (Task Executor - approved runbook)", "action"),
                       ("6e. Similar historical incidents (MOCK ServiceNow data - history, not evidence for this order)",
                        "history"), ("6f. ServiceNow update (ServiceNow Updater)", "update"),
                       ("6g. Decisions (Decision Agent - Python policy)", "decision")):
        if wl[key]:
            story.append(section(title, bullets(wl[key])))
    story.append(section(f"7. Corrective actions ({r['sop_ref']})",
                         bullets(r["corrective"], numbered=True) if r["corrective"] else
                         KeepTogether([p(agent.NO_SOP_TITLE, "k"), p(agent.NO_SOP_TEXT)])))
    if fd and fd.get("recommendations") and not r.get("no_sop"):
        story.append(section("7b. AI suggestions - not in SOP, need approval", bullets(fd["recommendations"])))
    u = r.get("unknown_ai")
    if u:                                            # 27-Nov: unknown error - the AI's own analysis and fix
        parts = []
        if u.get("root_cause"):
            parts += [p("Probable cause (to be confirmed by an engineer)", "k"),
                      bullets([f"{u['root_cause']['text']} {_refs(u['root_cause']['refs'])}"])]
        if u.get("checks"):
            parts += [Spacer(1, 4), p("Suggested checks to confirm the cause", "k"), bullets(u["checks"])]
        if u.get("fix"):
            parts += [Spacer(1, 4), p("AI-suggested fix - review before applying; never run automatically", "k"),
                      bullets([f"{x['text']} {_refs(x['refs'])}" for x in u["fix"]], numbered=True)]
        story.append(section("7b. AI analysis of this unknown error - PROBABLE, not an approved SOP", *parts))
    story.append(section("8. Preventive actions",
                         p("None - no approved SOP for this error (see 7b for the AI-suggested fix)." if u else
                           "None - no approved SOP for this error, so no AI recommendations are given.", "s")
                         if r.get("no_sop") else
                         bullets(r["preventive"]) if r["preventive"] else p("None suggested.", "s")))
    sign = Table([[p("Prepared by", "k"), p(f"IO Service Health AI agent ({r['model']})"), p("Date", "k"),
                   p(f"{r['generated']:%d-%b-%Y}")],
                  [p("Reviewed by", "k"), p(""), p("Date", "k"), p("")],
                  [p("Approved by", "k"), p(""), p("Date", "k"), p("")]],
                 colWidths=[28 * mm, 86 * mm, 18 * mm, 46 * mm], rowHeights=[None, 9 * mm, 9 * mm])
    sign.setStyle(TableStyle([("GRID", (0, 0), (-1, -1), 0.4, line), ("VALIGN", (0, 0), (-1, -1), "MIDDLE")]))
    story.append(section("9. Sign-off", sign))
    story.append(Spacer(1, 6))
    story.append(p("Generated by the IO Service Health AI agent. " + (
        "No approved SOP exists for this error (unknown error): the probable cause, the checks and the suggested fix "
        "in 7b were written by the AI from this order's evidence and checked by Python; the cause is PROBABLE and the "
        "fix is a suggestion for an engineer's review - it was never run" if r.get("unknown_ai") else
        "No approved SOP exists for this error: no steps or fixes are given. The code-level reading (6c) was written "
        "by the AI from the Splunk and source-code evidence and checked by Python (VERIFIED / PROBABLE / INSUFFICIENT "
        "EVIDENCE)" if r.get("no_sop") and ((fd or {}).get("root_cause") or (fd or {}).get("where")) else
        "No approved SOP exists for this error: facts, timeline and observed evidence come from the live data; no root "
        "cause, steps or recommendations were written by the AI" if r.get("no_sop") else
        "The AI chose which evidence to collect and wrote the summary, observations, root cause, impact and "
        "suggestions; Python ran every tool, checked every statement against the evidence (E-references) and "
        "labelled it confirmed or likely; corrective actions come word for word from the approved SOP; SLA by Python"
        if fd else "Facts, timeline and evidence come from the live data (IO orders via Kafka, Splunk, ServiceNow); "
        "root cause and corrective actions from the approved SOP; summary, impact and preventive actions written by "
        "the AI") + ("" if r["ai_ok"] else " (AI could not finish - facts only where marked)") + ". POC sample data.",
        "s"))
    doc.build(story)
    return buf.getvalue()
