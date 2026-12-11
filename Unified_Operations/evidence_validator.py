"""
EVIDENCE VALIDATOR - Python checks every statement the AI wrote against the evidence collected for THIS order.
The model never decides a status; this module does.

Statuses (per statement and for the root cause):
  VERIFIED               the statement cites evidence ids that exist, every checkable detail in it (ids, codes,
                         numbers, class / file / method names, line numbers, configuration keys) is in the cited
                         evidence, its words match the cited lines, and at least one cited line is current evidence
                         (Splunk, code, configuration, ServiceNow, order history) - not history
  PROBABLE               the statement is about this order's evidence, but the check above is not complete
  INSUFFICIENT EVIDENCE  no root cause could be supported (none written, or it was removed)
Removed: a statement that names an id, code, number, file, method, line or configuration key that appears in NO
evidence of this order is dropped (with the reason) - the AI may not invent them.
History (find_historical_cases, find_similar_failures) is kept separate: it can never make a statement VERIFIED.

validate(ai, ev, known_text) returns the same structure ai_agent used before (confirmed / unconfirmed /
root_cause with status 'confirmed' / 'likely') PLUS 'level' on every statement, 'status' for the whole RCA and the
code fields (where, code_explanation, unverified, next_steps).
"""
import re

import investigation_tools as tools

VERIFIED, PROBABLE, INSUFFICIENT = "VERIFIED", "PROBABLE", "INSUFFICIENT EVIDENCE"
HISTORY_TOOLS = {"find_similar_failures", "find_historical_cases", "find_historical_incidents"}

STOP = set("this that with from were have been into when they their there which because order orders failed failure "
           "error errors could would should about after before while then than also only".split())
CODE_REFS = re.compile(r"\b[\w$]+\.(?:java|py|properties|xml|ya?ml|json)\b(?::\d+)?|\bline\s+\d+\b|"
                       r"\b[a-z][\w$]*\(\)|\b[a-z][a-z0-9]*(?:\.[a-z0-9-]+){2,}(?:=\S+)?", re.I)


def _clip(text, n):
    text = " ".join(str(text or "").split())
    return text if len(text) <= n else text[:n - 3] + "..."


def _words(t):
    return {w for w in re.findall(r"[a-z]{4,}", (t or "").lower()) if w not in STOP}


def code_refs(text):
    """File names, file:line, 'line N', method() calls and configuration keys in a sentence."""
    out = []
    for m in CODE_REFS.findall(text or ""):
        m = m.rstrip(".,;:")
        if m.lower().startswith("line "):
            m = m.split()[-1]
        elif m.endswith("()"):
            m = m[:-2]
        if "=" in m:
            m = m.split("=", 1)[0]
        out.append(m)
    return out


def _refs(items, ev):
    found = []
    for x in items or []:
        found += [m.upper() for m in re.findall(r"[Ee]\d+", str(x))]
    found = list(dict.fromkeys(found))
    return [x for x in found if x in ev.items], [x for x in found if x not in ev.items]


def validate(ai, ev, known_text):
    known = (ev.all_text() + "\n" + known_text).lower()
    # a system / product NAME must be in THIS order's evidence - not only in history
    own = ("\n".join(x["text"] for x in ev.items.values() if x.get("tool") not in HISTORY_TOOLS)
           + "\n" + known_text).lower()
    out = {"summary": None, "confirmed": [], "unconfirmed": [], "root_cause": None, "impact": None,
           "recommendations": [], "preventive": [], "removed": [], "bad_refs": [], "refs_ok": 0,
           "where": None, "code_explanation": None, "unverified": [], "next_steps": [], "status": INSUFFICIENT}

    def unknown(text):
        miss = [t for t in tools.checkable(text) if t.lower() not in (own if re.fullmatch(r"[A-Za-z-]+", t) else known)]
        miss += [t for t in code_refs(text) if t.lower() not in known]
        return list(dict.fromkeys(miss))

    def judge(text, refs, need):
        cited_items = [ev.items[r] for r in refs]
        cited = " ".join(x["text"] for x in cited_items).lower()
        current = [x for x in cited_items if x.get("tool") not in HISTORY_TOOLS]
        toks, words = tools.checkable(text) + code_refs(text), _words(text)
        share = len(words & _words(cited)) / len(words) if words else 0
        ok = (bool(current) and all(t.lower() in cited for t in toks)
              and (share >= need or (toks and not words)))
        return VERIFIED if ok else PROBABLE

    def statement(item, need, label):
        text = _clip((item or {}).get("text"), 500)
        if not text:
            return None
        refs, bad = _refs((item or {}).get("evidence"), ev)
        out["bad_refs"] += bad
        miss = unknown(text)
        if miss:
            out["removed"].append((text, f"{label}mentions {', '.join(miss)} - not in this order's evidence"))
            return None
        out["refs_ok"] += len(refs)
        level = judge(text, refs, need)
        return {"text": text, "refs": refs, "level": level, "status": "confirmed" if level == VERIFIED else "likely"}

    for ob in (ai or {}).get("observations") or []:
        st = statement(ob, 0.5, "")
        if st:
            out["confirmed" if st["level"] == VERIFIED else "unconfirmed"].append(st)
    out["root_cause"] = statement((ai or {}).get("root_cause"), 0.6, "root cause ")
    out["where"] = statement((ai or {}).get("where"), 0.4, "location ")
    out["code_explanation"] = statement((ai or {}).get("code_explanation"), 0.5, "code explanation ")
    for field in ("summary", "impact"):
        text = _clip((ai or {}).get(field), 500)
        if text and unknown(text):
            out["removed"].append((text, f"{field} mentions {', '.join(unknown(text))} - not in this order's evidence"))
        elif text:
            out[field] = text
    for field, key in (("recommendations", "recommendations"), ("preventive_actions", "preventive"),
                       ("unverified", "unverified"), ("next_steps", "next_steps")):
        for x in ((ai or {}).get(field) or [])[:3]:
            text = _clip(x, 300)
            if text and unknown(text):
                out["removed"].append((text, f"mentions {', '.join(unknown(text))} - not in this order's evidence"))
            elif text:
                out[key].append(text)
    out["status"] = out["root_cause"]["level"] if out["root_cause"] else INSUFFICIENT
    return out
