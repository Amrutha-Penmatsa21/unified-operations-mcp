import hashlib
import json
import os
import re
import time
from collections import defaultdict
from datetime import timedelta, timezone

import requests

import analytics
import rag
import sop_knowledge

OLLAMA_URL = os.getenv("OLLAMA_URL", "http://localhost:11434").rstrip("/")
MODEL = os.getenv("OLLAMA_MODEL", "llama3.2")
TIMEOUT = int(os.getenv("OLLAMA_TIMEOUT", "180"))
KEEP_ALIVE = os.getenv("OLLAMA_KEEP_ALIVE", "60m")
MAX_TOKENS = int(os.getenv("OLLAMA_MAX_TOKENS", "250"))
NUM_CTX = int(os.getenv("OLLAMA_NUM_CTX", "4096"))
RAG_CHUNKS = int(os.getenv("AI_RAG_CHUNKS", "4"))
HISTORY_MESSAGES = int(os.getenv("AI_HISTORY_MESSAGES", "6"))
CONTEXT_CHARS = int(os.getenv("AI_CONTEXT_CHARS", "5500"))
CACHE_MINUTES = int(os.getenv("AI_CACHE_MINUTES", "15"))
CHARS_PER_TOKEN = 3.5          # rough estimate for English/log text

SYSTEM = (
    "You are the AI operations analyst for the IO (Inventory Orchestration) service health dashboard. "
    "You receive EXACT data from AppDynamics, ServiceNow, IO orders (MongoDB) and Splunk logs, plus KNOWLEDGE "
    "retrieved from the SOP, internal runbooks and approved vendor documentation (each piece has an id in square "
    "brackets). Rules: use only numbers, IDs and log lines that appear in the RECORDS / CURRENT DATA - never invent "
    "them, and never take IDs or numbers from SOP examples (they are samples, not live records). If the data needed "
    "to answer is not given, say 'I don't have that information in the dashboard data.' Base the "
    "diagnosis on the log EVIDENCE and the resolution on the KNOWLEDGE, citing the knowledge id. If the KNOWLEDGE "
    "contains an SOP entry, give its resolution steps exactly as written in the SOP, in the same order, and do not "
    "add other steps. Use vendor documentation only if it is about the same product and error. If the KNOWLEDGE "
    "is empty or does not match the error, say 'No SOP entry found for this error' and give at most 3 general "
    "steps marked as general guidance. "
    "Keep the WHOLE answer under 120 words: at most 3 short headings, at most 3 bullets each (SOP steps are always "
    "given in full), no repetition.")

GREETING = re.compile(r"^\s*(hi+|hello|hey|hii+|good (morning|afternoon|evening)|thanks|thank you|ok|okay|"
                      r"namaste)\b[\s!.,?]*$", re.I)
HEALTH = re.compile(r"\b(health|overall|overview|summary|summari[sz]e|status|how many|count|open|critical|sla|"
                    r"at risk|today|right now|kpi|top issues?|worst|anomal|incidents?|alerts?)\b", re.I)
UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I)
SHORT_ID = re.compile(r"\b[0-9a-f]{8}\b", re.I)
INC = re.compile(r"\bINC\d{5,}\b", re.I)

GREETING_REPLY = ("Hello! I'm the IO operations assistant. I can list and count orders, incidents and alerts "
                  "(exact data), diagnose a failed order (give me the order ID), explain an error message, an "
                  "AppDynamics alert or a ServiceNow incident, and summarise the current service health.")

_cache = {}          # prompt hash -> (time, answer)


# ------------------------------------------------------------------ model status / speed
def available():
    try:
        r = requests.get(f"{OLLAMA_URL}/api/tags", timeout=5)
        r.raise_for_status()
        names = [m.get("name", "") for m in r.json().get("models", [])]
    except requests.RequestException as e:
        return False, f"Ollama not reachable at {OLLAMA_URL} ({type(e).__name__})"
    rag.ensure()                       # never waits: starts the vector index build in the background if needed
    st = rag.status()
    extra = "".join(f" {k}: {st[k]}." for k in ("building", "note") if st.get(k))
    return True, (f"LLM: {MODEL} on {OLLAMA_URL} (models: {', '.join(names) or 'none'}). RAG: {st['chunks']} "
                  f"knowledge chunks {st['by_kind']} - {rag.method_text()}.{extra} Limits: {RAG_CHUNKS} chunks, "
                  f"{HISTORY_MESSAGES} history messages, answer {MAX_TOKENS} tokens, context {NUM_CTX} tokens.")


def warmup():
    """Load the model into the server's memory before the first question, and start the RAG index build.
    num_ctx MUST be the same as in stream(): Ollama reloads the model when num_ctx changes."""
    rag.ensure()
    try:
        requests.post(f"{OLLAMA_URL}/api/chat", timeout=TIMEOUT, json={
            "model": MODEL, "stream": False, "keep_alive": KEEP_ALIVE,
            "messages": [{"role": "user", "content": "ok"}], "options": {"num_predict": 1, "num_ctx": NUM_CTX}})
        return True
    except requests.RequestException:
        return False


def benchmark(prompt_tokens=1500):
    """Measure the model with a prompt as big as a real question (about 1500 tokens, new text every run so the
    server cannot reuse a cached prompt). Shows where the time goes and estimates a real answer."""
    line = f"run {time.time():.0f}: 10:42:07.311 INFO Order-Service/ValidateRequest INBOUND SUCCESS order accepted. "
    filler = line * max(1, prompt_tokens // 25)
    t = time.time()
    r = requests.post(f"{OLLAMA_URL}/api/chat", timeout=TIMEOUT, json={
        "model": MODEL, "stream": False, "keep_alive": KEEP_ALIVE, "options": {"num_predict": 80, "num_ctx": NUM_CTX},
        "messages": [{"role": "user", "content": filler + "\nIn 3 short lines: what does this log show?"}]}).json()
    p_n, p_s = r.get("prompt_eval_count", 0), r.get("prompt_eval_duration", 0) / 1e9
    e_n, e_s = r.get("eval_count", 0), r.get("eval_duration", 0) / 1e9
    p_tps = p_n / p_s if p_s else None
    e_tps = e_n / e_s if e_s else None
    return {"total_seconds": round(time.time() - t, 1),
            "model_load_seconds": round(r.get("load_duration", 0) / 1e9, 1),
            "prompt_tokens": p_n, "prompt_seconds": round(p_s, 1),
            "prompt_tokens_per_second": round(p_tps, 1) if p_tps else None,
            "answer_tokens_per_second": round(e_tps, 1) if e_tps else None,
            "estimate_first_word_seconds": round(prompt_tokens / p_tps, 1) if p_tps else None,
            f"estimate_full_answer_seconds_{MAX_TOKENS}_tokens":
                round(prompt_tokens / p_tps + MAX_TOKENS / e_tps, 1) if p_tps and e_tps else None}


# ------------------------------------------------------------------ calling the model
def stream(messages):
    """Yield the answer piece by piece (for st.write_stream). Same prompt within CACHE_MINUTES -> cached answer."""
    key = hashlib.sha256(json.dumps(messages, sort_keys=True).encode()).hexdigest()
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < CACHE_MINUTES * 60:
        yield hit[1]
        return
    parts = []
    try:
        with requests.post(f"{OLLAMA_URL}/api/chat", stream=True, timeout=TIMEOUT, json={
                "model": MODEL, "stream": True, "keep_alive": KEEP_ALIVE, "messages": messages,
                "options": {"temperature": 0.1, "num_predict": MAX_TOKENS, "num_ctx": NUM_CTX}}) as r:
            r.raise_for_status()
            for line in r.iter_lines():
                if not line:
                    continue
                data = json.loads(line)
                piece = data.get("message", {}).get("content", "")
                if piece:
                    parts.append(piece)
                    yield piece
                if data.get("done"):
                    if data.get("done_reason") == "length":     # hit OLLAMA_MAX_TOKENS: say so, do not just stop
                        note = "\n\n*... answer shortened (length limit). Ask a follow-up question for more detail.*"
                        parts.append(note)
                        yield note
                    break
    except requests.RequestException as e:
        yield f"AI model not reachable ({type(e).__name__}). Check OLLAMA_URL={OLLAMA_URL}."
        return
    if parts:
        if len(_cache) > 200:
            _cache.clear()
        _cache[key] = (time.time(), "".join(parts))


def run(messages):
    """Non-streaming helper -> (text, error)."""
    text = "".join(stream(messages))
    return (None, text) if text.startswith("AI model not reachable") else (text, None)


# ------------------------------------------------------------------ evidence selection (logs)
def select_evidence(logs, max_lines=24):
    """Pick the log lines needed for a diagnosis instead of cutting the log blindly.
    - focus on the latest FAILED attempt (correlationId); otherwise the latest attempt
    - keep every WARN/ERROR line with errorCode, exception and stack trace
    - keep the 2 steps before the first WARN/ERROR (time window leading to the failure) and everything after it
    - summarise the earlier successful steps in one line, and every other attempt in one line"""
    if not logs:
        return ""
    attempts = defaultdict(list)
    for e in logs:
        attempts[e.get("correlationId", "-")].append(e)
    ordered = sorted(attempts.values(), key=lambda a: a[0].get("timestamp", ""))
    failed = [a for a in ordered if any(e.get("level") == "ERROR" for e in a)]
    focus = failed[-1] if failed else ordered[-1]
    problem = [i for i, e in enumerate(focus) if e.get("level") in ("WARN", "ERROR")]
    start = max(0, problem[0] - 2) if problem else max(0, len(focus) - 4)
    ok_steps = list(dict.fromkeys(e["service"] for e in focus[:start] if e.get("status") in ("SUCCESS", "RECEIVED")))
    lines = [f"Attempt {focus[0].get('correlationId')} started {focus[0].get('timestamp', '')[:19]}Z"
             + (f"; steps completed OK before the window: {' -> '.join(ok_steps)}" if ok_steps else "")]
    window = focus[start:]
    if len(window) > max_lines:                        # never drop WARN/ERROR lines, thin out INFO lines only
        window = [e for e in window if e.get("level") in ("WARN", "ERROR")] or window[-max_lines:]
    for e in window:
        line = (f"{e.get('timestamp', '')[11:23]} {e.get('level')} {e.get('service')}/{e.get('operation')} "
                f"{e.get('direction', '')} {e.get('status')}: {e.get('message', '')[:240]}")
        if e.get("errorCode"):
            line += f" | errorCode={e['errorCode']}"
        if e.get("exception"):
            line += f" | exception={e['exception']}"
        if e.get("stackTrace"):
            line += "\n    " + "\n    ".join(str(e["stackTrace"]).splitlines()[:8])
        lines.append(line)
    for a in ordered:
        if a is not focus:
            last = a[-1]
            lines.append(f"Other attempt {a[0].get('correlationId')} ({a[0].get('timestamp', '')[:19]}Z): last step "
                         f"{last.get('service')} {last.get('status')}"
                         + (" - FAILED" if any(e.get("level") == "ERROR" for e in a) else ""))
    return "\n".join(lines)


# ------------------------------------------------------------------ context building
def _fit(question, records, facts, knowledge_results):
    """Assemble the user message inside CONTEXT_CHARS. Order of importance: records/evidence (always),
    facts, then the relevant knowledge chunks (up to 5; only chunks that passed the relevance check in rag.py)."""
    budget = CONTEXT_CHARS
    parts = [f"QUESTION: {question}"]
    if records:
        parts.append("RELEVANT RECORDS AND LOG EVIDENCE:\n" + records[:max(1500, budget // 2)])
    used = sum(len(p) for p in parts)
    if facts and used + len(facts) < budget:
        parts.append("CURRENT DATA (exact):\n" + facts)
        used += len(facts)
    chosen = []
    for i, r in enumerate(knowledge_results):
        text = rag.as_context([r], max_chars=700)
        if i < 3 or used + len(text) < budget:
            chosen.append(r)
            used += len(text)
    parts.append("KNOWLEDGE (retrieved by RAG):\n" + (rag.as_context(chosen, max_chars=700) or "none"))
    return "\n\n".join(parts), chosen


def _history(history):
    """Last HISTORY_MESSAGES messages verbatim (shortened); older user questions summarised in one line."""
    history = [m for m in history if not m["content"].startswith("AI model not reachable")]
    recent = history[-HISTORY_MESSAGES:]
    older = [m["content"][:80] for m in history[:-HISTORY_MESSAGES] if m["role"] == "user"]
    summary = ("Earlier in this conversation the user asked about: " + "; ".join(older)) if older else ""
    msgs = [{"role": m["role"], "content": m["content"][:450]} for m in recent]
    return summary, msgs


def _within_window(messages):
    """Make sure prompt + answer fit the model's context window; drop oldest history first."""
    def tokens(ms):
        return sum(len(m["content"]) for m in ms) / CHARS_PER_TOKEN
    while tokens(messages) + MAX_TOKENS > NUM_CTX * 0.95 and len(messages) > 2:
        messages.pop(1)
    return messages


# ------------------------------------------------------------------ exact data questions (answered by code)
IST = timezone(timedelta(hours=5, minutes=30))
DATA_Q = re.compile(r"\b(list|show|give|display|which|what are|all|how many|count|number of|ids?|names?)\b", re.I)
NOT_DATA = re.compile(r"\b(why|explain|cause|root cause|fix|resolve|resolution|troubleshoot|recommend|should)\b", re.I)
MAX_ROWS = 25


def _ist(t):
    return t.astimezone(IST).strftime("%d-%b %H:%M") if t else ""


def _table(headers, rows):
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    out += ["| " + " | ".join(str(x).replace("|", "/") for x in r) + " |" for r in rows[:MAX_ROWS]]
    if len(rows) > MAX_ROWS:
        out.append(f"\n... and {len(rows) - MAX_ROWS} more - see the tab on the dashboard.")
    return "\n".join(out)


ERROR_WORDS = {"ansible", "playbook", "host", "inventory", "server", "template", "validation", "vra", "vraa100",
               "snw100", "atm100", "job", "vm", "creation", "appid", "instance", "decommissioned"}


def _error_words(q):
    """Error-type words in the question (a fixed list, so normal words like 'the' or 'out' never filter)."""
    return set(re.findall(r"[a-z0-9]+", q)) & ERROR_WORDS


def _category_filter(words, orders):
    """Orders whose error category or error message contains one of the error-type words."""
    return [o for o in orders if words & set(re.findall(r"[a-z0-9]+", f"{o['error_category']} {o['last_error']}".lower()))]


def answer_data(question, snapshot):
    """Exact answer for list/count questions about orders, incidents and alerts - built by code from the live
    data, so it is always complete and correct. Returns markdown, or None if this is not a data question."""
    q = question.lower()
    if not DATA_Q.search(q) or (NOT_DATA.search(q) and not re.search(r"how many|count|number of|list", q)):
        return None
    count_only = bool(re.search(r"how many|count|number of", q))
    notes = []

    def keep(rows, pattern, label, test):
        """If the question contains `pattern`, keep only the rows that pass `test` and remember the filter."""
        if re.search(pattern, q):
            notes.append(label)
            return [r for r in rows if test(r)]
        return rows

    if re.search(r"\b(incidents?|tickets?|servicenow|snow)\b", q):
        rows = snapshot["incidents"]
        rows = keep(rows, r"\bopen\b|not resolved|active", "open", lambda i: i["open"])
        rows = keep(rows, r"resolved|closed", "resolved/closed", lambda i: not i["open"])
        rows = keep(rows, r"\bp1\b|critical", "P1 critical", lambda i: i["priority"].startswith("1"))
        rows = keep(rows, r"\bp2\b|\bhigh\b", "P2 high", lambda i: i["priority"].startswith("2"))
        rows = keep(rows, r"unassigned|not assigned", "unassigned", lambda i: not i["assigned_to"])
        rows = keep(rows, r"in progress", "in progress", lambda i: i["state"] == "In Progress")
        what, src = "ServiceNow incidents", "ServiceNow via Kafka"
        table = _table(["Number", "Priority", "State", "Assignment group", "Assigned to", "Short description"],
                       [[i["number"], i["priority"], i["state"], i["assignment_group"], i["assigned_to"] or "-",
                         i["short_description"]] for i in rows])
    elif re.search(r"\b(alerts?|appd|appdynamics|violations?|events?)\b", q):
        rows = snapshot["alerts"]
        if not re.search(r"\bevents?\b|all alerts", q):
            rows = [a for a in rows if a["state"] in ("OPEN", "CLOSED")]     # health-rule violations only
        rows = keep(rows, r"\bopen\b|active|current", "open", lambda a: a["state"] == "OPEN")
        rows = keep(rows, r"closed", "closed", lambda a: a["state"] == "CLOSED")
        rows = keep(rows, r"critical", "critical", lambda a: a["severity"] == "Critical")
        rows = keep(rows, r"warning", "warning", lambda a: a["severity"] == "Warning")
        what, src = "AppDynamics alerts", "AppDynamics via Kafka"
        table = _table(["Alert id", "State", "Severity", "Application / tier", "Health rule / event", "Last update (IST)"],
                       [[a["alert_id"], a["state"], a["severity"], f"{a['application']} / {a['tier']}",
                         a["health_rule"] or a["kind"], _ist(a["last_update"])] for a in rows])
    elif re.search(r"\borders?\b", q):
        rows = snapshot["orders"]
        err_words = _error_words(q)
        failed_q = r"fail" if err_words else r"fail|\berrors?\b"     # 'template errors' = error type, not status
        rows = keep(rows, failed_q, "failed (latest status ERROR)", lambda o: o["status"] == "ERROR")
        rows = keep(rows, r"success|succeed|completed", "successful", lambda o: o["status"] == "SUCCESS")
        rows = keep(rows, r"recover", "recovered after a failure", lambda o: o["recovered"])
        rows = keep(rows, r"pending", "pending", lambda o: o["status"] == "PENDING")
        rows = keep(rows, r"planned", "planned", lambda o: o["status"] == "PLANNED")
        rows = keep(rows, r"\b(open|in progress|running)\b", "open", lambda o: o["status"] in ("PLANNED", "PENDING"))
        stacks = [o for o in rows if o["stack"] and o["stack"].lower() in q]
        if stacks:
            rows = stacks
            notes.append("stack " + stacks[0]["stack"])
        if err_words:
            rows = _category_filter(err_words, rows)
            notes.append("error mentions: " + ", ".join(sorted(err_words)))
        what, src = "IO orders", "MongoDB via Kafka"
        table = _table(["Order ID", "Status", "Type", "Stack", "Error category", "Attempts", "Last update (IST)"],
                       [[o["orderId"], o["status"], o["orderType"], o["stack"], o["error_category"] or "-",
                         o["attempts"], _ist(o["last_update"])] for o in rows])
    else:
        return None
    head = f"**{len(rows)} {what}**" + (f" ({'; '.join(notes)})" if notes else "")
    tail = f"\n\n*Exact data from {src}, generated by code (not by the AI model).*"
    if not rows:
        return head + " - none match." + tail
    if count_only and len(rows) > 10:
        return head + "." + tail
    return head + ":\n\n" + table + tail


def classify(question, snapshot):
    q = question.strip()
    if GREETING.match(q):
        return "greeting"
    ids = {m.lower() for m in UUID.findall(q)} | {m.lower() for m in SHORT_ID.findall(q)}
    if any(o["orderId"].lower() in ids or o["orderId"][:8].lower() in ids for o in snapshot["orders"]):
        return "order"
    if INC.search(q):
        return "incident"
    if answer_data(q, snapshot) is not None:
        return "data"
    if HEALTH.search(q):
        return "health"
    return "knowledge"


def _order_records(question, snapshot, log_lookup):
    ids = {m.lower() for m in UUID.findall(question)} | {m.lower() for m in SHORT_ID.findall(question)}
    parts, errors = [], []
    for o in snapshot["orders"]:
        if o["orderId"].lower() in ids or o["orderId"][:8].lower() in ids:
            hist = "; ".join(f"{h['status']} {h['message'][:140]}" for h in o["history"])
            parts.append(f"ORDER {o['orderId']}: latest status {o['status']}, type {o['orderType']}, stack "
                         f"{o['stack']}, attempts {o['attempts']} (failed {o['failed_attempts']}). History: {hist}")
            if log_lookup:
                logs, src = log_lookup(o["orderId"])
                parts.append(f"LOG EVIDENCE ({src.split(' - ')[0]}):\n{select_evidence(logs)}")
            links = analytics.incidents_for(o, snapshot["incidents"])
            parts += [f"INCIDENT FOR THIS ERROR {i['number']} {i['priority']} {i['state']}: {i['short_description']}"
                      for i in links]
            errors.append(o["last_error"])
    return "\n".join(parts), " ".join(e for e in errors if e)


def _incident_records(question, snapshot):
    parts = []
    for num in {m.upper() for m in INC.findall(question)}:
        for i in snapshot["incidents"]:
            if i["number"].upper() == num:
                parts.append(f"INCIDENT {i['number']}: {i['priority']} {i['state']} group {i['assignment_group']} "
                             f"assigned {i['assigned_to'] or 'UNASSIGNED'}: {i['short_description']} - "
                             f"{i['description']}")
                for o in analytics.incidents_orders(i, snapshot["orders"]):
                    parts.append(f"FAILED IO ORDER WITH THIS ERROR {o['orderId']}: order {o['status']}: "
                                 f"{(o['last_error'] or o['message'])[:80]}")
    return "\n".join(parts)


def _affected_orders(question, snapshot):
    sop = sop_knowledge.match(question)
    if not sop:
        return ""
    hits = [o for o in snapshot["orders"] if o["status"] == "ERROR" and sop_knowledge.match(o["last_error"]) is sop]
    if not hits:
        return ""
    return (f"Currently failed orders with this error type ({sop['category']}): " +
            ", ".join(f"{o['orderId']} ({o['stack']})" for o in hits[:5]))


def prepare_ask(question, history, snapshot, log_lookup=None):
    """-> dict(intent, instant (text or None), messages, retrieved)."""
    intent = classify(question, snapshot)
    if intent == "greeting":
        return {"intent": intent, "instant": GREETING_REPLY, "messages": None, "retrieved": []}
    if intent == "data":
        return {"intent": intent, "instant": answer_data(question, snapshot), "messages": None, "retrieved": []}
    records, facts, query = "", "", question
    if intent == "order":
        records, err = _order_records(question, snapshot, log_lookup)
        query = f"{question} {err}"
    elif intent == "incident":
        records = _incident_records(question, snapshot)
        query = f"{question} {records[:400]}"
    elif intent == "health":
        facts = analytics.build_facts(snapshot, max_items=4)
    else:
        records = _affected_orders(question, snapshot)
    k = RAG_CHUNKS + (1 if intent == "knowledge" else 0)
    retrieved = rag.search(query, k=min(max(k, 3), 5))
    user, chosen = _fit(question, records, facts, retrieved)
    summary, hist = _history(history)
    system = SYSTEM + (f"\n{summary}" if summary else "")
    messages = _within_window([{"role": "system", "content": system}] + hist + [{"role": "user", "content": user}])
    return {"intent": intent, "instant": None, "messages": messages, "retrieved": chosen}


# ------------------------------------------------------------------ dashboard buttons
def prepare_briefing(snapshot):
    """Executive briefing. Knowledge: the exact SOP entry of each failed-order error (found by rule, no model call),
    a search only for errors the SOP does not cover, and ONE search for the open AppDynamics alerts."""
    facts = analytics.build_facts(snapshot, max_items=5)
    rag.ensure()
    chunks = {c["id"]: c for c in rag._index["chunks"]}
    best = {}
    for err in dict.fromkeys(o["last_error"] for o in snapshot["orders"] if o["status"] == "ERROR"):
        sop = sop_knowledge.match(err)
        if sop and f"SOP-{sop['key']}" in chunks:
            best.setdefault(f"SOP-{sop['key']}", (1.0, chunks[f"SOP-{sop['key']}"]))
        else:
            for s, c in rag.search(err, k=1):
                best.setdefault(c["id"], (s, c))
    rules = list(dict.fromkeys(a["health_rule"] or a["kind"] for a in snapshot["alerts"] if a["state"] == "OPEN"))[:2]
    if rules:
        for s, c in rag.search("AppDynamics alert " + " ".join(rules), k=2):
            best.setdefault(c["id"], (s, c))
    retrieved = sorted(best.values(), key=lambda x: -x[0])[:RAG_CHUNKS]
    user, chosen = _fit("Executive briefing for directors (the exact numbers are already on the dashboard cards, "
                        "so do not list them). Format: 'Overall:' one sentence. Then 'Top 3 issues:' - for each, one "
                        "line: issue - likely root cause - recommended action [knowledge id]. Then 'Risk to watch:' "
                        "one line. Under 110 words.", "", facts, retrieved)
    return [{"role": "system", "content": SYSTEM}, {"role": "user", "content": user}], chosen


def prepare_order_rca(order, logs, incidents):
    evidence = select_evidence(logs)
    fp = next((e for e in logs if e.get("level") == "ERROR" and e.get("service") != "Order-Completion"), None)
    query = f"{order['last_error']} {fp['service'] + ' ' + fp.get('exception', '') if fp else ''}".strip()
    retrieved = rag.search(query or order["orderType"], k=RAG_CHUNKS)
    inc = "\n".join(f"INCIDENT FOR THIS ERROR {i['number']} {i['priority']} {i['state']}: {i['short_description']}"
                    for i in incidents)
    records = (f"ORDER {order['orderId']} type {order['orderType']} stack {order['stack']}, latest status "
               f"{order['status']}, attempts {order['attempts']} (failed {order['failed_attempts']}).\n"
               f"Error message: {order['last_error'] or 'none'}\nLOG EVIDENCE:\n{evidence or 'no logs'}\n{inc}")
    user, chosen = _fit("Diagnose this order: 1) which microservice/step failed and the exception, 2) probable "
                        "root cause backed by the log evidence, 3) resolution steps citing knowledge ids, "
                        "4) has the order recovered, and the next action.", records, "", retrieved)
    return [{"role": "system", "content": SYSTEM}, {"role": "user", "content": user}], chosen


def prepare_alert(alert, incidents):
    retrieved = rag.search(f"{alert['health_rule'] or alert['kind']} {alert['summary']}", k=RAG_CHUNKS)
    events = "\n".join(f"{e['time'][11:19]} {e['alert_status']} {e['event_type']} {e['severity']}: {e['summary'][:160]}"
                       for e in alert["events"][-8:])
    records = (f"APPDYNAMICS ALERT {alert['alert_id']} ({alert['kind']}) on {alert['application']}/{alert['tier']} "
               f"node {alert['node']}, health rule '{alert['health_rule']}', state {alert['state']}, severity "
               f"{alert['severity']}.\nEvent history:\n{events}")
    user, chosen = _fit("Explain what this alert means, the likely cause, the impact on this service and the "
                        "next troubleshooting steps citing knowledge ids.", records, "", retrieved)
    return [{"role": "system", "content": SYSTEM}, {"role": "user", "content": user}], chosen
