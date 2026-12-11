"""
PLATFORM HEALTH of the AI agent (27-Nov) - read only, from data the system already records. No LLM call, no network
call: the dashboard's AI Agent page shows it in a collapsed box, and the AI agent (T7) writes one line per minute to
its log.

  AI calls        number, average and slowest LLM call in the last hour; calls per investigated order
  investigations  finished in the last hour, average duration, failed, partial; waiting in the queue
  sources         investigations in the last hour where Splunk or GitHub could not be used
  storage         size of operations.db (the operational store)
  machine         CPU and RAM of this machine (only if the psutil package is installed - otherwise 'not measured')
Not measured here (say so, never guess): Kafka consumer lag, the Ollama container's own CPU / RAM - see the
sidebar's source status and 'docker stats ollama' on the VM.

Thresholds turn a line amber or red (THRESHOLDS below; change them here).
"""
import os
from datetime import datetime, timedelta, timezone

import event_store

GREEN, AMBER, RED, GREY = "ok", "amber", "red", "not measured"
THRESHOLDS = {                     # (amber from, red from)
    "llm_avg_s": (180, 300), "llm_max_s": (300, 420), "queue": (5, 20), "failed": (1, 3),
    "db_mb": (500, 2000), "cpu_pct": (85, 95), "ram_pct": (85, 95), "source_errors": (1, 3),
}


def _level(key, value):
    if value is None:
        return GREY
    amber, red = THRESHOLDS[key]
    return RED if value >= red else AMBER if value >= amber else GREEN


def _parse(x):
    try:
        t = datetime.fromisoformat(str(x).replace("Z", "+00:00"))
        return t if t.tzinfo else t.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


def collect(hours=1):
    """-> {'rows': [(label, value text, level)], 'measured_at'}."""
    now = datetime.now(timezone.utc)
    since = now - timedelta(hours=hours)
    rows = event_store.ai_overview()
    queue = sum(1 for r in rows if r["status"] == "queued")
    recent = [r for r in rows if r["kind"] == "order" and r["status"] in ("done", "error")
              and (_parse(r.get("finished_at")) or since - timedelta(seconds=1)) >= since]
    calls, secs, failed, partial, src_err, orders_with_calls = [], [], 0, 0, 0, 0
    for r in recent:
        if r["status"] == "error":
            failed += 1
        full = event_store.ai_get(r["key"]) or {}
        meta = full.get("meta") or {}
        if meta.get("partial"):
            partial += 1
        flow = meta.get("flow") or {}
        llm = [x for x in flow.get("llm") or [] if isinstance(x, dict) and x.get("seconds") is not None]
        if llm:
            orders_with_calls += 1
        calls += [float(x["seconds"]) for x in llm]
        if r.get("seconds") is not None:
            secs.append(float(r["seconds"]))
        agents = {a.get("id"): a for a in flow.get("agents") or []}
        if any((agents.get(a) or {}).get("status") == "Failed" for a in ("splunk_detective", "code_investigator")):
            src_err += 1
    avg = round(sum(calls) / len(calls), 1) if calls else None
    mx = round(max(calls), 1) if calls else None
    try:
        db_mb = round(os.path.getsize(event_store.DB_PATH) / 1e6, 1)
    except OSError:
        db_mb = None
    cpu = ram = None
    try:
        import psutil
        cpu, ram = psutil.cpu_percent(interval=None), psutil.virtual_memory().percent
    except ImportError:
        pass
    out = [
        ("LLM calls (last hour)", f"{len(calls)} call(s)" + (f" · {len(calls) / orders_with_calls:.1f} per order"
                                                             if orders_with_calls else ""), GREEN),
        ("Average LLM call", f"{avg} s" if avg is not None else "no call in the last hour", _level("llm_avg_s", avg)),
        ("Slowest LLM call", f"{mx} s" if mx is not None else "-", _level("llm_max_s", mx)),
        ("Investigations finished (last hour)", f"{len(recent)}" + (f" · average {sum(secs) / len(secs) / 60:.1f} min"
                                                                    if secs else ""), GREEN),
        ("Failed investigations", f"{failed}", _level("failed", failed)),
        ("Partial investigations", f"{partial}", AMBER if partial else GREEN),
        ("Waiting in the queue", f"{queue}", _level("queue", queue)),
        ("Splunk / GitHub not usable", f"{src_err} investigation(s)", _level("source_errors", src_err)),
        ("Operational store (SQLite)", f"{db_mb} MB" if db_mb is not None else "-", _level("db_mb", db_mb)),
        ("CPU of this machine", f"{cpu:.0f} %" if cpu is not None else "not measured (pip install psutil)",
         _level("cpu_pct", cpu)),
        ("RAM of this machine", f"{ram:.0f} %" if ram is not None else "not measured (pip install psutil)",
         _level("ram_pct", ram)),
        ("Kafka consumer lag", "not measured here - see the sidebar's Kafka status", GREY),
    ]
    return {"rows": out, "measured_at": now}


def line():
    """One log line (AI agent, every minute)."""
    h = collect()
    worst = RED if any(x[2] == RED for x in h["rows"]) else AMBER if any(x[2] == AMBER for x in h["rows"]) else GREEN
    keep = ("LLM calls (last hour)", "Average LLM call", "Waiting in the queue", "Failed investigations",
            "Operational store (SQLite)")
    return f"Health {worst.upper()}: " + " · ".join(f"{k}: {v}" for k, v, _ in h["rows"] if k in keep)
