"""
The data behind the dashboard's pop-ups (IO order, AppDynamics alert, ServiceNow incident): the record itself,
its journey through the pipeline with real times, what it is linked to, and what the AI did with it.

Everything comes from real data, nothing is typed in:
  - source times      : MongoDB createdDate, AppDynamics event time, ServiceNow 'updated', Splunk log timestamps
  - Kafka -> store    : received_at in the operational store (SQLite operations.db), set by kafka_consumer.py
  - incidents         : the open incident for the order's error (incident_match.py: the error in its short
                        description; incidents belong to IO orders only)
  - same time window  : AppDynamics alerts / orders whose times overlap (shown as a time match, not as a link)
  - AI activity       : the AI lines of the shared demo log logs/io_demo.log (what the AI really read, and when)
"""
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import analytics
import event_store

sys.path.append(str(Path(__file__).resolve().parent.parent))         # the C:/poc folder: shared demo log
from demo_log import LOG_FILE  # noqa: E402

IST = timezone(timedelta(hours=5, minutes=30))
RESENT_AFTER = timedelta(minutes=10)      # stored much later than it happened = re-sent after a producer restart
WINDOW_BEFORE = timedelta(minutes=30)     # AppD alerts up to 30 min before an order count as 'same time window'
LOG_TAIL_BYTES = 3_000_000                # only the end of a long demo log is read (fast)


def _rows(sql, *args):
    con = event_store.connect()
    try:
        return [dict(r) for r in con.execute(sql, args).fetchall()]
    finally:
        con.close()


# ------------------------------------------------------------------ the record's own history, with Kafka times
def order_records(order_id):
    """Each MongoDB status record of the order, with the time the consumer stored it (from Kafka io-orders)."""
    rows = _rows("SELECT id, status, message, createdDate, received_at FROM io_orders WHERE orderId=? ORDER BY id",
                 order_id)
    for r in rows:
        r["created"] = analytics.parse_utc(r["createdDate"])
        r["received"] = analytics.parse_utc(r["received_at"])
    rows.sort(key=lambda r: (r["created"] or analytics.now_utc(), r["id"]))
    return rows


def alert_records(alert_id):
    """Each AppDynamics event of the alert (open, upgrade, downgrade, close), with the time it was stored."""
    rows = _rows("SELECT event_id, alert_status, event_type, severity, summary, time, received_at "
                 "FROM appdynamics_alerts WHERE alert_id=?", str(alert_id))
    for r in rows:
        r["t"] = analytics.parse_utc(r["time"])
        r["received"] = analytics.parse_utc(r["received_at"])
    rows.sort(key=lambda r: (r["t"] or analytics.now_utc(), r["event_id"]))
    return rows


def incident_versions(number, correlation_id=None):
    """Each version of the incident received from Kafka (New -> In Progress ...). A version re-sent after a
    producer restart is shown once, with the time it was first stored. With correlation_id, only the versions
    that belong to that order: an incident NUMBER re-used for another order (e.g. after a demo reset) never mixes
    in another order's history."""
    out, seen = [], set()
    for r in _rows("SELECT state, priority, assigned_to, short_description, correlation_id, updated, received_at "
                   "FROM servicenow_history WHERE number=? ORDER BY hid", number):
        if correlation_id is not None and (r["correlation_id"] or "") != correlation_id:
            continue
        key = (r["state"], r["assigned_to"], r["updated"])
        if key in seen:
            continue
        seen.add(key)
        r["t"] = analytics.parse_local(r["updated"])
        r["received"] = analytics.parse_utc(r["received_at"])
        out.append(r)
    out.sort(key=lambda r: r["t"] or analytics.now_utc())
    return out


def kafka_hop(happened, received):
    """'stored 4 s later' - or, for an old record sent again after a restart, says so (no misleading delay)."""
    if not happened or not received:
        return ""
    gap = received - happened
    if gap < timedelta(0):
        return "stored by the consumer"
    if gap > RESENT_AFTER:
        return "stored again after a producer restart"
    return f"stored {gap.total_seconds():.0f} s later"


# ------------------------------------------------------------------ same time window (time match, not a link)
def alerts_in_window(alerts, start, end):
    """Health-rule alerts that were open at some point between start and end."""
    if not start or not end:
        return []
    lo = start - WINDOW_BEFORE
    out = []
    for a in alerts:
        if a["state"] not in ("OPEN", "CLOSED") or not a["first_seen"]:
            continue
        closed = a["last_update"] if a["state"] == "CLOSED" else analytics.now_utc()
        if a["first_seen"] <= end and closed >= lo:
            out.append(a)
    return out


def orders_in_window(orders, start, end):
    """Orders that failed between start and end (e.g. while an alert was open)."""
    if not start or not end:
        return []
    return [o for o in orders if o["status"] == "ERROR" and o["last_update"] and start <= o["last_update"] <= end]


# ------------------------------------------------------------------ what the AI did (from the demo log)
_LINE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) IST \| (.{16}) \| (.*)$")


def _ai_lines():
    try:
        with open(LOG_FILE, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - LOG_TAIL_BYTES))
            text = f.read().decode("utf-8", errors="replace")
    except OSError:
        return []
    out = []
    for line in text.splitlines():
        m = _LINE.match(line)
        if m and m.group(2).strip() == "AI":
            t = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=IST)
            out.append((t, m.group(3)))
    return out


def ai_runs(keys, limit=2):
    """The latest AI answers that involved one of the keys (order id, incident number, tier, alert id): the
    question and every step the AI wrote to the demo log, newest first."""
    keys = [k.lower() for k in keys if k]
    runs, cur = [], None
    for t, text in _ai_lines():
        if text.startswith("Question received:"):
            cur = {"start": t, "question": text.split(":", 1)[1].strip(), "steps": [], "done": None}
            runs.append(cur)
        elif cur is not None:
            if text.startswith("Answer ready"):
                cur["done"] = (t, text)
                cur = None
            elif not text.startswith("AI insights"):
                cur["steps"].append((t, text))
    hits = [r for r in runs if any(k in " ".join([r["question"]] + [s for _, s in r["steps"]]).lower()
                                   for k in keys)]
    return list(reversed(hits))[:limit]


def in_insights(insights, keys):
    """The issue of the latest AI insights that mentions one of the keys, or None."""
    res = (insights or {}).get("result") or {}
    keys = [k.lower() for k in keys if k]
    for x in res.get("issues") or []:
        text = (x["title"] + " " + " ".join(t for _, t in x["evidence"])).lower()
        if any(k in text for k in keys):
            return x, res.get("generated_at")
    return None
