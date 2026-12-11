"""
SQLite store for the unified dashboard (operations.db, created beside this file).

Tables (one row per business key -> upsert, so repeats never duplicate):
  appdynamics_alerts    key event_id   (from topic appdynamics-alerts)
  servicenow_incidents  key sys_id     (from topic servicenow-incidents; a change replaces the old row)
  io_orders             key id         (from topic io-orders; one row per order status record)
  appdynamics_tiers     key application+tier  (monitored tiers, from the AppD producer's topology messages)
  servicenow_history    one row per received incident version (New -> In Progress ...), for the live events panel
  ai_results            key 'order:<id>' / 'alert:<id>'  - prepared IN ADVANCE by the AI agent (ai_agent.py): the
                        diagnosis and resolution steps, and for a failed order its RCA document (PDF)
Read functions return lists of dicts (ready for pandas). received_at = when the message arrived from Kafka (UTC).
"""
import json
import sqlite3
from pathlib import Path

DB_PATH = Path(__file__).parent / "operations.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS appdynamics_alerts (
    event_id INTEGER PRIMARY KEY, alert_id TEXT, alert_id_source TEXT, alert_status TEXT, application TEXT,
    event_type TEXT, severity TEXT, summary TEXT, tier TEXT, node TEXT, health_rule TEXT, time TEXT, link TEXT,
    raw TEXT, received_at TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')));
CREATE TABLE IF NOT EXISTS servicenow_incidents (
    sys_id TEXT PRIMARY KEY, number TEXT, short_description TEXT, description TEXT, priority TEXT, state TEXT,
    assignment_group TEXT, assigned_to TEXT, category TEXT, correlation_id TEXT, updated TEXT,
    raw TEXT, received_at TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')));
CREATE TABLE IF NOT EXISTS io_orders (
    id INTEGER PRIMARY KEY, orderId TEXT, orderType TEXT, executionMode TEXT, csiAppId TEXT, stack TEXT,
    status TEXT, message TEXT, spec TEXT, spec_text TEXT, createdDate TEXT,
    raw TEXT, received_at TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')));
CREATE TABLE IF NOT EXISTS appdynamics_tiers (
    application TEXT, tier TEXT, nodes INTEGER, received_at TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    last_seen TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')), PRIMARY KEY (application, tier));
CREATE TABLE IF NOT EXISTS servicenow_history (
    hid INTEGER PRIMARY KEY AUTOINCREMENT, sys_id TEXT, number TEXT, priority TEXT, state TEXT, assigned_to TEXT,
    short_description TEXT, correlation_id TEXT, updated TEXT,
    received_at TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')));
CREATE TABLE IF NOT EXISTS ai_results (
    key TEXT PRIMARY KEY, kind TEXT, fingerprint TEXT, status TEXT, requested INTEGER DEFAULT 0, queued_at TEXT,
    started_at TEXT, finished_at TEXT, seconds REAL, question TEXT, steps TEXT, answer TEXT, sources TEXT,
    meta TEXT, error TEXT, rca_id TEXT, rca_md TEXT, rca_pdf BLOB, rca_error TEXT);
CREATE TABLE IF NOT EXISTS incident_matches (
    order_id TEXT PRIMARY KEY, number TEXT, sys_id TEXT, how TEXT, reason TEXT, noted INTEGER DEFAULT 0,
    matched_at TEXT);
CREATE INDEX IF NOT EXISTS ix_alert_id ON appdynamics_alerts(alert_id);
CREATE INDEX IF NOT EXISTS ix_order_id ON io_orders(orderId);
"""

APPD_COLS = ["event_id", "alert_id", "alert_id_source", "alert_status", "application", "event_type", "severity",
             "summary", "tier", "node", "health_rule", "time", "link"]
SNOW_COLS = ["sys_id", "number", "short_description", "description", "priority", "state", "assignment_group",
             "assigned_to", "category", "correlation_id", "updated"]
ORDER_COLS = ["id", "orderId", "orderType", "executionMode", "csiAppId", "stack", "status", "message",
              "spec", "spec_text", "createdDate"]


def connect():
    con = sqlite3.connect(DB_PATH, timeout=10)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")        # dashboard can read while the consumer writes
    con.executescript(SCHEMA)
    if "last_seen" not in {r[1] for r in con.execute("PRAGMA table_info(appdynamics_tiers)")}:
        con.execute("ALTER TABLE appdynamics_tiers ADD COLUMN last_seen TEXT")     # a store from an earlier version
    return con


def _upsert(con, table, cols, key, rec):
    values = [str(rec.get(c)) if c == "alert_id" and rec.get(c) is not None else rec.get(c) for c in cols]
    values.append(json.dumps(rec))
    placeholders = ",".join("?" * (len(cols) + 1))
    updates = ",".join(f"{c}=excluded.{c}" for c in cols + ["raw"] if c != key)
    con.execute(f"INSERT INTO {table} ({','.join(cols)},raw) VALUES ({placeholders}) "
                f"ON CONFLICT({key}) DO UPDATE SET {updates}, "
                f"received_at=strftime('%Y-%m-%dT%H:%M:%fZ','now')", values)
    con.commit()


def upsert_appdynamics(con, rec):
    _upsert(con, "appdynamics_alerts", APPD_COLS, "event_id", rec)


def upsert_servicenow(con, rec):
    _upsert(con, "servicenow_incidents", SNOW_COLS, "sys_id", rec)
    con.execute("INSERT INTO servicenow_history (sys_id, number, priority, state, assigned_to, short_description, "
                "correlation_id, updated) VALUES (?,?,?,?,?,?,?,?)",
                [rec.get(c) for c in ("sys_id", "number", "priority", "state", "assigned_to", "short_description",
                                      "correlation_id", "updated")])
    con.commit()


def upsert_tier(con, rec):
    con.execute("INSERT INTO appdynamics_tiers (application, tier, nodes) VALUES (?,?,?) "
                "ON CONFLICT(application, tier) DO UPDATE SET nodes=excluded.nodes, "
                "last_seen=strftime('%Y-%m-%dT%H:%M:%fZ','now')",
                [rec.get("application"), rec.get("tier"), rec.get("nodes")])
    con.commit()


def upsert_order(con, rec):
    _upsert(con, "io_orders", ORDER_COLS, "id", rec)


def _rows(sql, *args):
    con = connect()
    try:
        return [dict(r) for r in con.execute(sql, args).fetchall()]
    finally:
        con.close()


def read_appdynamics():
    return _rows(f"SELECT {','.join(APPD_COLS)} FROM appdynamics_alerts ORDER BY time DESC, event_id DESC")


def read_servicenow():
    return _rows(f"SELECT {','.join(SNOW_COLS)} FROM servicenow_incidents ORDER BY number")


def read_orders():
    return _rows(f"SELECT {','.join(ORDER_COLS)} FROM io_orders ORDER BY createdDate DESC, id DESC")


def read_tiers():
    return _rows("SELECT application, tier, nodes, received_at, last_seen FROM appdynamics_tiers "
                 "ORDER BY application, tier")


def read_timeline():
    """Everything received, with the Kafka arrival time - for the "Latest live events" panel."""
    return {
        "appd": _rows(f"SELECT {','.join(APPD_COLS)}, received_at FROM appdynamics_alerts"),
        "snow": _rows("SELECT * FROM servicenow_history"),
        "orders": _rows(f"SELECT {','.join(ORDER_COLS)}, received_at FROM io_orders"),
    }


# ------------------------------------------------------------------ the incident found for a failed order (4-Dec)
# incident_match.py finds it by the ERROR (the short description), not by an id; the agents save what they found here
# so the dashboard, the chat and the RCA show the same incident. noted = the full work note was written by this order.
def match_save(order_id, number, sys_id, how, reason=""):
    con = connect()
    try:
        con.execute("INSERT INTO incident_matches (order_id, number, sys_id, how, reason, matched_at) "
                    "VALUES (?,?,?,?,?,?) ON CONFLICT(order_id) DO UPDATE SET number=excluded.number, "
                    "sys_id=excluded.sys_id, how=excluded.how, reason=excluded.reason, "
                    "matched_at=excluded.matched_at, noted=CASE WHEN incident_matches.number=excluded.number "
                    "THEN incident_matches.noted ELSE 0 END",
                    [order_id, number, sys_id, how, reason, _now_text()])
        con.commit()
    finally:
        con.close()


def match_noted(order_id):
    con = connect()
    try:
        con.execute("UPDATE incident_matches SET noted=1 WHERE order_id=?", [order_id])
        con.commit()
    finally:
        con.close()


def match_get(order_id):
    rows = _rows("SELECT * FROM incident_matches WHERE order_id=?", order_id)
    return rows[0] if rows else None


def match_all():
    return _rows("SELECT * FROM incident_matches ORDER BY matched_at")


# ------------------------------------------------------------------ AI results prepared in advance (ai_agent.py)
AI_JSON = ("steps", "sources", "meta")


def ai_get(key):
    """The AI agent's prepared result for one record (dict), or None. JSON fields come back as Python values."""
    rows = _rows("SELECT * FROM ai_results WHERE key=?", key)
    if not rows:
        return None
    r = rows[0]
    for c in AI_JSON:
        r[c] = json.loads(r[c]) if r[c] else ([] if c != "meta" else {})
    return r


def ai_save(key, **fields):
    """Insert or update one AI result (only the fields given)."""
    for c in AI_JSON:
        if c in fields:
            fields[c] = json.dumps(fields[c], default=str)
    con = connect()
    try:
        con.execute("INSERT INTO ai_results (key) VALUES (?) ON CONFLICT(key) DO NOTHING", [key])
        if fields:
            con.execute(f"UPDATE ai_results SET {','.join(f'{c}=?' for c in fields)} WHERE key=?",
                        list(fields.values()) + [key])
        con.commit()
    finally:
        con.close()


def ai_request(key, kind, question, again=False):
    """Ask the AI agent to prepare one record ahead of the others. again=True ('Ask the AI again'): the AI also
    learns the record's error type anew."""
    ai_save(key, kind=kind, question=question, status="queued", requested=2 if again else 1, fingerprint="",
            queued_at=_now_text())


def ai_queue():
    """Keys waiting for the AI agent, in the order it will take them (requested first, then newest first)."""
    return [r["key"] for r in _rows("SELECT key FROM ai_results WHERE status='queued' "
                                    "ORDER BY requested DESC, queued_at DESC")]


def ai_overview():
    return _rows("SELECT key, kind, status, requested, queued_at, started_at, finished_at, seconds FROM ai_results")


def _now_text():
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


# ------------------------------------------------------------------ what the AI agent has LEARNED, per error type
# Kept in its own file (ai_knowledge.db), so a demo reset (reset_demo.py empties operations.db) does not make the
# AI learn every error type again. One row per error type: an SOP error (e.g. ATM100), an error not in the SOP, or an
# AppDynamics health rule. The orders / alerts of that type get their answer from it at once.
KNOW_PATH = Path(__file__).parent / "ai_knowledge.db"


def _know():
    con = sqlite3.connect(KNOW_PATH, timeout=10)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("CREATE TABLE IF NOT EXISTS knowledge (signature TEXT PRIMARY KEY, kind TEXT, label TEXT, "
                "data TEXT, seconds REAL, learned_at TEXT, used INTEGER DEFAULT 0)")
    return con


def know_get(signature):
    con = _know()
    try:
        r = con.execute("SELECT * FROM knowledge WHERE signature=?", [signature]).fetchone()
        if not r:
            return None
        out = dict(r)
        out["data"] = json.loads(out["data"] or "{}")
        return out
    finally:
        con.close()


def know_put(signature, kind, label, data, seconds):
    con = _know()
    try:
        con.execute("INSERT INTO knowledge (signature, kind, label, data, seconds, learned_at) VALUES (?,?,?,?,?,?) "
                    "ON CONFLICT(signature) DO UPDATE SET kind=excluded.kind, label=excluded.label, data=excluded.data, "
                    "seconds=excluded.seconds, learned_at=excluded.learned_at",
                    [signature, kind, label, json.dumps(data, default=str), seconds, _now_text()])
        con.commit()
    finally:
        con.close()


def know_used(signature):
    con = _know()
    try:
        con.execute("UPDATE knowledge SET used = used + 1 WHERE signature=?", [signature])
        con.commit()
    finally:
        con.close()


def know_all():
    con = _know()
    try:
        return [dict(r) for r in con.execute("SELECT signature, kind, label, seconds, learned_at, used FROM knowledge")]
    finally:
        con.close()
