"""
Runs the demo USE CASES live, step by step, with a pause between steps. Each step really happens in its source
system, and the normal pipeline carries it to the dashboard:

  AppDynamics mock  -> appd producer      -> Kafka appdynamics-alerts   \
  MongoDB orders    -> mongo producer     -> Kafka io-orders             >  consumer -> dashboard (+ AI)
  ServiceNow file   -> servicenow producer-> Kafka servicenow-incidents /
  Splunk            <- the order's service-by-service logs (searched by the dashboard and the AI)

Every step is written with its time (IST) to the ONE shared demo log logs/io_demo.log, together with the lines of
AppDynamics, the producers (Kafka), the consumer (dashboard) and the AI - open it next to the dashboard.

Use case 1 - An IO order fails in MongoDB (VRAA100) with its Splunk logs, a P1 incident is raised in ServiceNow
             for the order, and the AI agent prepares the diagnosis, the SOP fix and the RCA document by itself.
Use case 2 - AppDynamics: an alert on MAPPING_SERVICE -> fix -> recovery. AppDynamics is a separate system:
             no ServiceNow incident is raised for an AppDynamics alert (operations team decision).

Before: reset_demo.py, then start the AppDynamics mock with $env:APPD_QUIET = "1", the consumer, the 3 producers
and the dashboard.

Live mode - keeps the demo running until Ctrl+C: every cycle a new IO order goes PLANNED -> PENDING -> SUCCESS or
ERROR (with its Splunk logs); a failed order gets a ServiceNow incident (incidents are for IO orders only), which
is assigned in a later cycle (never resolved); and every other cycle, separately, an AppDynamics problem starts on
the next tier (JVM heap, response time, error rate) and recovers by itself after a few minutes, as real AppDynamics
alerts do.

Run:  python run_usecases.py            -> use case 1, then use case 2
      python run_usecases.py 1          -> only use case 1   (or 2)
      python run_usecases.py --pause 45 -> 45 seconds between steps (default 30)
      python run_usecases.py live       -> live mode, a new cycle every 2 minutes, until Ctrl+C
      python run_usecases.py live --every 180   -> a new cycle every 3 minutes
      python run_usecases.py demo       -> use case 1, then live mode until Ctrl+C (used by start_demo.py)
"""
import base64
import json
import os
import random
import sqlite3
import subprocess
import re
import sys
import tempfile
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from pymongo import MongoClient

BASE = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(BASE), str(BASE / "mock" / "io_orders")]
import generate_splunk_logs as gsl  # noqa: E402  (same log format as the existing sample logs)
from demo_log import LOG_FILE, log as demo_log  # noqa: E402
from new_order import ERRORS  # noqa: E402  (the same sample errors as the existing orders)
from order_ids import next_record_id  # noqa: E402  (atomic record ids - no duplicate id when scripts run together)

APPD = os.getenv("APPD_BASE_URL", "http://localhost:8091").rstrip("/")
APPD_AUTH = (os.getenv("APPD_USER", "apiuser@customer1"), os.getenv("APPD_PASSWORD", "poc-password"))
APP = "APP_1001_ORDERS_PROD"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
CSI_APP_ID = os.getenv("CSI_APP_ID", "100001")                     # FAKE CSI app id
SNOW_FILE = BASE / "mock" / "data" / "servicenow_incidents.json"
LOCAL_LOGS = BASE / "mock" / "data" / "splunk_logs.json"
SPLUNK_CONTAINER = os.getenv("SPLUNK_CONTAINER", "splunk")
SPLUNK_INDEX = os.getenv("SPLUNK_INDEX", "main")
IST = timezone(timedelta(hours=5, minutes=30))
VRAA100 = ("VRAA100: VRA deployment status failed, VRA deployment Id {uid} with subscription: Auto cloud with error: "
           "resolve ticket WS148023177, resolve status: IN_PROGRESS, loop:60")

story = []          # (time, text) of the key moments, printed as a summary at the end

# live mode: AppDynamics problems started in turn (application, tier, metric); each one recovers by itself
LIVE_PROBLEMS = [
    ("APP_1001_ORDERS_PROD", "ORDER_SERVICE", "heap_pct"),
    ("APP_1001_ORDERS_PROD", "MAPPING_SERVICE", "response_time_ms"),
    ("APP_1002_PRICING_PROD", "PRICING_MODEL_SERVICE", "heap_pct"),
    ("APP_1001_ORDERS_PROD", "ORDER_SERVICE", "error_rate_pct"),
    ("APP_1002_PRICING_PROD", "RISK_MODEL_SERVICE", "response_time_ms"),
    ("APP_1001_ORDERS_PROD", "MAPPING_SERVICE", "heap_pct"),
]
ENGINEERS = ["Automation Engineer", "Platform Engineer", "IO Support Engineer"]


# ------------------------------------------------------------------ output
def log(text, source="USE CASE", file=True, key=False):
    """source = the system the line is about (MongoDB, ServiceNow, Splunk...). file=False -> terminal only."""
    demo_log(source, text, file=file)
    if key:
        story.append((datetime.now(IST), f"{source}: {text}"))


def banner(text):
    log("=" * 90)
    log(text)
    log("=" * 90)


def pause(seconds, what="next step"):
    log(f"... {what} in {seconds} s", file=False)
    time.sleep(seconds)


def ist(ms_or_dt):
    t = datetime.fromtimestamp(ms_or_dt / 1000, tz=timezone.utc) if isinstance(ms_or_dt, (int, float)) else ms_or_dt
    return t.astimezone(IST).strftime("%H:%M:%S")


# ------------------------------------------------------------------ AppDynamics (mock controller)
def violations():
    r = requests.get(f"{APPD}/controller/rest/applications/{APP}/problems/healthrule-violations",
                     params={"time-range-type": "BEFORE_NOW", "duration-in-mins": 120, "output": "JSON"},
                     auth=APPD_AUTH, timeout=10)
    r.raise_for_status()
    return r.json()


def open_ids(tier):
    return {v["id"] for v in violations() if v["affectedEntityDefinition"]["name"] == tier
            and v["incidentStatus"] == "OPEN"}


def wait_for(check, what, timeout=300):
    """Poll AppDynamics every 5 s until check() returns something (the health rules run once a minute)."""
    t0 = time.time()
    while time.time() - t0 < timeout:
        found = check()
        if found:
            return found
        waited = int(time.time() - t0)
        if waited and waited % 15 < 5:
            log(f"waiting for AppDynamics to {what} ... {waited} s", file=False)
        time.sleep(5)
    raise SystemExit(f"AppDynamics did not {what} within {timeout} s - is the mock running (APPD_BASE_URL={APPD})?")


def appd_break(tier, metric, label):
    before = open_ids(tier)
    r = requests.post(f"{APPD}/mock/break", json={"application": APP, "tier": tier, "metric": metric},
                      auth=APPD_AUTH, timeout=10)
    r.raise_for_status()
    log(f"{label} starts on {APP} / {tier} (simulated) - waiting for AppDynamics to raise the alert", file=False)
    v = wait_for(lambda: next((x for x in violations() if x["affectedEntityDefinition"]["name"] == tier
                               and x["incidentStatus"] == "OPEN" and x["id"] not in before), None), "detect it")
    log(f"AppDynamics raised alert {v['id']} ({v['severity']}) at {ist(v['startTimeInMillis'])} IST: {v['name']} on "
        f"{tier}", file=False, key=True)
    return v


def appd_fix(tier, violation):
    requests.post(f"{APPD}/mock/fix", json={"application": APP, "tier": tier}, auth=APPD_AUTH, timeout=10)
    log(f"Ops team fixed {tier} (simulated restart) - waiting for AppDynamics to close the alert (about 2 min)",
        file=False, key=True)
    v = wait_for(lambda: next((x for x in violations() if x["id"] == violation["id"]
                               and x["incidentStatus"] == "RESOLVED"), None), "close the violation")
    log(f"AppDynamics closed alert {v['id']} at {ist(v['endTimeInMillis'])} IST - {tier} is healthy again",
        file=False, key=True)


# ------------------------------------------------------------------ MongoDB (IO orders)
def orders():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)["io-order"]["orders"]


def add_order_record(col, order_id, status, message, stack, order_type="DEPLOYMENT", extra=None):
    """One status record of an order. extra: additional fields (e.g. the logSource marker of the code scenarios)."""
    rec = {"id": next_record_id(col), "orderId": order_id, "orderType": order_type,
           "executionMode": "STANDARD", "csiAppId": CSI_APP_ID, "stack": stack, "status": status, "message": message,
           "spec": base64.b64encode(b'environment = "dev"\norder_type = "deployment"').decode(),
           "createdDate": datetime.now(timezone.utc), **(extra or {})}
    col.insert_one(dict(rec))
    log(f"order {order_id} {status} (record {rec['id']})" + (f" - {message[:90]}" if message else ""),
        source="MongoDB", key=True)
    return rec


# ------------------------------------------------------------------ Splunk (the order's logs)
def index_logs(record, started):
    """Service-by-service logs of the failed order, timed from when it was created until it failed."""
    events = gsl.events_for(dict(record), 1)
    t0, t1 = started, record["createdDate"]
    step = (t1 - t0) / max(1, len(events) - 1)
    for k, e in enumerate(events):
        e["timestamp"] = gsl.iso(t0 + step * k)
    lines = "\n".join(json.dumps(e) for e in events) + "\n"
    with LOCAL_LOGS.open("a", encoding="utf-8") as f:              # the dashboard's fallback when Splunk is off
        f.write(lines)
    err = next((e for e in events if e["level"] == "ERROR"), None)
    where = f"failure at {err['service']}/{err['operation']} ({err.get('errorCode')})" if err else "order completed"
    password = os.getenv("SPLUNK_PASSWORD")
    if not password:
        log(f"SPLUNK_PASSWORD not set - {len(events)} log lines of order {record['orderId'][:8]} written to the "
            f"local log file only ({where})", source="Splunk")
        return
    name = f"usecase_{record['orderId'][:8]}.json"
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / name
        path.write_text(lines, encoding="utf-8")
        try:
            subprocess.run(["docker", "cp", str(path), f"{SPLUNK_CONTAINER}:/tmp/{name}"], check=True,
                           capture_output=True, text=True, timeout=60)
            r = subprocess.run(["docker", "exec", "-u", "splunk", SPLUNK_CONTAINER, "/opt/splunk/bin/splunk", "add",
                                "oneshot", f"/tmp/{name}", "-index", SPLUNK_INDEX, "-sourcetype", "_json",
                                "-auth", f"admin:{password}"], capture_output=True, text=True, timeout=90)
            ok = r.returncode == 0
        except (OSError, subprocess.SubprocessError) as e:
            ok, r = False, e
    if ok:
        log(f"{len(events)} log lines of order {record['orderId'][:8]} indexed (index={SPLUNK_INDEX}) - {where}",
            source="Splunk", key=True)
    else:
        detail = getattr(r, "stderr", "") or str(r)
        log(f"could not load into Splunk ({detail.strip()[:120]}) - local log file used instead", source="Splunk")


# ------------------------------------------------------------------ ServiceNow (sample incident file)
def snow_read():
    try:
        data = json.loads(SNOW_FILE.read_text(encoding="utf-8"))
        return data if isinstance(data, list) else []
    except (FileNotFoundError, json.JSONDecodeError):
        return []


def snow_write(rows):
    tmp = SNOW_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(rows, indent=2), encoding="utf-8")
    for _ in range(10):                       # the producer may be reading the file at this very moment
        try:
            os.replace(tmp, SNOW_FILE)
            return
        except PermissionError:
            time.sleep(0.5)
    raise SystemExit(f"Could not write {SNOW_FILE}")


KEEP_FIELDS = ("work_notes", "close_code", "close_notes", "resolved_at", "resolved_by")   # written by the AI agents


def snow_lock():
    """The lock file of the mock ServiceNow API (mock/servicenow/snow_api.py): one writer at a time."""
    lock = SNOW_FILE.with_suffix(".lock")

    class _L:
        def __enter__(self):
            for _ in range(100):
                try:
                    self.fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                    return self
                except FileExistsError:
                    if time.time() - lock.stat().st_mtime > 30:
                        lock.unlink(missing_ok=True)
                    time.sleep(0.1)
            raise SystemExit(f"{lock} is held by another writer")

        def __exit__(self, *exc):
            os.close(self.fd)
            lock.unlink(missing_ok=True)
    return _L()


def snow_upsert(inc):
    with snow_lock():
        rows = snow_read()
        old = next((r for r in rows if r.get("sys_id") == inc["sys_id"]), None) or {}
        for k in KEEP_FIELDS:                      # work notes / resolution added by the AI agents are kept
            if k in old and k not in inc:
                inc[k] = old[k]
        rows = [r for r in rows if r.get("sys_id") != inc["sys_id"]] + [inc]
        inc["updated"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")   # VM local time, like ServiceNow
        snow_write(rows)
    log(f"{inc['number']} {inc['state']} - {inc['priority']} - {inc['assigned_to'] or 'unassigned'} - "
        f"{inc['short_description'] or '(no short description)'}", source="ServiceNow", key=True)


def incident_text(message):
    """4-Dec: the support team raises ONE incident for an error and writes the error in its short description (no
    order id, no other key) - the AI agent finds the incident of a failed order by this text. The order id that some
    IO error messages carry ('(OrderId: ...)') is left out: the incident is for the error, not for one order."""
    text = re.sub(r"\s*\(OrderId: [0-9a-f-]{36}\)", "", str(message or ""), flags=re.I)
    return " ".join(text.split())[:160]


def _same_error(a, b):
    """The same error, ignoring the ids and numbers that differ per order."""
    def norm(t):
        t = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", " ", str(t or ""), flags=re.I)
        return " ".join(re.sub(r"\b\w*\d{5,}\w*\b", " ", t).lower().split())
    return bool(norm(a)) and norm(a) == norm(b)


def open_incident_for(short):
    """The open demo incident raised earlier for the same error (one incident per error)."""
    return next((r for r in snow_read() if _same_error(r.get("short_description"), short)
                 and str(r.get("state", "")).lower() not in ("resolved", "closed", "canceled", "cancelled")), None)


STORE_DB = BASE / "Unified_Operations" / "operations.db"


def next_incident_number():
    """A NEW number every time: one more than the highest demo number in the ServiceNow file AND in the dashboard
    store, so a number is never given to a second order (e.g. after the file was emptied)."""
    nums = [str(r.get("number", "")) for r in snow_read()]
    try:
        con = sqlite3.connect(STORE_DB, timeout=10)
        nums += [r[0] or "" for r in con.execute("SELECT number FROM servicenow_history")]
        con.close()
    except sqlite3.Error:
        pass
    demo = [int(n[3:]) for n in nums if n.startswith("INC9") and n[3:].isdigit() and int(n[3:]) >= 900201]
    return f"INC{max(demo) + 1 if demo else 900201}"


# ------------------------------------------------------------------ use cases
def use_case_1(p):
    banner("USE CASE 1 - AppDynamics raises an alert (on its own), then an IO order fails: MongoDB, Splunk and "
           "ServiceNow record it, and the AI agent prepares the diagnosis, the SOP fix and the RCA document by itself")
    log("STEP 1 - AppDynamics detects a problem on ORDER_SERVICE (AppDynamics only - no incident, not linked to orders)")
    appd_break("ORDER_SERVICE", "error_rate_pct", "Error rate increase")
    log("Show on the dashboard: Critical Alerts +1, health trend drops, ORDER_SERVICE Critical", file=False)
    pause(p)

    log("STEP 2 - A VM deployment order is placed in IO (MongoDB) and fails at the vRA deployment step")
    col = orders()
    order_id = str(uuid.uuid4())
    stack = f"UC1-data-{datetime.now():%d%m%Y}"
    first = add_order_record(col, order_id, "PLANNED", "", stack)
    pause(max(10, p // 2), "order moves on")
    add_order_record(col, order_id, "PENDING", "", stack)
    pause(max(10, p // 2), "order result")
    failed = add_order_record(col, order_id, "ERROR", VRAA100.format(uid=uuid.uuid4()), stack)
    index_logs(failed, first["createdDate"])
    log(f"Show on the dashboard: IO Orders - order {order_id[:8]} ERROR (VM - creation failure)", file=False)
    pause(p)

    log("STEP 3 - A P1 incident is raised in ServiceNow for the error (the error in its short description)")
    number = next_incident_number()
    inc = {"sys_id": f"uc-{number}", "number": number, "short_description": incident_text(failed["message"]),
           "description": f"{failed['message']} Raised by the support team for this error.",
           "priority": "1 - Critical", "state": "New", "assignment_group": "IO Automation Support",
           "assigned_to": "", "category": "IO Order"}
    snow_upsert(inc)
    log("Show on the dashboard: Open Incidents +1 (P1); the AI agent finds it for the order by its error",
        file=False)
    pause(p)

    log("STEP 4 - The incident is picked up")
    snow_upsert(dict(inc, state="In Progress", assigned_to="Automation Engineer"))
    pause(max(10, p // 2), "AI step")

    log(f"STEP 5 - The AI agent has started on order {order_id[:8]} by itself (nobody asked): it reads the order, its "
        f"Splunk logs, its incident and the SOP, writes the diagnosis and builds the RCA document", key=True)
    log(f"Show on the dashboard: click order {order_id[:8]} -> AI Diagnosis: the answer and the RCA PDF are ready "
        f"(the sidebar 'AI agent' shows when it is done)", file=False)
    log("The AI agent's steps appear in this log under 'AI agent' and 'AI' as it works", file=False)
    return order_id


def use_case_2(p):
    banner("USE CASE 2 - AppDynamics alert -> AI agent explains it -> fix -> recovery (MAPPING_SERVICE). "
           "AppDynamics only: no ServiceNow incident")
    log("STEP 1 - AppDynamics detects slow responses on MAPPING_SERVICE")
    v = appd_break("MAPPING_SERVICE", "response_time_ms", "Response time increase")
    log("Show on the dashboard: health trend drops, MAPPING_SERVICE Critical in Service status", file=False)
    pause(p)

    log(f"STEP 2 - The AI agent explains alert {v['id']} by itself (open the alert -> AI Diagnosis)", key=True)
    pause(p)

    log("STEP 3 - The fix is applied and AppDynamics confirms the recovery")
    appd_fix("MAPPING_SERVICE", v)
    log("Show on the dashboard: health trend goes back up, MAPPING_SERVICE Healthy again", file=False)


def live(every=120, step=15, problem_minutes=6, fail_share=0.5):
    """Live mode: new orders, incidents and AppDynamics problems keep coming until Ctrl+C. Nothing is resolved by
    this script - incidents only move from New to In Progress; AppD problems recover by themselves."""
    banner(f"LIVE MODE - a new cycle every {every} s (order, logs, incident, AppDynamics problem). Ctrl+C to stop")
    col = orders()
    waiting, n = [], 0                         # incidents still New, assigned in a later cycle
    while True:
        n += 1
        t0 = time.time()
        log(f"LIVE CYCLE {n}")
        if n % 2 == 1:                          # every other cycle: an AppDynamics problem on the next tier
            app, tier, metric = LIVE_PROBLEMS[(n // 2) % len(LIVE_PROBLEMS)]
            try:
                requests.post(f"{APPD}/mock/break", json={"application": app, "tier": tier, "metric": metric,
                                                          "minutes": problem_minutes},
                              auth=APPD_AUTH, timeout=10).raise_for_status()
            except requests.RequestException as e:
                log(f"could not start the AppDynamics problem ({type(e).__name__}) - is the mock running?", file=False)

        order_id = str(uuid.uuid4())
        stack = f"LIVE-data-{datetime.now():%d%m%Y}"
        failed = random.random() < fail_share
        order_type, error = random.choice(ERRORS) if failed else (random.choice(["DEPLOYMENT", "CAPABILITY"]), "")
        first = add_order_record(col, order_id, "PLANNED", "", stack, order_type)
        time.sleep(step)
        add_order_record(col, order_id, "PENDING", "", stack, order_type)
        time.sleep(step)
        if failed:
            message = error.format(order_id=order_id, uid=uuid.uuid4(), num=random.randint(100000, 999999))
            rec = add_order_record(col, order_id, "ERROR", message, stack, order_type)
        else:
            rec = add_order_record(col, order_id, "SUCCESS", "Order completed successfully", stack, order_type)
        index_logs(rec, first["createdDate"])

        if failed:                              # ONE incident per error: raised only if none is open for it yet
            short = incident_text(message)
            same = open_incident_for(short)
            if same:
                log(f"{same['number']} is already open for this error - no new incident (order {order_id[:8]} is "
                    f"one more failed order with the same error)", source="ServiceNow")
            else:
                number = next_incident_number()
                inc = {"sys_id": f"uc-{number}", "number": number, "short_description": short,
                       "description": f"{message} Raised by the support team for this error.",
                       "priority": "1 - Critical" if random.random() < 0.35 else "2 - High", "state": "New",
                       "assignment_group": "IO Automation Support", "assigned_to": "", "category": "IO Order"}
                snow_upsert(inc)
                waiting.append(inc)
        if len(waiting) > 1:                    # the oldest New incident is picked up (In Progress, not resolved)
            inc = waiting.pop(0)
            snow_upsert(dict(inc, state="In Progress", assigned_to=random.choice(ENGINEERS)))

        rest = every - (time.time() - t0)
        if rest > 0:
            pause(int(rest), "next live cycle")


def main():
    args = sys.argv[1:]
    p, every = 30, 120
    if "--pause" in args:
        p = int(args[args.index("--pause") + 1])
        del args[args.index("--pause"):args.index("--pause") + 2]
    if "--every" in args:
        every = int(args[args.index("--every") + 1])
        del args[args.index("--every"):args.index("--every") + 2]
    which = args[0] if args else "all"
    try:
        requests.get(f"{APPD}/health", timeout=5).raise_for_status()
        orders().estimated_document_count()
    except Exception as e:                                   # say clearly what is not running
        raise SystemExit(f"Not ready: {type(e).__name__}: {e}\nCheck the AppDynamics mock ({APPD}) and MongoDB "
                         f"({MONGO_URI}).")
    if which == "live":
        log(f"Live mode started. Demo log: {LOG_FILE}", file=False)
        live(every)
        return
    if which == "demo":                       # the full demo: the guided story, then live data until Ctrl+C
        log(f"Demo started: use case 1, then live mode. Demo log: {LOG_FILE}", file=False)
        use_case_1(p)
        pause(p, "live mode")
        live(every)
        return
    log(f"Use-case run started (pause {p} s between steps). Demo log: {LOG_FILE}", file=False)
    if which in ("1", "all"):
        use_case_1(p)
    if which == "all":
        pause(p, "use case 2")
    if which in ("2", "all"):
        use_case_2(p)
    log("=" * 90, file=False)
    log(f"SUMMARY - key moments (IST). Full story with the Kafka and AI lines: {LOG_FILE}", file=False)
    for when, text in story:
        log(f"{when:%H:%M:%S}  {text.strip()}", file=False)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log("[STOP]     use-case run stopped")
