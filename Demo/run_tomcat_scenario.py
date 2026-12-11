import argparse
import socket
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_code_scenarios as rcs  # noqa: E402

CONTAINER, PORT, IMAGE = "tomcat", 8080, "tomcat:10.0"
CODE = "TCT503"
MARKER = {"logSource": "tomcat-scenario"}


def docker(*args, timeout=120):
    p = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    return p.returncode, (p.stdout or p.stderr).strip()


def port_open(port=PORT):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=3):
            return True
    except OSError:
        return False


def status():
    rc, state = docker("inspect", "-f", "{{.State.Status}}", CONTAINER, timeout=30)
    return {"container": state if rc == 0 else "not found", "port_open": port_open()}


def setup():
    st = status()
    if st["container"] != "not found":
        print(f"Container {CONTAINER} already exists ({st['container']}). Start it: docker start {CONTAINER}")
        return
    rc, out = docker("run", "-d", "--name", CONTAINER, "-p", f"{PORT}:8080", IMAGE, timeout=900)
    print(out if rc else f"Started {CONTAINER} ({IMAGE}) on http://127.0.0.1:{PORT} - wait ~10 s, then --status")


def events(ids, failed_at):
    """The order's log events (same format as the IO application logs)."""
    base = dict(application="Inventory-Orchestration", orderId=ids["order_id"], correlationId=ids["correlation_id"],
                host="io-orch-app-01", appVersion="2.4.3")

    def ev(sec, level, service, operation, direction, st, msg, **kw):
        t = failed_at - timedelta(seconds=sec)
        return dict(base, timestamp=t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z", level=level,
                    service=service, operation=operation, direction=direction, status=st, message=msg, **kw)
    err = (f"{CODE}: Apache Tomcat is not reachable on io-poc-vm port {PORT} (connection refused) - application "
           f"deployment failed")
    return [
        ev(40, "INFO", "Order-Planning", "PlanOrder", "IN", "STARTED", "Order planning started"),
        ev(39, "INFO", "Order-Planning", "PlanOrder", "OUT", "SUCCESS", "Order planned successfully"),
        ev(30, "INFO", "Middleware-Deployment", "DeployApplication", "IN", "STARTED",
           f"Deploying io-orders-web.war to Apache Tomcat at io-poc-vm:{PORT}"),
        ev(25, "WARN", "Middleware-Deployment", "DeployApplication", "OUT", "RETRY",
           f"Connection refused to io-poc-vm:{PORT} - retry 1 of 3"),
        ev(15, "WARN", "Middleware-Deployment", "DeployApplication", "OUT", "RETRY",
           f"Connection refused to io-poc-vm:{PORT} - retry 2 of 3"),
        ev(1, "ERROR", "Middleware-Deployment", "DeployApplication", "OUT", "FAILED", err, errorCode=CODE,
           exception="java.net.ConnectException"),
        ev(0, "ERROR", "Order-Completion", "CompleteOrder", "OUT", "ERROR",
           f"{CODE}: Order marked as ERROR at step Middleware-Deployment/DeployApplication", errorCode=CODE),
    ], err


REWORDED = "Tomcat not responding on the IO POC VM, application deployments failing"


def run(stop=True, incident=True, pause=8, repeat=1, reworded=False):
    """repeat: N orders fail while Tomcat is down - ONE incident for the error (4-Dec: the error in its short
    description, no order id). The first order's investigation restarts Tomcat and resolves the incident; the next
    orders find Tomcat already up and the incident already Resolved (not updated again)."""
    import run_usecases as uc
    uc.banner("TOMCAT SCENARIO - Apache Tomcat goes down, an IO order fails, the AI agents fix it with the approved "
              "runbook (MOCK)" + (f" - {repeat} orders, one incident" if repeat > 1 else ""))
    st = status()
    if st["container"] == "not found":
        sys.exit(f"Container {CONTAINER} not found - run once: python run_tomcat_scenario.py --setup")
    if stop:
        if not st["port_open"]:
            sys.exit(f"Tomcat is already down ({st}). Start it first (docker start {CONTAINER}), or use --no-stop")
        uc.log(f"OUTAGE - stopping Apache Tomcat (container {CONTAINER}, port {PORT})", source="Tomcat", key=True)
        rc, out = docker("stop", CONTAINER)
        if rc:
            sys.exit(f"docker stop failed: {out}")
    for _ in range(10):
        if not port_open():
            break
        time.sleep(1)
    if port_open():
        sys.exit(f"Tomcat still answers on port {PORT} - no outage, nothing created")
    uc.log(f"Apache Tomcat is DOWN (port {PORT} closed)", source="Tomcat", key=True)
    number, first_ids = None, None
    for k in range(max(1, repeat)):
        ids = rcs.new_identifiers()
        first_ids = first_ids or ids
        col = uc.orders()
        stack = f"TC-data-{datetime.now():%d%m%Y}"
        first = uc.add_order_record(col, ids["order_id"], "PLANNED", "", stack, extra=MARKER)
        time.sleep(pause)
        second = uc.add_order_record(col, ids["order_id"], "PENDING", "", stack, extra=MARKER)
        time.sleep(pause)
        evs, message = events(ids, datetime.now(timezone.utc))
        failed = uc.add_order_record(col, ids["order_id"], "ERROR", message, stack, extra=MARKER)

        def log(text, source, key):
            uc.log(text, source=source, key=key)
        entry = rcs.index_events(evs, log, ledger_info={"scenario": "tomcat", "correlation_id": ids["correlation_id"],
                                                        "records": [first["id"], second["id"], failed["id"]]},
                                 local_file=uc.LOCAL_LOGS)
        if incident and not number:
            number = uc.next_incident_number()
            short = REWORDED if reworded else rcs.incident_text(message)
            uc.snow_upsert({"sys_id": f"tc-{number}", "number": number, "short_description": short,
                            "description": f"{message}. Apache Tomcat (container {CONTAINER}, port {PORT}) is not "
                                           f"responding. Raised by the support team for this error.",
                            "priority": "2 - High", "state": "New", "assignment_group": "Middleware Support",
                            "assigned_to": "", "category": "IO Order"})
        elif incident:
            uc.log(f"order {ids['order_id'][:8]} failed with the same error - no new incident ({number} is open for "
                   f"it)", source="ServiceNow", key=True)
        uc.log(f"ORDER {k + 1}/{max(1, repeat)} READY - order {ids['order_id']} | Splunk: {entry['splunk']}"
               + (f" | incident {number}" if number else ""), key=True)
    uc.log("The AI agents take it from here: investigation, approved runbook RB-TOMCAT-RESTART (restart + verify), "
           "work note and resolution of the open incident for this error. Watch the AI Agent page.", key=True)
    return first_ids, number


def main():
    ap = argparse.ArgumentParser(description="Apache Tomcat outage scenario (MOCK)")
    ap.add_argument("--setup", action="store_true", help=f"create the demo Tomcat container {CONTAINER} (port {PORT})")
    ap.add_argument("--status", action="store_true", help="is the demo Tomcat up?")
    ap.add_argument("--no-stop", action="store_true", help="do not stop Tomcat (you stopped it yourself)")
    ap.add_argument("--no-incident", action="store_true", help="do not raise the ServiceNow incident")
    ap.add_argument("--repeat", type=int, default=1, metavar="N",
                    help="N orders fail while Tomcat is down - ONE incident for the error")
    ap.add_argument("--reworded-incident", action="store_true",
                    help="the short description written as a person would (the AI recognises the error)")
    a = ap.parse_args()
    if a.setup:
        return setup()
    if a.status:
        return print(status())
    run(stop=not a.no_stop, incident=not a.no_incident, repeat=a.repeat, reworded=a.reworded_incident)


if __name__ == "__main__":
    main()
