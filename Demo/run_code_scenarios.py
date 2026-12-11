import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(BASE), str(BASE / "mock" / "io_orders"), str(BASE / "Unified_Operations"),
                str(Path(__file__).resolve().parent)]
import splunk_client  # noqa: E402  (the same Splunk search the AI agent uses)

SCENARIO_DIR = BASE / "mock" / "code_scenarios"
RUNS_DIR = SCENARIO_DIR / "runs"
LEDGER = SCENARIO_DIR / "indexed_orders.json"
SCENARIOS = {
    1: ("scenario1_template_db_timeout.jsonl", "Template is not found (database timeout)"),
    2: ("scenario2_vra_poll_window.jsonl", "VRAA100 (vRA polling window)"),
    3: ("scenario3_snw100_null_instance.jsonl", "SNW100 (NullPointerException)"),
}
# --unknown (27-Nov): what is replaced in THIS run's events so that no SOP pattern (sop_knowledge.py) and no runbook
# matches - the code and the phrase the SOP recognises. Checked before anything is created.
UNKNOWN = {3: [("SNW100", "XYZ999"),
               ("No Valid app Instance Id can be found in SNOW records",
                "the application instance could not be resolved from the CMDB record")]}
MARKER = "logSource"
VERIFY_TRIES, VERIFY_WAIT = 6, 5          # Splunk indexes a oneshot file in a few seconds
UUID_RE = re.compile(r"deployment (?:Id )?([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})")


# ------------------------------------------------------------------ identifiers (made ONCE per run)
def new_identifiers():
    order_id = str(uuid.uuid4())
    return {"order_id": order_id,
            "correlation_id": f"CORR-IO-VM-{datetime.now():%d%m%Y}-CS{order_id.replace('-', '')[:8].upper()}",
            "deployment_id": str(uuid.uuid4())}


# ------------------------------------------------------------------ the Java events (replay)
def recorded(scenario):
    path = SCENARIO_DIR / SCENARIOS[scenario][0]
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def recorded_ids(events):
    """The identifiers the recording was made with (they are replaced by the run's identifiers)."""
    text = json.dumps(events)
    deployments = set(UUID_RE.findall(text))
    return {"order_id": events[0]["orderId"], "correlation_id": events[0]["correlationId"],
            "deployment_id": deployments.pop() if len(deployments) == 1 else None}


def _parse_ts(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def _iso(t):
    return t.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def build_events(scenario, ids, failed_at, unknown=False):
    """The scenario's Java events for this run: the run's identifiers everywhere, the same order and time gaps,
    the last event at failed_at. Returns (events, order_message) - order_message = the Java ERROR message.
    unknown=True: the error code and the SOP phrase are replaced (UNKNOWN) - an error no SOP or runbook knows."""
    events = recorded(scenario)
    old = recorded_ids(events)
    text = json.dumps(events)
    for key in ("order_id", "correlation_id", "deployment_id"):
        if old[key]:
            text = text.replace(old[key], ids[key])
    if unknown:
        if scenario not in UNKNOWN:
            raise SystemExit(f"--unknown is available for scenario {', '.join(map(str, UNKNOWN))} only")
        for a, b in UNKNOWN[scenario]:
            text = text.replace(a, b)
    events = json.loads(text)
    shift = failed_at - _parse_ts(events[-1]["timestamp"])
    for e in events:
        e["timestamp"] = _iso(_parse_ts(e["timestamp"]) + shift)
    message = next(e["message"] for e in events if e["level"] == "ERROR" and e.get("service") != "Order-Completion")
    bad = [e for e in events if e.get("orderId") != ids["order_id"] or e.get("correlationId") != ids["correlation_id"]]
    if bad or any(old[k] and old[k] in json.dumps(events) for k in old):
        raise RuntimeError("identifier replacement incomplete - nothing was created")
    if unknown:                                   # must really be unknown: no SOP pattern, no runbook
        import runbooks
        import sop_knowledge
        texts = [message] + [e.get("message") or "" for e in events if e.get("level") in ("ERROR", "WARN")]
        hit = [sop_knowledge.match(t)["key"] for t in texts if sop_knowledge.match(t)]
        rb = runbooks.candidates(next((e.get("errorCode") for e in events if e.get("errorCode")), ""), message)
        if hit or rb:
            raise RuntimeError(f"--unknown: still matched {hit or [r['id'] for r in rb]} - nothing was created")
    return events, message


# ------------------------------------------------------------------ ledger (local record of what was sent)
def ledger_read():
    try:
        return json.loads(LEDGER.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def ledger_write(data):
    LEDGER.parent.mkdir(parents=True, exist_ok=True)
    tmp = LEDGER.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=1), encoding="utf-8")
    os.replace(tmp, LEDGER)


# ------------------------------------------------------------------ Splunk
def splunk_count(order_id):
    """Events Splunk has for the order (duplicates COUNTED - unlike the agent's search, which removes them).
    None = Splunk could not be searched."""
    password = os.getenv("SPLUNK_PASSWORD")
    if not password:
        return None
    cmd = ["docker", "exec", "-u", "splunk", splunk_client.SPLUNK_CONTAINER, "/opt/splunk/bin/splunk", "search",
           splunk_client.query_for(order_id), "-maxout", "10000", "-output", "rawdata",
           "-auth", f"{splunk_client.SPLUNK_USER}:{password}"]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
    except (OSError, subprocess.SubprocessError):
        return None
    if r.returncode != 0:
        return None
    n = 0
    for line in r.stdout.splitlines():
        try:
            n += json.loads(line).get("orderId") == order_id
        except ValueError:
            pass
    return n


def _oneshot(name, lines):
    """docker cp + 'splunk add oneshot' (as run_usecases.index_logs). -> (ok, detail)"""
    password = os.getenv("SPLUNK_PASSWORD")
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / name
        path.write_text(lines, encoding="utf-8")
        try:
            subprocess.run(["docker", "cp", str(path), f"{splunk_client.SPLUNK_CONTAINER}:/tmp/{name}"], check=True,
                           capture_output=True, text=True, timeout=60)
            r = subprocess.run(["docker", "exec", "-u", "splunk", splunk_client.SPLUNK_CONTAINER,
                                "/opt/splunk/bin/splunk", "add", "oneshot", f"/tmp/{name}", "-index",
                                splunk_client.SPLUNK_INDEX, "-sourcetype", "_json",
                                "-auth", f"{splunk_client.SPLUNK_USER}:{password}"],
                               capture_output=True, text=True, timeout=90)
        except (OSError, subprocess.SubprocessError) as e:
            return False, str(e)[:160]
    return r.returncode == 0, (r.stderr or r.stdout or "").strip()[:160]


def index_events(events, log, ledger_info=None, local_file=None, force_check=False):
    """Send the order's events ONCE. -> the ledger entry. log = a function(text, source, key)."""
    order_id = events[0]["orderId"]
    expected = len(events)
    ledger = ledger_read()
    if order_id in ledger and not force_check:
        log(f"order {order_id[:8]}: already sent ({ledger[order_id].get('splunk')}) - NOT loaded again", "Splunk",
            False)
        return ledger[order_id]
    entry = dict(ledger.get(order_id) or {}, **(ledger_info or {}), order_id=order_id, events=expected,
                 time=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    lines = "\n".join(json.dumps(e) for e in events) + "\n"
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    run_file = RUNS_DIR / f"{order_id}.jsonl"
    if not run_file.exists():
        run_file.write_text(lines, encoding="utf-8")
    if local_file and not entry.get("local_file"):         # the agent's fallback when Splunk is off - once
        with Path(local_file).open("a", encoding="utf-8") as f:
            f.write(lines)
        entry["local_file"] = True
    if not os.getenv("SPLUNK_PASSWORD"):
        entry["splunk"] = "not loaded - SPLUNK_PASSWORD not set (local log file only)"
        log(f"SPLUNK_PASSWORD not set - {expected} events of order {order_id[:8]} written to the local log file only",
            "Splunk", False)
    else:
        before = splunk_count(order_id)
        if before is None:
            entry["splunk"] = "not loaded - Splunk could not be searched (duplicate check impossible)"
            log(f"Splunk could not be searched - order {order_id[:8]} NOT loaded (no duplicate check possible); "
                f"try later: python run_code_scenarios.py --reload {order_id}", "Splunk", False)
        elif before > 0:
            entry["splunk"] = f"already in Splunk ({before}/{expected}) - not loaded again"
            log(f"order {order_id[:8]}: Splunk already has {before} of {expected} events - NOT loaded again", "Splunk",
                False)
        else:
            ok, detail = _oneshot(f"codescenario_{order_id[:8]}.json", lines)
            if not ok:
                entry["splunk"] = f"load failed ({detail}) - local log file used"
                log(f"could not load into Splunk ({detail}) - local log file used instead", "Splunk", False)
            else:
                count = None
                for n in range(VERIFY_TRIES):
                    time.sleep(VERIFY_WAIT if n else 2)
                    count = splunk_count(order_id)
                    if count is not None and count >= expected:
                        break
                entry["splunk"] = (f"indexed {count}/{expected}" if count == expected else
                                   f"COUNT MISMATCH {count}/{expected} - check index={splunk_client.SPLUNK_INDEX}")
                log(f"order {order_id[:8]}: {entry['splunk']} (index={splunk_client.SPLUNK_INDEX}, sourcetype=_json)",
                    "Splunk", count == expected)
    ledger = ledger_read()
    ledger[order_id] = entry
    ledger_write(ledger)
    return entry


# ------------------------------------------------------------------ one scenario run
# 4-Dec: the incident is raised the way the support team does it - ONE incident for an error, the error in its short
# description, no order id and no other key. The AI agent finds it for each failed order by that text.
# --reworded-incident: the short description as a person would write it (the AI must recognise the error)
REWORDED = {1: "Order processing cannot find the VM template - template lookup failing for rhel8 builds",
            2: "vRA deployments stuck in status polling, IO marks them failed after loop 60",
            3: "IO orders cannot be planned - app instance missing in the SNOW CMDB records",
            "unknown": "Order planning fails - application instance not resolved from the CMDB record"}


def incident_text(message):
    """The error as the support team writes it in the short description: the order id that some IO error messages
    carry ('(OrderId: ...)') is left out - the incident is for the error, not for one order."""
    text = re.sub(r"\s*\(OrderId: [0-9a-f-]{36}\)", "", str(message or ""), flags=re.I)
    return " ".join(text.split())[:160]


def raise_incident(uc, short, description, priority="2 - High", group="IO Automation Support"):
    number = uc.next_incident_number()
    uc.snow_upsert({"sys_id": f"cs-{number}", "number": number, "short_description": short,
                    "description": description, "priority": priority, "state": "New", "assignment_group": group,
                    "assigned_to": "", "category": "IO Order"})
    return number


def incident_only(scenario, uc=None, unknown=False, reworded=False):
    """CASE: an incident is open, but NO IO order failed with its error (no order, no logs). The agents start from a
    failed order, so nothing is investigated; the dashboard shows it under 'Open incidents with no failed IO order'."""
    if uc is None:
        import run_usecases as uc
    uc.banner(f"INCIDENT ONLY - scenario {scenario}: an open incident, no failed IO order with its error")
    _, message = build_events(scenario, new_identifiers(), datetime.now(timezone.utc), unknown=unknown)
    short = REWORDED["unknown" if unknown else scenario] if reworded else incident_text(message)
    number = raise_incident(uc, short, "Raised by the support team. No IO order has failed with this error yet.")
    uc.log(f"INCIDENT ONLY READY - {number}: '{short}'. No order was created. Show: ServiceNow Incidents -> Show: "
           f"'Open – no failed order found', and the AI Agent page box 'Open incidents with no failed IO order'",
           key=True)
    return number


def run(scenario, incident=True, pause=10, uc=None, unknown=False, repeat=1, each=False, blank=False,
        reworded=False, late=0, no_logs=False, no_error=False):
    """One scenario run: `repeat` failed orders with the same error and (unless incident=False) their incident(s).
    each      one incident PER order, all with the same short description (else ONE incident for all of them)
    blank     the incident has no short description and no description
    reworded  the short description as a person would write it (the AI recognises the error)
    late      the incident is raised this many seconds after the orders failed (during the investigation)
    no_logs   the orders' logs are NOT loaded into Splunk (an order and its incident, no logs)
    no_error  the ERROR record has no error message (the Order Receiver finds the order not valid)"""
    if uc is None:
        import run_usecases as uc         # MongoDB, ServiceNow and demo-log helpers of the existing demo
    label = (f"UNKNOWN ERROR {UNKNOWN[scenario][0][1]} - the scenario-{scenario} failure, no SOP or runbook"
             if unknown else SCENARIOS[scenario][1])
    if unknown:
        build_events(scenario, new_identifiers(), datetime.now(timezone.utc), unknown=True)   # check before creating
    case = ", ".join(x for x in (f"{repeat} orders" if repeat > 1 else "",
                                 "one incident per order" if each else "", "incident without details" if blank else "",
                                 "reworded incident" if reworded else "", f"incident {late} s later" if late else "",
                                 "no logs" if no_logs else "", "no error message" if no_error else "",
                                 "no incident" if not incident else "") if x)
    uc.banner(f"CODE SCENARIO {scenario} - {label} (MOCK Java application io-order-processing-service)"
              + (f" - {case}" if case else ""))
    runs, raised = [], []

    def new_incident(message):
        if blank:
            return raise_incident(uc, "", "")
        if reworded:
            return raise_incident(uc, REWORDED["unknown" if unknown else scenario], "Raised by the support team.")
        return raise_incident(uc, incident_text(message), f"{incident_text(message)}. Raised by the support team for "
                                                          f"this error.")
    for k in range(max(1, repeat)):
        ids = new_identifiers()
        marker = {MARKER: f"java-scenario-{scenario}"}
        col = uc.orders()
        stack = f"CS{scenario}-data-{datetime.now():%d%m%Y}"
        first = uc.add_order_record(col, ids["order_id"], "PLANNED", "", stack, extra=marker)
        time.sleep(pause)
        second = uc.add_order_record(col, ids["order_id"], "PENDING", "", stack, extra=marker)
        time.sleep(pause)
        failed_at = datetime.now(timezone.utc)
        events, message = build_events(scenario, ids, failed_at, unknown=unknown)
        failed = uc.add_order_record(col, ids["order_id"], "ERROR", "" if no_error else message, stack, extra=marker)

        def log(text, source, key):
            uc.log(text, source=source, key=key)
        if no_logs:
            entry = {"splunk": "NOT loaded (--no-logs: this order has no logs)"}
            uc.log(f"order {ids['order_id'][:8]}: logs NOT loaded (--no-logs)", source="Splunk")
        else:
            entry = index_events(events, log, ledger_info={"scenario": scenario, "correlation_id": ids["correlation_id"],
                                                           "deployment_id": ids["deployment_id"],
                                                           "records": [first["id"], second["id"], failed["id"]]},
                                 local_file=uc.LOCAL_LOGS)
        if incident and no_error and not raised:
            uc.log("no incident raised: the order has no error message, so no incident could describe it", key=True)
        elif incident and not late and (each or not raised):
            raised.append(new_incident(message))
            if not no_logs:
                ledger = ledger_read()
                ledger.setdefault(ids["order_id"], {})["incident"] = raised[-1]
                ledger_write(ledger)
        elif incident and not late:
            uc.log(f"order {ids['order_id'][:8]} failed with the same error - no new incident ({raised[0]} is open "
                   f"for this error)", source="ServiceNow", key=True)
        uc.log(f"ORDER {k + 1}/{max(1, repeat)} READY - order {ids['order_id']} | deployment {ids['deployment_id']} | "
               f"records {first['id']},{second['id']},{failed['id']} | Splunk: {entry['splunk']}"
               + (f" | incident {raised[-1]}" if raised else ""), key=True)
        runs.append((ids, events, entry, message))
    if incident and late and not no_error:
        uc.log(f"The incident is raised in {late} s - while the AI agents investigate (they look again before the "
               f"ServiceNow update)", key=True)
        time.sleep(late)
        for r in (runs if each else runs[:1]):
            raised.append(new_incident(r[3]))
    uc.log(f"SCENARIO {scenario} READY - {len(runs)} failed order(s), incident(s): {', '.join(raised) or 'none'}. The "
           f"AI agent investigates each order by itself and finds the open incident by its error. Open the order -> "
           f"Analysis / AI Diagnosis", key=True)
    ids, events, entry, _ = runs[0]
    return ids, events, entry


def main():
    ap = argparse.ArgumentParser(description="Source-code scenarios (MOCK) for the AI agent")
    ap.add_argument("scenario", nargs="?", choices=["1", "2", "3", "all"])
    ap.add_argument("--no-incident", action="store_true", help="do not raise a ServiceNow incident")
    ap.add_argument("--unknown", action="store_true", help="the same failure as an UNKNOWN error (code XYZ999, no SOP "
                                                           "or runbook) - scenario 3")
    ap.add_argument("--repeat", type=int, default=1, metavar="N",
                    help="N failed orders with the same error (ONE incident for all of them)")
    ap.add_argument("--incident-each", action="store_true",
                    help="with --repeat: one incident PER order, all with the same short description")
    ap.add_argument("--blank-incident", action="store_true", help="the incident has no short description / details")
    ap.add_argument("--reworded-incident", action="store_true",
                    help="the short description written as a person would (the AI recognises the error)")
    ap.add_argument("--late-incident", type=int, default=0, metavar="SECONDS",
                    help="raise the incident SECONDS after the order failed (during the investigation)")
    ap.add_argument("--no-logs", action="store_true", help="do not load the order's logs into Splunk")
    ap.add_argument("--no-error-message", action="store_true",
                    help="the ERROR record has no error message (the order is not valid for the agents)")
    ap.add_argument("--incident-only", action="store_true",
                    help="only an open incident with the scenario's error - no failed order, no logs")
    ap.add_argument("--pause", type=int, default=10, help="seconds between PLANNED, PENDING and ERROR")
    ap.add_argument("--reload", metavar="ORDER_ID", help="load a run's saved events, only if Splunk lacks them")
    ap.add_argument("--check", metavar="ORDER_ID", help="how many events Splunk has for an order")
    args = ap.parse_args()

    def log(text, source, key):
        print(f"[{source}] {text}")
    if args.check:
        n = splunk_count(args.check)
        print(f"Splunk events for order {args.check}: " + ("search not possible (SPLUNK_PASSWORD / docker)"
                                                           if n is None else str(n))
              + f" | ledger: {ledger_read().get(args.check, {}).get('splunk', 'not in the ledger')}")
        return
    if args.reload:
        path = RUNS_DIR / f"{args.reload}.jsonl"
        if not path.exists():
            sys.exit(f"No saved events for order {args.reload} ({path})")
        events = [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x.strip()]
        entry = index_events(events, log, force_check=True)
        print(f"[Splunk] {entry['splunk']}")
        return
    if not args.scenario:
        ap.error("give a scenario (1, 2, 3 or all), --reload ORDER_ID or --check ORDER_ID")
    todo = [1, 2, 3] if args.scenario == "all" else [int(args.scenario)]
    if args.incident_only:
        for sc in todo:
            incident_only(sc, unknown=args.unknown, reworded=args.reworded_incident)
        return
    for n, sc in enumerate(todo):
        if n:
            time.sleep(60)
        run(sc, incident=not args.no_incident, pause=args.pause, unknown=args.unknown, repeat=args.repeat,
            each=args.incident_each, blank=args.blank_incident, reworded=args.reworded_incident,
            late=args.late_incident, no_logs=args.no_logs, no_error=args.no_error_message)


if __name__ == "__main__":
    main()