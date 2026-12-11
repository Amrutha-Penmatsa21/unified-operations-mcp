import json
import os
import subprocess
from pathlib import Path
from urllib.parse import quote

SPLUNK_CONTAINER = os.getenv("SPLUNK_CONTAINER", "splunk")
SPLUNK_USER = os.getenv("SPLUNK_USER", "admin")
SPLUNK_INDEX = os.getenv("SPLUNK_INDEX", "main")
SPLUNK_WEB = os.getenv("SPLUNK_WEB", "http://localhost:8000")
LOCAL_LOG_FILE = Path(os.getenv("LOCAL_LOG_FILE", Path(__file__).resolve().parent.parent / "mock" / "data" / "splunk_logs.json"))


def query_for(order_id):
    # no 'search' word in front: the Splunk CLI adds it itself, and 'search search ...' finds nothing (tested on the VM)
    return f'index={SPLUNK_INDEX} orderId="{order_id}" earliest=0'


def web_link(order_id):
    return f"{SPLUNK_WEB}/en-US/app/search/search?q={quote(query_for(order_id))}"


def _parse(lines):
    events, seen = [], set()
    for line in lines:
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            e = json.loads(line)
        except json.JSONDecodeError:
            continue
        k = (e.get("timestamp"), e.get("correlationId"), e.get("service"), e.get("direction"), e.get("status"))
        if k not in seen:                    # loading the file twice into Splunk must not double the logs
            seen.add(k)
            events.append(e)
    return sorted(events, key=lambda e: e.get("timestamp", ""))


def _from_splunk(order_id):
    password = os.getenv("SPLUNK_PASSWORD")
    if not password:
        return None, "SPLUNK_PASSWORD is not set in this terminal"
    cmd = ["docker", "exec", "-u", "splunk", SPLUNK_CONTAINER, "/opt/splunk/bin/splunk", "search",
           query_for(order_id), "-maxout", "10000", "-output", "rawdata", "-auth", f"{SPLUNK_USER}:{password}"]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
    except (OSError, subprocess.TimeoutExpired) as e:
        return None, f"docker exec failed: {type(e).__name__}"
    if r.returncode != 0:
        return None, (r.stderr or r.stdout).strip()[:200]
    return _parse(r.stdout.splitlines()), None


def _from_file(order_id):
    if not LOCAL_LOG_FILE.exists():
        return []
    return [e for e in _parse(LOCAL_LOG_FILE.read_text(encoding="utf-8").splitlines()) if e.get("orderId") == order_id]


def order_logs(order_id, allow_fallback=True):
    """-> (events, source_text). events sorted by time."""
    events, error = _from_splunk(order_id)
    if events:
        return events, f"Splunk (index={SPLUNK_INDEX})"
    if allow_fallback:
        reason = error or "no events found in Splunk"
        return _from_file(order_id), f"local sample log file - Splunk search not available ({reason})"
    return [], f"Splunk: {error or 'no events found'}"


def failure_point(events):
    """The first ERROR line that is not the final Order-Completion summary (= the failing service)."""
    errs = [e for e in events if e.get("level") == "ERROR"]
    return next((e for e in errs if e.get("service") != "Order-Completion"), errs[0] if errs else None)