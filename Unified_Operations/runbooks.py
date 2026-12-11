import json
import re
import socket
import subprocess
import time
from pathlib import Path

import requests

FILE = Path(__file__).resolve().parent / "runbooks.json"
CODE = re.compile(r"\b([A-Z]{2,6}\d{2,4})\b")


def load():
    try:
        return json.loads(FILE.read_text(encoding="utf-8")).get("runbooks") or []
    except (FileNotFoundError, json.JSONDecodeError):
        return []


def get(rb_id):
    return next((r for r in load() if r["id"] == rb_id), None)


def candidates(*texts):
    """Runbooks whose error code or keyword appears in the ticket / error text (Python pre-selection)."""
    text = " ".join(t or "" for t in texts)
    low, codes = text.lower(), set(CODE.findall(text))
    out = []
    for rb in load():
        m = rb.get("match") or {}
        if codes & set(m.get("error_codes") or []) or any(k.lower() in low for k in m.get("keywords") or []):
            out.append(rb)
    return out


# ------------------------------------------------------------------ checks (read only)
def port_open(host, port, timeout=3):
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except OSError:
        return False


def http_check(url, expect, timeout=5):
    """(answers, status, detail): answers = the expected server answered (any HTTP status, e.g. 404 of an empty
    Tomcat still means Tomcat is up)."""
    try:
        r = requests.get(url, timeout=timeout)
    except requests.RequestException as e:
        return False, None, type(e).__name__
    server = r.headers.get("Server", "")
    hit = expect.lower() in (r.text[:4000] + " " + server).lower()
    found = re.search(r"Apache Tomcat/[\d.]+", r.text)
    return hit, r.status_code, (found.group(0) if found else server or f"{len(r.text)} bytes")


def health(target):
    """Facts about the target now: {'up', 'port_open', 'http_status', 'http_detail', 'container'}."""
    url = f"http://{target['host']}:{target['port']}{target.get('health_path', '/')}"
    port = port_open(target["host"], target["port"])
    answers, status, detail = http_check(url, target.get("expect", "")) if port else (False, None, "port closed")
    out = {"up": bool(port and answers), "port_open": port, "http_status": status, "http_detail": detail,
           "url": url}
    if target.get("kind") == "docker":
        out["container"] = docker_state(target["container"])
    return out


# ------------------------------------------------------------------ actions (fixed commands only)
def _docker(*args, timeout=60):
    try:
        p = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout or p.stderr).strip()[:300]
    except (OSError, subprocess.SubprocessError) as e:
        return -1, f"{type(e).__name__}: {e}"


def docker_state(container):
    rc, out = _docker("inspect", "-f", "{{.State.Status}}", container, timeout=20)
    return out if rc == 0 else f"unknown ({out})"


def restart(target):
    """Restart (or start, if stopped) the approved target. -> (ok, command shown, output)."""
    if target.get("kind") != "docker":
        return False, "-", f"target kind {target.get('kind')!r} is not supported yet"
    state = docker_state(target["container"])
    verb = "start" if state in ("exited", "created") else "restart"
    rc, out = _docker(verb, target["container"])
    return rc == 0, f"docker {verb} {target['container']}", out


def wait_until_up(target, timeout_s, every_s=5, sleep=time.sleep):
    """Check every few seconds until the target is up or the time is over. -> (up, seconds, last facts, checks)."""
    t0, checks = time.time(), 0
    while True:
        checks += 1
        facts = health(target)
        waited = round(time.time() - t0, 1)
        if facts["up"] or waited >= timeout_s:
            return facts["up"], waited, facts, checks
        sleep(every_s)
