import os
import re

import splunk_client

APP_PREFIX = os.getenv("CODE_PACKAGE_PREFIX", "com.io.")
MAX_FRAMES = 8

FRAME = re.compile(r"^\s*at\s+(?:[\w.]+/)?([\w.$]+)\.([\w$<>]+)\(([^:()]+)(?::(\d+))?\)")
CAUSED = re.compile(r"^\s*Caused by:\s*([\w.$]+)(?::\s*(.*))?$")
HEAD = re.compile(r"^([\w.$]+)(?::\s*(.*))?$")
LOOP = re.compile(r"\bloop\s*:\s*(\d+)", re.I)
ATTEMPTS = re.compile(r"after\s+(\d+)\s+attempts?(?:\s+in\s+(\d+)\s*s)?", re.I)
INTERVAL = re.compile(r"interval\s+(\d+)\s*ms", re.I)

# Splunk service -> the downstream system it talks to (IO log format)
DOWNSTREAM = {"Order-Planning": "ServiceNow CMDB", "Template-Validation": "IO database (template catalogue)",
              "Infrastructure-Provisioning": "vRA", "VRA-Deployment": "vRA",
              "Ansible-Automation": "Ansible Automation Platform (AAP Controller)",
              "Host-Inventory-Validation": "Ansible inventory", "EEMS-Entitlement-Validation": "EEMS"}


def parse_stack(text):
    """A Java stack trace -> [{exception, message, frames}] (the thrown exception first, then each 'Caused by')."""
    chain = []
    for raw in (text or "").splitlines():
        line = raw.rstrip()
        if not line.strip():
            continue
        m = FRAME.match(line)
        if m and chain:
            chain[-1]["frames"].append({"cls": m.group(1), "method": m.group(2), "file": m.group(3),
                                        "line": int(m.group(4)) if m.group(4) else None})
            continue
        m = CAUSED.match(line)
        if m:
            chain.append({"exception": m.group(1), "message": (m.group(2) or "").strip(), "frames": []})
            continue
        if not chain and not line.startswith((" ", "\t")):
            m = HEAD.match(line.strip())
            if m and "." in m.group(1):
                chain.append({"exception": m.group(1), "message": (m.group(2) or "").strip(), "frames": []})
    return chain


def is_app(frame):
    return bool(frame) and frame["cls"].startswith(APP_PREFIX)


def app_frames(frames):
    return [f for f in frames or [] if is_app(f)]


def short(frame):
    """com.io.orchestration.validation.OrderValidator.resolveAppInstanceId(OrderValidator.java:36) -> short form."""
    if not frame:
        return "-"
    return f"{frame['cls'].rsplit('.', 1)[-1]}.{frame['method']}({frame['file']}:{frame['line']})"


def _first_caller_in_other_class(frames, cls):
    for f in app_frames(frames):
        if f["cls"].split("$")[0] != cls.split("$")[0]:
            return f
    return None


def _event_view(e):
    chain = parse_stack(e.get("stackTrace"))
    root = chain[-1] if chain else None
    where = next((f for c in reversed(chain) for f in app_frames(c["frames"])[:1]), None)
    if not where and e.get("sourceFile"):
        where = {"cls": e.get("sourceClass") or "", "method": e.get("sourceMethod") or "", "file": e["sourceFile"],
                 "line": e.get("sourceLine")}
    return chain, root, where


def analyze(events):
    events = list(events or [])
    fp = splunk_client.failure_point(events)
    out = {"found": bool(fp), "failure": None, "application": None, "appVersion": None, "gitCommit": None,
           "branch": None, "host": None, "correlationId": None, "chain": [], "root": None, "location": None,
           "throw_frames": [], "has_stack": False, "related": [], "retries": {}, "downstream": None}
    for key in ("application", "appVersion", "gitCommit", "branch", "host", "correlationId"):
        src = fp if fp and fp.get(key) else next((e for e in events if e.get(key)), None)
        out[key] = (src or {}).get(key)
    if not fp:
        return out
    out["failure"] = {k: fp.get(k) for k in ("timestamp", "service", "operation", "errorCode", "exception", "message")}
    out["downstream"] = DOWNSTREAM.get(fp.get("service"))
    chain, root, where = _event_view(fp)
    out["chain"], out["has_stack"] = chain, bool(chain and any(c["frames"] for c in chain))
    out["root"] = ({"exception": root["exception"], "message": root["message"]} if root else
                   {"exception": fp.get("exception"), "message": fp.get("message")} if fp.get("exception") else None)
    out["location"] = where

    # the frames worth reading in the code, most relevant first:
    #  1 where the root cause was thrown, 2 where a warning before the failure was thrown, 3 the code that handled
    #  that warning (first caller in another class), 4 where the reported exception was thrown, 5 its caller
    ranked = []
    if root:
        top = (app_frames(root["frames"]) or [None])[0]
        ranked.append(top)
    corr = fp.get("correlationId")
    for e in events:
        if e is fp or e.get("timestamp", "") > fp.get("timestamp", "") or e.get("level") not in ("WARN", "ERROR"):
            continue
        if corr and e.get("correlationId") and e.get("correlationId") != corr:
            continue
        if not (e.get("exception") or e.get("stackTrace")):
            continue
        c, r, w = _event_view(e)
        out["related"].append({"timestamp": e.get("timestamp"), "level": e.get("level"), "service": e.get("service"),
                               "operation": e.get("operation"), "status": e.get("status"),
                               "exception": (r or {}).get("exception") or e.get("exception"),
                               "message": (r or {}).get("message") or e.get("message"), "location": w,
                               "frames": app_frames(c[0]["frames"]) if c else []})
        if c:
            frames = app_frames(c[0]["frames"])
            if frames:
                ranked += [frames[0], _first_caller_in_other_class(frames, frames[0]["cls"])]
    if chain:
        outer = app_frames(chain[0]["frames"])
        if outer:
            ranked += [outer[0], _first_caller_in_other_class(outer, outer[0]["cls"])]
    # the entry point of the thread (e.g. the queue worker) says nothing about this failure: left out
    entry = {(f["cls"], f["method"]) for c in chain[:1] for f in app_frames(c["frames"])[-2:]}
    seen, frames = set(), []
    for n, f in enumerate(ranked):
        if not f or (n > 0 and (f["cls"], f["method"]) in entry):
            continue
        key = (f["cls"].split("$")[0], _real_method(f["method"]))
        if key not in seen:
            seen.add(key)
            frames.append(f)
    out["throw_frames"] = frames[:MAX_FRAMES]

    texts = [fp.get("message") or ""] + [e.get("message") or "" for e in events
                                         if e.get("correlationId") == corr or not corr]
    for t in texts:
        if "loop" not in out["retries"] and LOOP.search(t):
            out["retries"]["loop"] = int(LOOP.findall(t)[-1])
        m = ATTEMPTS.search(t)
        if m and "attempts" not in out["retries"]:
            out["retries"]["attempts"] = int(m.group(1))
            if m.group(2):
                out["retries"]["seconds"] = int(m.group(2))
        m = INTERVAL.search(t)
        if m and "interval_ms" not in out["retries"]:
            out["retries"]["interval_ms"] = int(m.group(1))
    return out


def _real_method(name):
    """lambda$validateTemplate$0 -> validateTemplate (the method that contains the lambda)."""
    m = re.match(r"lambda\$(\w+)\$\d+", name or "")
    return m.group(1) if m else name


def real_method(name):
    return _real_method(name)


def _clip(text, n):
    text = " ".join(str(text or "").split())
    return text if len(text) <= n else text[:n - 3] + "..."


def evidence_lines(a, ist=None):
    """Short evidence lines (each becomes one evidence id). ist = function datetime-text -> 'HH:MM:SS IST'."""
    lines = []
    if not a or not a.get("found"):
        return lines
    chain = a.get("chain") or []
    if a.get("has_stack"):
        root, outer = chain[-1], chain[0]
        loc = a.get("location")
        text = (f"STACK TRACE {'root cause' if len(chain) > 1 else 'exception'} {root['exception']}" + (f": {_clip(root['message'], 170)}" if root["message"]
                                                                  else "")
                + (f" at {loc['cls']}.{loc['method']}({loc['file']}:{loc['line']})" if loc else ""))
        if len(chain) > 1:
            first = (app_frames(outer["frames"]) or [None])[0]
            text += f"; reported as {outer['exception'].rsplit('.', 1)[-1]} at {short(first)}"
        lines.append(text)
    elif a.get("failure", {}).get("exception"):
        lines.append(f"NO STACK TRACE in the logs of this order - only the exception class "
                     f"{a['failure']['exception']} at {a['failure']['service']}/{a['failure']['operation']}")
    for r in a.get("related") or []:
        when = ist(r["timestamp"]) if ist else r["timestamp"]
        frames = r.get("frames") or []
        path = " <- ".join(short(f) for f in frames[:3])
        lines.append(f"{r['level']} {when} {r['service']}/{r['operation']} {r.get('status') or ''} BEFORE THE FAILURE: "
                     f"{r['exception']}: {_clip(r['message'], 150)}" + (f" at {path}" if path else ""))
    ret = a.get("retries") or {}
    if ret.get("attempts") or ret.get("loop"):
        parts = []
        if ret.get("attempts"):
            parts.append(f"{ret['attempts']} attempts" + (f" in {ret['seconds']} s" if ret.get("seconds") else ""))
        if ret.get("interval_ms"):
            parts.append(f"interval {ret['interval_ms']} ms")
        if ret.get("loop"):
            parts.append(f"loop:{ret['loop']}")
        lines.append("RETRIES exhausted: " + ", ".join(parts))
    if a.get("appVersion") or a.get("gitCommit"):
        lines.append(f"BUILD application {a.get('application') or '-'} version {a.get('appVersion') or 'unknown'} "
                     f"commit {(a.get('gitCommit') or 'unknown')[:12]} branch {a.get('branch') or 'unknown'} "
                     f"host {a.get('host') or 'unknown'}")
    return lines
