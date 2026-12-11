"""
SIMILAR-FAILURE GROUPING and DEPLOYMENT NOTE (27-Nov, Decision Agent checkpoint 2). Python only - no LLM call.

GROUPING ONLY: every order keeps its own investigation, its own evidence (its own Splunk lines, commit, incident) and
its own outcome (its own RCA, work note and ticket state). Nothing is shared between orders. Orders that fail with
the SAME SIGNATURE are only shown together:

    signature = error code + failure point (service / operation) + exception + application + deployed version
                (all from THIS order's logs; without an error code and a failure point there is no signature and the
                order is not grouped - never a guess)
    linked    other investigated orders with the same signature that failed within AI_DUP_WINDOW_MIN minutes
    burst     AI_BURST_COUNT or more orders (this one included) with the same signature within AI_BURST_WINDOW_MIN
              minutes -> "possible common incident" banner (one underlying problem may explain them all)

DEPLOYMENT NOTE: when this order ran a deployed version that no earlier investigated failure of the same application
ran, the change is noted as a POSSIBLE CONTRIBUTING FACTOR - never as the root cause and never as proof.

Settings (environment, read at every investigation - a restart of T7 is enough):
    AI_DUP_WINDOW_MIN 30 · AI_BURST_COUNT 3 · AI_BURST_WINDOW_MIN 15 · AI_GROUP_LOOKBACK_H 6 (how far back the saved
    investigations are read) · AI_GROUPING=0 switches grouping and the deployment note off
"""
import os
from datetime import datetime, timedelta, timezone

import event_store


def _int(name, default):
    try:
        return max(1, int(os.getenv(name, str(default))))
    except ValueError:
        return default


def settings():
    return {"dup_window_min": _int("AI_DUP_WINDOW_MIN", 30), "burst_count": _int("AI_BURST_COUNT", 3),
            "burst_window_min": _int("AI_BURST_WINDOW_MIN", 15), "lookback_h": _int("AI_GROUP_LOOKBACK_H", 6)}


def enabled():
    return os.getenv("AI_GROUPING", "1") == "1"


def signature(splunk, ticket):
    """-> dict with 'key', or None when this order's logs do not give a complete enough signature."""
    s, t = splunk or {}, ticket or {}
    code = s.get("error_code") or t.get("error_code")
    if not (s.get("ok") and code and s.get("failure")):
        return None
    parts = {"error_code": code, "failure": s.get("failure"), "exception": s.get("exception") or "-",
             "application": s.get("application") or "-", "version": s.get("app_version") or "-"}
    parts["key"] = " | ".join(str(parts[k]) for k in ("error_code", "failure", "exception", "application", "version"))
    return parts


def _iso(t):
    return t.astimezone(timezone.utc).isoformat() if isinstance(t, datetime) else None


def _parse(x):
    try:
        t = datetime.fromisoformat(str(x).replace("Z", "+00:00"))
        return t if t.tzinfo else t.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None


def recent(exclude_key, lookback_h, limit=300):
    """Signatures saved with the recent investigations of OTHER orders (read only, from ai_results)."""
    since = datetime.now(timezone.utc) - timedelta(hours=lookback_h)
    rows = [r for r in event_store.ai_overview() if r["kind"] == "order" and r["key"] != exclude_key
            and r["status"] in ("done", "running") and (_parse(r.get("finished_at") or r.get("started_at"))
                                                        or since) >= since]
    rows.sort(key=lambda r: r.get("finished_at") or "", reverse=True)
    out = []
    for r in rows[:limit]:
        full = event_store.ai_get(r["key"]) or {}
        d = (((full.get("meta") or {}).get("findings") or {}).get("decision") or {})
        sig, at = d.get("signature"), _parse(d.get("failed_at"))
        if sig and at:
            out.append({"order": r["key"].split(":", 1)[1], "signature": sig, "failed_at": at})
    return out


def correlate(sig, failed_at, key, others=None):
    """-> {'signature', 'failed_at', 'group', 'deployment', 'rules'} for the decision record."""
    cfg = settings()
    out = {"signature": sig, "failed_at": _iso(failed_at), "group": None, "deployment": None, "rules": []}
    if not enabled():
        return out
    if not sig or not isinstance(failed_at, datetime):
        out["rules"].append("Similar failures: not grouped - this order's logs give no complete signature "
                            "(error code + failure point)")
        return out
    others = recent(key, cfg["lookback_h"]) if others is None else others
    same = [o for o in others if o["signature"].get("key") == sig["key"]]
    near = sorted([o for o in same if abs((o["failed_at"] - failed_at).total_seconds()) <= cfg["dup_window_min"] * 60],
                  key=lambda o: o["failed_at"])
    burst = [o for o in same if abs((o["failed_at"] - failed_at).total_seconds()) <= cfg["burst_window_min"] * 60]
    is_burst = len(burst) + 1 >= cfg["burst_count"]
    if near:
        out["group"] = {"orders": [o["order"][:8] for o in near], "count": len(near) + 1, "burst": is_burst,
                        "burst_count": len(burst) + 1, "burst_threshold": cfg["burst_count"],
                        "dup_window_min": cfg["dup_window_min"], "burst_window_min": cfg["burst_window_min"]}
        out["rules"].append(
            (f"Possible common incident: {len(burst) + 1} orders failed with the same signature within "
             f"{cfg['burst_window_min']} min" if is_burst else
             f"Same failure signature as {len(near)} other order(s) within {cfg['dup_window_min']} min")
            + f" ({', '.join(o['order'][:8] for o in near[:8])}) - grouping only, every order is investigated on "
              f"its own")
    else:
        out["rules"].append(f"Similar failures: no other order with this signature within {cfg['dup_window_min']} "
                            f"min")
    out["deployment"] = deployment(sig, failed_at, others)
    if out["deployment"]:
        out["rules"].append(out["deployment"])
    return out


def deployment(sig, failed_at, others):
    """'first investigated failure on version X' when earlier failures of the same application ran another version."""
    ver, app = sig.get("version"), sig.get("application")
    if not ver or ver == "-":
        return None
    before = [o for o in others if o["signature"].get("application") == app and o["failed_at"] < failed_at]
    if not before or any(o["signature"].get("version") == ver for o in before):
        return None
    last = max(before, key=lambda o: o["failed_at"])
    mins = (failed_at - last["failed_at"]).total_seconds() / 60
    return (f"Deployment change (possible contributing factor, not proof): first investigated failure of {app} on "
            f"version {ver}; the previous failure ({last['order'][:8]}, {mins:.0f} min earlier) ran version "
            f"{last['signature'].get('version')}")
