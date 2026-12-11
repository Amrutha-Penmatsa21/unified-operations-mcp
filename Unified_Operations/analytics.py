from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from statistics import mean, pstdev

import event_store
import incident_match
import sop_knowledge

OPEN_ORDER_STATES = {"PLANNED", "PENDING"}
CLOSED_INCIDENT_STATES = {"resolved", "closed", "canceled", "cancelled"}
SLA_ORDER_MINUTES = 30          # an order still PLANNED/PENDING after this many minutes = SLA at risk
SLA_P1_MINUTES = 15             # a P1 incident still New / unassigned after this many minutes = SLA at risk


def now_utc():
    return datetime.now(timezone.utc)


def parse_utc(text):
    if not text:
        return None
    try:
        t = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def parse_local(text):
    """ServiceNow 'updated' is local VM time 'YYYY-MM-DD HH:MM' or 'YYYY-MM-DD HH:MM:SS'."""
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(str(text), fmt).astimezone(timezone.utc)
        except ValueError:
            continue
    return None


def minutes_since(t):
    return (now_utc() - t).total_seconds() / 60 if t else None


# ------------------------------------------------------------------ orders
def order_summary(records=None, hours=None):
    """Latest status per orderId + history. hours=None -> all data."""
    records = records if records is not None else event_store.read_orders()
    cutoff = now_utc() - timedelta(hours=hours) if hours else None
    by_order = defaultdict(list)
    for r in records:
        r = dict(r, created=parse_utc(r.get("createdDate")))
        if cutoff and r["created"] and r["created"] < cutoff:
            continue
        by_order[r["orderId"]].append(r)
    orders = []
    for oid, hist in by_order.items():
        hist.sort(key=lambda r: (r["created"] or now_utc(), r["id"]))
        last = hist[-1]
        failed_attempts = [h for h in hist if h["status"] == "ERROR"]
        last_error = failed_attempts[-1]["message"] if failed_attempts else ""
        orders.append({
            "orderId": oid, "status": last["status"], "orderType": last["orderType"], "stack": last["stack"],
            "csiAppId": last["csiAppId"], "message": last["message"] or "", "last_error": last_error,
            "error_category": sop_knowledge.category(last_error) if last_error else "",
            "attempts": len(hist), "failed_attempts": len(failed_attempts),
            "recovered": last["status"] == "SUCCESS" and bool(failed_attempts),
            "first_seen": hist[0]["created"], "last_update": last["created"],
            "age_min": minutes_since(last["created"]), "history": hist,
        })
    orders.sort(key=lambda o: o["last_update"] or now_utc(), reverse=True)
    return orders


def order_kpis(orders):
    c = Counter(o["status"] for o in orders)
    completed = c["SUCCESS"] + c["ERROR"]
    sla = [o for o in orders if o["status"] in OPEN_ORDER_STATES and (o["age_min"] or 0) > SLA_ORDER_MINUTES]
    return {
        "total": len(orders), "failed": c["ERROR"], "success": c["SUCCESS"],
        "open": sum(c[s] for s in OPEN_ORDER_STATES), "planned": c["PLANNED"], "pending": c["PENDING"],
        "success_pct": round(100 * c["SUCCESS"] / completed, 1) if completed else None,
        "recovered": sum(1 for o in orders if o["recovered"]),
        "sla_at_risk": len(sla), "sla_orders": [o["orderId"] for o in sla],
        "by_status": dict(c), "by_type": dict(Counter(o["orderType"] for o in orders)),
        "by_error_category": dict(Counter(o["error_category"] for o in orders if o["status"] == "ERROR")),
    }


# ------------------------------------------------------------------ AppDynamics
def alert_summary(events=None):
    """One row per alert_id (OPEN -> UPGRADED/DOWNGRADED -> CLOSED) built from its events."""
    events = events if events is not None else event_store.read_appdynamics()
    by_alert = defaultdict(list)
    for e in events:
        e = dict(e, t=parse_utc(e.get("time")))
        by_alert[e["alert_id"]].append(e)
    alerts = []
    for aid, evs in by_alert.items():
        evs.sort(key=lambda e: (e["t"] or now_utc(), e["event_id"]))
        last = evs[-1]
        is_violation = last.get("alert_id_source") == "HEALTH_RULE_VIOLATION"
        if is_violation:
            state = "CLOSED" if last["alert_status"] == "CLOSED" else "OPEN"
            sev = next((x["severity"] for x in reversed(evs) if x["alert_status"] != "CLOSED"), last["severity"])
        else:
            state, sev = "EVENT", last["severity"]
        alerts.append({
            "alert_id": aid, "state": state, "kind": "Health rule violation" if is_violation else last["event_type"],
            "severity": "Critical" if sev == "ERROR" else "Warning" if sev == "WARN" else "Info",
            "application": last["application"], "tier": last["tier"], "node": last["node"],
            "health_rule": last["health_rule"] or "", "summary": last["summary"],
            "first_seen": evs[0]["t"], "last_update": last["t"], "events": evs,
            "lifecycle": " -> ".join(x["alert_status"] for x in evs), "link": last.get("link"),
        })
    alerts.sort(key=lambda a: a["last_update"] or now_utc(), reverse=True)
    return alerts


def monitored_tiers(alerts, tiers=None):
    """All tiers AppDynamics monitors: the tier list from the AppD topology + any tier seen in an alert.
    Without the topology, a tier that never alerted would be missing and service health would be too low."""
    return {(t["application"], t["tier"]) for t in tiers or []} | {(a["application"], a["tier"]) for a in alerts
                                                                 if a["tier"]}


def alert_kpis(alerts, events=None, tiers=None):
    open_alerts = [a for a in alerts if a["state"] == "OPEN"]
    recent_events = [a for a in alerts if a["state"] == "EVENT" and (minutes_since(a["last_update"]) or 1e9) <= 60]
    tiers = monitored_tiers(alerts, tiers)
    unhealthy = {(a["application"], a["tier"]) for a in open_alerts}
    return {
        "open": len(open_alerts),
        "critical_open": sum(1 for a in open_alerts if a["severity"] == "Critical"),
        "warning_open": sum(1 for a in open_alerts if a["severity"] == "Warning"),
        "events_last_60m": len(recent_events),
        "affected_apps": len({a["application"] for a in open_alerts}),
        "tiers_monitored": len(tiers), "tiers_unhealthy": len(unhealthy),
        "service_health_pct": round(100 * (len(tiers) - len(unhealthy)) / len(tiers), 1) if tiers else None,
        "closed": sum(1 for a in alerts if a["state"] == "CLOSED"),
    }


def tier_health(alerts, tiers=None):
    rows = defaultdict(lambda: {"open_critical": 0, "open_warning": 0, "alerts_total": 0})
    for key in monitored_tiers([], tiers):                 # healthy tiers without any alert are listed too
        rows[key]
    for a in alerts:
        if not a["tier"]:
            continue
        r = rows[(a["application"], a["tier"])]
        r["alerts_total"] += 1
        if a["state"] == "OPEN":
            r["open_critical" if a["severity"] == "Critical" else "open_warning"] += 1
    out = []
    for (app, tier), r in rows.items():
        health = max(0, 100 - 40 * r["open_critical"] - 20 * r["open_warning"])
        out.append({"application": app, "tier": tier, "health": health, **r})
    return sorted(out, key=lambda x: (x["health"], x["tier"]))


def alert_anomalies(events=None, window_min=15, min_windows=4):
    """Statistical anomaly detection (baseline, like AppD): a tier whose alert-event count in the last window is
    above its own average + 2 standard deviations of earlier windows."""
    events = events if events is not None else event_store.read_appdynamics()
    now = now_utc()
    buckets = defaultdict(Counter)
    for e in events:
        t = parse_utc(e.get("time"))
        if t and e.get("tier"):
            buckets[(e["application"], e["tier"])][int((now - t).total_seconds() // (window_min * 60))] += 1
    result = []
    for key, c in buckets.items():
        history = [c.get(i, 0) for i in range(1, max(c) + 1)] if c else []
        current = c.get(0, 0)
        if len(history) < min_windows:
            continue
        m, sd = mean(history), pstdev(history)
        limit = m + 2 * max(sd, 0.5)
        if current >= 3 and current > limit:
            result.append({"application": key[0], "tier": key[1], "last_window": current,
                           "baseline_avg": round(m, 1), "threshold": round(limit, 1), "window_min": window_min})
    return result


# ------------------------------------------------------------------ ServiceNow
def incident_summary(rows=None):
    rows = rows if rows is not None else event_store.read_servicenow()
    out = []
    for r in rows:
        r = dict(r, updated_t=parse_local(r.get("updated")))
        r["open"] = (r.get("state") or "").lower() not in CLOSED_INCIDENT_STATES
        r["p"] = (r.get("priority") or "")[:1]
        out.append(r)
    return out


def incident_kpis(incidents):
    open_inc = [i for i in incidents if i["open"]]
    sla = [i for i in open_inc if i["p"] == "1" and ((i.get("state") == "New") or not i.get("assigned_to"))
           and (minutes_since(i["updated_t"]) or 0) > SLA_P1_MINUTES]
    return {
        "total": len(incidents), "open": len(open_inc),
        "critical_open": sum(1 for i in open_inc if i["p"] == "1"),
        "high_open": sum(1 for i in open_inc if i["p"] == "2"),
        "in_progress": sum(1 for i in open_inc if i.get("state") == "In Progress"),
        "unassigned_open": sum(1 for i in open_inc if not i.get("assigned_to")),
        "resolved": len(incidents) - len(open_inc),
        "by_priority_open": dict(Counter(i.get("priority") for i in open_inc)),
        "by_state": dict(Counter(i.get("state") for i in incidents)),
        "sla_at_risk": len(sla), "sla_incidents": [i["number"] for i in sla],
    }


# ------------------------------------------------------------------ failed orders and their incidents
def correlate(orders, alerts, incidents):
    """Failed IO orders and the incident found for them (4-Dec: by the error in the incident's short description,
    incident_match.py - no id). ServiceNow incidents belong to IO orders only - AppDynamics is a separate system and
    is never matched to an incident (operations team decision)."""
    links = []
    failed = [o for o in orders if o.get("status") == "ERROR"]
    found = incident_match.for_orders(failed, incidents)
    for o in failed:
        for i in found.get(o["orderId"]) or []:
            links.append({"incident": i["number"], "incident_state": i["state"], "priority": i["priority"],
                          "order": o["orderId"][:8], "found_by": i.get("match_how") or incident_match.HOW_TEXT,
                          "detail": f"order {o['status']}: {(o['last_error'] or o['message'])[:80]}"})
    return links


def incidents_for(order, incidents):
    """The ServiceNow incident of one failed IO order (4-Dec): the one the agent found, else the open incident whose
    short description has the order's error. order = the order dict, or its id (then only what the agent found)."""
    return incident_match.for_order(order, incidents)


def incidents_orders(incident, orders):
    """The failed IO orders of one incident (newest first): the orders the agent found it for, and failed orders with
    the same error in the incident's short description."""
    return incident_match.orders_for(incident, orders)


# ------------------------------------------------------------------ everything together
def snapshot(order_hours=None):
    orders = order_summary(hours=order_hours)
    events = event_store.read_appdynamics()
    alerts = alert_summary(events)
    incidents = incident_summary()
    tiers = event_store.read_tiers()
    return {
        "generated_at": now_utc(), "orders": orders, "alerts": alerts, "events": events, "incidents": incidents,
        "order_kpis": order_kpis(orders), "alert_kpis": alert_kpis(alerts, tiers=tiers),
        "incident_kpis": incident_kpis(incidents), "tier_health": tier_health(alerts, tiers), "tiers": tiers,
        "anomalies": alert_anomalies(events),
        "links": correlate(orders, alerts, incidents),
    }


def build_facts(s, max_items=8):
    """Compact, exact text summary for the LLM (aggregates + the most important records)."""
    ok, ak, ik = s["order_kpis"], s["alert_kpis"], s["incident_kpis"]
    lines = [f"DATA SNAPSHOT at {s['generated_at']:%Y-%m-%d %H:%M} UTC (all numbers below are exact, computed by code)",
             "",
             f"IO ORDERS: total {ok['total']}, failed {ok['failed']}, successful {ok['success']}, open {ok['open']} "
             f"(planned {ok['planned']}, pending {ok['pending']}), success rate of completed orders "
             f"{ok['success_pct']}%, recovered after failure {ok['recovered']}, SLA at risk {ok['sla_at_risk']} "
             f"(open > {SLA_ORDER_MINUTES} min).",
             f"Failed orders by SOP error category: {ok['by_error_category']}",
             "Failed orders (latest status ERROR):"]
    for o in [o for o in s["orders"] if o["status"] == "ERROR"][:max_items]:
        lines.append(f"  - order {o['orderId']} ({o['orderType']}, stack {o['stack']}): {o['last_error'][:160]} "
                     f"[category: {o['error_category']}]")
    rec = [o for o in s["orders"] if o["recovered"]]
    if rec:
        lines.append("Recovered orders (failed earlier, now SUCCESS): " + ", ".join(o["orderId"] for o in rec))
    lines += ["",
              f"APPDYNAMICS: open health-rule alerts {ak['open']} (critical {ak['critical_open']}, warning "
              f"{ak['warning_open']}), closed {ak['closed']}, other alert events in last 60 min {ak['events_last_60m']}, "
              f"service health {ak['service_health_pct']}% ({ak['tiers_unhealthy']} of {ak['tiers_monitored']} tiers "
              f"have an open alert).",
              "Open alerts:"]
    for a in [a for a in s["alerts"] if a["state"] == "OPEN"][:max_items]:
        lines.append(f"  - alert {a['alert_id']} {a['severity']} {a['application']}/{a['tier']}: {a['health_rule']} "
                     f"- {a['summary'][:120]}")
    if s["anomalies"]:
        lines.append("Statistical anomalies (alert rate above tier baseline): " + "; ".join(
            f"{x['application']}/{x['tier']} {x['last_window']} events in last {x['window_min']} min vs avg "
            f"{x['baseline_avg']}" for x in s["anomalies"]))
    lines += ["",
              f"SERVICENOW: incidents total {ik['total']}, open {ik['open']} (P1 critical {ik['critical_open']}, "
              f"P2 high {ik['high_open']}), in progress {ik['in_progress']}, unassigned open {ik['unassigned_open']}, "
              f"resolved/closed {ik['resolved']}, P1 SLA at risk {ik['sla_at_risk']}. Open by priority: "
              f"{ik['by_priority_open']}",
              "Open incidents:"]
    for i in [i for i in s["incidents"] if i["open"]][:max_items]:
        lines.append(f"  - {i['number']} {i['priority']} {i['state']} group={i['assignment_group']} "
                     f"assigned={i['assigned_to'] or 'UNASSIGNED'}: {i['short_description']}")
    if s["links"]:
        lines += ["", "CORRELATIONS (exact key matches):"]
        lines += [f"  - {l['incident']} ({l['priority']}, {l['incident_state']}) <-> {l['linked_to']} {l['key']}: "
                  f"{l['detail']}" for l in s["links"]]
    return "\n".join(lines)
