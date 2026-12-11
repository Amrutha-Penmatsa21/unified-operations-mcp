import os
import re
import time
from datetime import timedelta
from functools import lru_cache

import event_store

CLOSED = {"resolved", "closed", "canceled", "cancelled"}
CODE = re.compile(r"\b[A-Z]{2,6}\d{2,4}\b")
UUID = re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I)
LONG_ID = re.compile(r"\b(?:\w*\d{5,}\w*|[0-9a-f]{12,})\b", re.I)     # ids / numbers that differ per order
# words every IO error / incident has - they say nothing about WHICH error it is
STOP = set("""the and for with from this that was were are has have had not but into onto over under when then than
its it's is be been being at on in of to by as or an a io order orders failed failure fail fails failing error errors
issue issues incident problem please check due while during after before step status found unable cannot could
can request again still""".split())
HOW_TEXT = "same error text in its short description"
HOW_AI = "chosen by the AI"


def settings():
    return {"window_h": int(os.getenv("AI_INC_WINDOW_H", "24")), "max": int(os.getenv("AI_INC_MAX", "15")),
            "min_words": int(os.getenv("AI_INC_MIN_WORDS", "2"))}


@lru_cache(maxsize=20000)
def _norm(text):
    t = UUID.sub(" ", text)
    t = LONG_ID.sub(" ", t)
    return " ".join(re.sub(r"[^a-z0-9]+", " ", t.lower()).split())


def norm(text):
    return _norm(str(text or ""))


@lru_cache(maxsize=20000)
def _words(text):
    out = set()
    for w in norm(text).split():
        if len(w) < 3 or w.isdigit() or w in STOP:
            continue
        out.add(w[:-1] if len(w) > 4 and w.endswith("s") else w)      # deployments ~ deployment
    return frozenset(out)


def words(text):
    return _words(str(text or ""))


def code(text):
    m = CODE.search(str(text or ""))
    return m.group(0) if m else None


def codes(text):
    return set(CODE.findall(str(text or "")))


def conflict(error, inc):
    """Different error codes = a different error: the incident's text has error codes and none of them is in the
    order's error (e.g. TCT503 order vs a VRAA100 incident). Text without a code never conflicts."""
    mine = codes(error)
    theirs = codes((inc or {}).get("short_description")) | codes((inc or {}).get("description"))
    return bool(mine and theirs and not (mine & theirs))


def ai_candidates(error, incidents, failed_at=None):
    """The open incidents the AI may choose from: they share at least min_words distinctive words with the error
    (or its error code) and carry no other error code. Empty -> no AI call, no incident."""
    need = settings()["min_words"]
    return [i for i, sc in narrow(error, incidents, failed_at) if sc >= need and not conflict(error, i)]


def _link_ok(m, error, inc):
    """A saved link is used only if it still passes the safety rule (links the AI made before the rule existed)."""
    return not ("AI" in (m.get("how") or "") and error is not None and conflict(error, inc))


def same_text(error, inc):
    """The short description has the order's error message word for word (or is a part of it)."""
    sd, e = norm((inc or {}).get("short_description")), norm(error)
    if not sd or not e:
        return False
    return e in sd or (len(sd) >= 20 and sd in e)


def is_open(inc):
    return inc.get("open") if "open" in inc else (inc.get("state") or "").lower() not in CLOSED


def _updated(inc):
    if inc.get("updated_t") is not None:
        return inc["updated_t"]
    import analytics                                 # late import: analytics imports this module
    return analytics.parse_local(inc.get("updated"))


def score(error, inc):
    sd = inc.get("short_description") or ""
    c = code(error)
    return len(words(error) & words(sd)) + (5 if c and c in sd.upper() else 0)


def narrow(error, incidents, failed_at=None):
    """Open incidents with a short description, updated since the window before the failure, best first."""
    cfg = settings()
    since = failed_at - timedelta(hours=cfg["window_h"]) if failed_at else None
    out = []
    for i in incidents or []:
        if not is_open(i) or not (i.get("short_description") or "").strip():
            continue
        t = _updated(i)
        if since and t and t < since:
            continue
        out.append((score(error, i), str(i.get("updated") or ""), i))
    out.sort(key=lambda x: (x[0], x[1]), reverse=True)
    return [(i, s) for s, _, i in out[:cfg["max"]]]


_SAVED = {"t": 0.0, "rows": None, "db": None}


def saved_matches():
    """What the agents found (event_store incident_matches), read at most once a second - the dashboard and the AI
    agent ask for it for every order."""
    if (_SAVED["rows"] is None or time.monotonic() - _SAVED["t"] > 1.0
            or _SAVED["db"] != str(event_store.DB_PATH)):
        _SAVED.update(t=time.monotonic(), rows=event_store.match_all(), db=str(event_store.DB_PATH))
    return _SAVED["rows"]


def _forget():
    _SAVED["rows"] = None


def _taken(saved=None):
    """incident number -> order ids that took it."""
    out = {}
    for m in saved_matches() if saved is None else saved:
        out.setdefault(m["number"], set()).add(m["order_id"])
    return out


def prefer(incs, order_id, saved=None):
    """Several incidents fit: the one this order took before, else one no other order has taken, else the newest."""
    if not incs:
        return None
    if len(incs) == 1:
        return incs[0]
    taken = _taken(saved)
    mine = [i for i in incs if order_id in taken.get(i["number"], set())]
    free = [i for i in incs if not (taken.get(i["number"], set()) - {order_id})]
    key = lambda i: str(i.get("updated") or "")                                         # noqa: E731
    return sorted(mine or free or incs, key=key)[-1]


def _in_window(inc, since):
    if not since:
        return True
    t = _updated(inc)
    return not (t and t < since)


def exact(error, incidents, failed_at=None, order_id=None, saved=None):
    """The open incident whose short description has the same error text (or None). Python only - no scoring, so it
    is fast enough for every failed order on every refresh."""
    since = failed_at - timedelta(hours=settings()["window_h"]) if failed_at else None
    found = [i for i in incidents or [] if is_open(i) and same_text(error, i) and _in_window(i, since)]
    return prefer(found, order_id, saved)


def closed_same(error, incidents, failed_at=None):
    """No open incident: the newest Resolved / Closed incident with the same error text, updated in the window (e.g.
    resolved by an earlier order's verified fix) - reported, never updated."""
    since = failed_at - timedelta(hours=settings()["window_h"]) if failed_at else None
    found = [i for i in incidents or [] if not is_open(i) and same_text(error, i)
             and not (since and _updated(i) and _updated(i) < since)]
    return sorted(found, key=lambda i: str(i.get("updated") or ""))[-1] if found else None


def _failed_at(order):
    return next((h["created"] for h in order.get("history") or [] if h.get("status") == "ERROR"),
                order.get("last_update"))


def for_order(order, incidents, saved=None):
    """The incident(s) of one failed order: the one the agent found (saved), else the open incident with the same
    error text. order = the order dict (or only its id: then only what the agent saved). saved = event_store
    .match_all() when the caller already has it. -> list of 0 or 1."""
    oid = order.get("orderId") if isinstance(order, dict) else order
    if not oid:
        return []
    mine = next((m for m in (saved_matches() if saved is None else saved) if m["order_id"] == oid), None)
    error = order.get("last_error") if isinstance(order, dict) else None
    if mine:
        inc = next((i for i in incidents if i.get("number") == mine["number"]), None)
        if inc and _link_ok(mine, error, inc):
            return [dict(inc, match_how=mine["how"], match_reason=mine.get("reason") or "")]
    if not isinstance(order, dict) or not (order.get("last_error") or "").strip():
        return []
    inc = exact(order["last_error"], incidents, _failed_at(order), oid, saved)
    return [dict(inc, match_how=HOW_TEXT, match_reason="")] if inc else []


def for_orders(orders, incidents, saved=None):
    """for_order() for many failed orders at once (the dashboard's snapshot): order id -> list of 0 or 1 incident.
    The open incidents' texts are prepared once, so every refresh stays fast."""
    saved = saved_matches() if saved is None else saved
    mine = {m["order_id"]: m for m in saved}
    by_num = {i.get("number"): i for i in incidents}
    opens = [(i, norm(i.get("short_description"))) for i in incidents
             if is_open(i) and (i.get("short_description") or "").strip()]
    hours = settings()["window_h"]
    out = {}
    for o in orders:
        oid = o["orderId"]
        m = mine.get(oid)
        if m and m["number"] in by_num and _link_ok(m, o.get("last_error"), by_num[m["number"]]):
            out[oid] = [dict(by_num[m["number"]], match_how=m["how"], match_reason=m.get("reason") or "")]
            continue
        e = norm(o.get("last_error"))
        if not e:
            out[oid] = []
            continue
        failed_at = _failed_at(o)
        since = failed_at - timedelta(hours=hours) if failed_at else None
        found = [i for i, sd in opens if (e in sd or (len(sd) >= 20 and sd in e)) and _in_window(i, since)]
        inc = prefer(found, oid, saved)
        out[oid] = [dict(inc, match_how=HOW_TEXT, match_reason="")] if inc else []
    return out


def orders_for(inc, orders, saved=None):
    """The failed orders of one incident: those the agent found it for, and failed orders with the same error text
    that no other incident was found for."""
    return orders_by_incident([inc], orders, saved).get(inc.get("number"), [])


def orders_by_incident(incidents, orders, saved=None):
    """incident number -> its failed orders, for many incidents in one pass (the incidents table)."""
    rows_saved = saved_matches() if saved is None else saved
    incs = {i.get("number"): i for i in incidents}
    good = {m["order_id"]: m for m in rows_saved}
    taken = {m["order_id"]: m["number"] for m in rows_saved}
    by_num = {}
    for o in orders:
        m = good.get(o["orderId"])
        if m and (m["number"] not in incs or _link_ok(m, o.get("last_error"), incs[m["number"]])):
            by_num.setdefault(m["number"], []).append(o)
        elif m:
            taken.pop(o["orderId"], None)            # an unsafe AI link: the order is free again
    failed = [(o, norm(o.get("last_error"))) for o in orders
              if o.get("status") == "ERROR" and o["orderId"] not in taken]
    out = {}
    for inc in incidents:
        num, sd = inc.get("number"), norm(inc.get("short_description"))
        rows = list(by_num.get(num, []))
        if sd:
            rows += [o for o, e in failed if e and (e in sd or (len(sd) >= 20 and sd in e))]
        out[num] = rows
    return out


def save(order_id, inc, how, reason=""):
    event_store.match_save(order_id, inc["number"], inc.get("sys_id"), how, reason)
    _forget()


def note_written(order_id):
    event_store.match_noted(order_id)
    _forget()


def shared_with(order_id, number):
    """Other orders that took the same incident and already wrote its full work note."""
    _forget()                                    # the updater needs the latest, not a second-old copy
    return [m["order_id"] for m in saved_matches()
            if m["number"] == number and m["order_id"] != order_id and m.get("noted")]


def how_text(inc):
    """How the incident was found, for the screens: 'Found by the same error text in its short description' /
    'Found by the AI: <reason>'."""
    how = (inc or {}).get("match_how") or HOW_TEXT
    if "AI" in how:                              # also matches saved before 04-Dec afternoon ('... from the open ...')
        return "Found by the AI" + (f": {inc['match_reason']}" if (inc or {}).get("match_reason") else "")
    return "Found by the " + HOW_TEXT
