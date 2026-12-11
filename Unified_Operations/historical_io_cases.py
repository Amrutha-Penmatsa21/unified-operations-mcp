import argparse
import json
import re
import sqlite3
import uuid
from datetime import datetime, timezone

import event_store

TABLE = """
CREATE TABLE IF NOT EXISTS io_cases (
    case_id TEXT PRIMARY KEY, order_id TEXT, application TEXT, service TEXT, operation TEXT, error_signature TEXT,
    error_code TEXT, exception TEXT, root_exception TEXT, source_location TEXT, app_version TEXT, git_commit TEXT,
    root_cause TEXT, root_cause_status TEXT, resolution TEXT, outcome TEXT, evidence_refs TEXT,
    verification TEXT DEFAULT 'unverified', verified_by TEXT, verified_at TEXT, note TEXT, created_at TEXT);
CREATE INDEX IF NOT EXISTS ix_cases_signature ON io_cases(error_signature);
"""
WEIGHTS = {"error_signature": 3, "exception": 2, "root_exception": 2, "source_location": 3, "service": 1,
           "error_code": 1, "application": 1}
MIN_SCORE = 4


def _con():
    con = sqlite3.connect(event_store.KNOW_PATH, timeout=10)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript(TABLE)
    return con


def _now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _norm(text):
    return " ".join(re.findall(r"[a-z]{3,}", (text or "").lower()))


def symptoms(order_id, signature, analysis):
    """The technical symptoms of one failed order, as stored and searched."""
    a = analysis or {}
    fail, root, loc = a.get("failure") or {}, a.get("root") or {}, a.get("location") or {}
    return {"order_id": order_id, "application": a.get("application") or "", "service": fail.get("service") or "",
            "operation": fail.get("operation") or "", "error_signature": signature or "",
            "error_code": fail.get("errorCode") or "", "exception": fail.get("exception") or "",
            "root_exception": root.get("exception") or "",
            "source_location": f"{loc.get('file')}:{loc.get('method')}" if loc.get("file") else "",
            "app_version": a.get("appVersion") or "", "git_commit": a.get("gitCommit") or ""}


def save_case(order_id, signature, analysis, root_cause="", root_cause_status="", resolution="", outcome="",
              evidence_refs=None):
    """The AI agent's result for one order, saved as 'unverified'. The same order again replaces its unverified case
    (an engineer's confirmation is kept)."""
    sym = symptoms(order_id, signature, analysis)
    con = _con()
    try:
        old = con.execute("SELECT case_id, verification FROM io_cases WHERE order_id=?", [order_id]).fetchone()
        if old and old["verification"] != "unverified":
            return old["case_id"]
        case_id = old["case_id"] if old else "CASE-" + uuid.uuid4().hex[:8].upper()
        row = dict(sym, case_id=case_id, root_cause=root_cause or "", root_cause_status=root_cause_status or "",
                   resolution=resolution or "", outcome=outcome or "",
                   evidence_refs=json.dumps(evidence_refs or []), verification="unverified", created_at=_now())
        con.execute(f"INSERT OR REPLACE INTO io_cases ({','.join(row)}) VALUES ({','.join('?' * len(row))})",
                    list(row.values()))
        con.commit()
        return case_id
    finally:
        con.close()


def find_similar(order_id, signature, analysis, k=3):
    """Earlier cases with the same technical symptoms (not this order), best first, each with its score, the
    symptoms that matched and its verification status. Also says if confirmed cases disagree on the root cause."""
    sym = symptoms(order_id, signature, analysis)
    con = _con()
    try:
        rows = [dict(r) for r in con.execute("SELECT * FROM io_cases WHERE order_id != ? AND verification != "
                                             "'rejected'", [order_id or ""])]
    finally:
        con.close()
    scored = []
    for r in rows:
        same = [f for f in WEIGHTS if sym.get(f) and r.get(f) == sym[f]]
        score = sum(WEIGHTS[f] for f in same)
        if score >= MIN_SCORE:
            scored.append(dict(r, score=score, matched=same))
    scored.sort(key=lambda r: (r["verification"] != "confirmed", -r["score"], r["created_at"] or ""))
    best = scored[:k]
    confirmed = {_norm(r["root_cause"]): r for r in scored if r["verification"] == "confirmed" and r["root_cause"]}
    return {"cases": best, "total": len(scored), "confirmed": sum(r["verification"] == "confirmed" for r in scored),
            "conflict": len(confirmed) > 1,
            "conflicting": [{"case_id": r["case_id"], "root_cause": r["root_cause"]} for r in confirmed.values()]
            if len(confirmed) > 1 else []}


def set_verification(case_id, status, by, root_cause=None, resolution=None, note=None):
    if status not in ("confirmed", "rejected", "unverified"):
        raise ValueError(status)
    con = _con()
    try:
        r = con.execute("SELECT * FROM io_cases WHERE case_id=?", [case_id]).fetchone()
        if not r:
            raise KeyError(case_id)
        con.execute("UPDATE io_cases SET verification=?, verified_by=?, verified_at=?, root_cause=?, resolution=?, "
                    "note=? WHERE case_id=?",
                    [status, by, _now(), root_cause if root_cause is not None else r["root_cause"],
                     resolution if resolution is not None else r["resolution"], note if note is not None else r["note"],
                     case_id])
        con.commit()
    finally:
        con.close()


def list_cases(limit=50):
    con = _con()
    try:
        return [dict(r) for r in con.execute("SELECT * FROM io_cases ORDER BY created_at DESC LIMIT ?", [limit])]
    finally:
        con.close()


def evidence_lines(result):
    """(source, text) pairs for the evidence list. Every line says it is HISTORY, with its verification status."""
    out = []
    for r in (result or {}).get("cases") or []:
        status = {"confirmed": f"CONFIRMED by {r['verified_by'] or 'an engineer'}",
                  "unverified": "UNVERIFIED (earlier AI investigation, not confirmed by an engineer)"}.get(
            r["verification"], r["verification"])
        out.append((f"Historical case {r['case_id']}",
                    f"HISTORY (not evidence for this order) {r['case_id']} order {r['order_id'][:8]} "
                    f"{(r['created_at'] or '')[:10]}, {status}; matched on {', '.join(r['matched'])}; root cause "
                    f"({r['root_cause_status'] or 'unknown'}): {r['root_cause'] or 'not recorded'}"
                    + (f"; resolution: {r['resolution']}" if r["resolution"] else "")))
    if (result or {}).get("conflict"):
        out.append(("Historical cases", "HISTORY CONFLICT confirmed cases with these symptoms have DIFFERENT root "
                    "causes: " + " | ".join(f"{x['case_id']}: {x['root_cause']}" for x in result["conflicting"])))
    return out


def main():
    ap = argparse.ArgumentParser(description="Historical IO failure cases (engineer verification)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    s = sub.add_parser("show")
    s.add_argument("case_id")
    for name in ("confirm", "reject"):
        c = sub.add_parser(name)
        c.add_argument("case_id")
        c.add_argument("--by", required=True, help="engineer name")
        c.add_argument("--root-cause")
        c.add_argument("--resolution")
        c.add_argument("--note")
    args = ap.parse_args()
    if args.cmd == "list":
        rows = list_cases()
        if not rows:
            print("No cases yet - the AI agent saves one for every investigated failed order.")
        for r in rows:
            print(f"{r['case_id']}  {r['verification']:<10} {r['created_at'][:16]}  order {r['order_id'][:8]}  "
                  f"{r['error_signature'][:40]:<40}  {r['source_location']}")
    elif args.cmd == "show":
        r = next((x for x in list_cases(10 ** 6) if x["case_id"] == args.case_id), None)
        print(json.dumps(r, indent=2) if r else f"No case {args.case_id}")
    else:
        set_verification(args.case_id, "confirmed" if args.cmd == "confirm" else "rejected", args.by,
                         args.root_cause, args.resolution, args.note)
        print(f"{args.case_id} {args.cmd}ed by {args.by}")


if __name__ == "__main__":
    main()
