import json
import sqlite3
import sys

import analytics
import event_store
import splunk_client


def hits(label, text, word):
    found = [line.strip() for line in str(text or "").splitlines() if word.lower() in line.lower()]
    for line in found[:10]:
        print(f"  FOUND in {label}: {line[:220]}")
    return len(found)


def main(prefix, word):
    s = analytics.snapshot()
    o = next((x for x in s["orders"] if x["orderId"].lower().startswith(prefix.lower())), None)
    if not o:
        print(f"No order starting with {prefix}")
        return
    oid = o["orderId"]
    print(f"Order {oid} - looking for '{word}'\n")
    n = 0
    n += hits("order records (MongoDB via Kafka)", "\n".join(f"{h['status']} {h['message']}" for h in o["history"]), word)
    logs, src = splunk_client.order_logs(oid)
    print(f"  (Splunk: {len(logs)} log lines from {src})")
    n_logs = hits("Splunk logs of THIS order", "\n".join(json.dumps(x) for x in logs), word)
    n += n_logs
    incs = analytics.incidents_for(o, s["incidents"])
    n += hits("ServiceNow incident for the order's error", "\n".join(json.dumps(i, default=str) for i in incs), word)
    con = sqlite3.connect(str(event_store.DB_PATH))
    con.row_factory = sqlite3.Row
    r = con.execute("SELECT steps, meta, rca_md, answer FROM ai_results WHERE key=?", ["order:" + oid]).fetchone()
    if r:
        n_ai = hits("AI answer (pop-up AI Diagnosis)", r["answer"], word)
        steps = "\n".join(str(x[1]) for x in json.loads(r["steps"] or "[]") if isinstance(x, list) and len(x) > 1)
        n_steps = hits("AI agent steps (tool results)", steps, word)
        n_rca = hits("RCA evidence references", r["rca_md"], word)
        n += n_steps
        print(f"\n  The AI answer mentions it {n_ai} time(s); the RCA document {n_rca} time(s).")
    print("\nRESULT:", f"'{word}' appears in this order's real evidence ({n} line(s)) - see FOUND lines above."
          if n else f"'{word}' is NOT in this order's evidence - it is unsupported and must not be shown.")
    if n and not n_logs:
        print("Note: not in this order's Splunk logs - check whether the FOUND lines are about THIS order.")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("usage: python check_evidence.py <order id or first 8 characters> <word>")
    else:
        main(sys.argv[1], sys.argv[2])
