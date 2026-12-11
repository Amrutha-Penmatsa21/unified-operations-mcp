import json
import os
import sys
from pathlib import Path

from confluent_kafka import Consumer

import event_store

sys.path.append(str(Path(__file__).resolve().parent.parent))         # the C:/poc folder: shared demo log
from demo_log import log as demo_log  # noqa: E402

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
TOPICS = ["appdynamics-alerts", "servicenow-incidents", "io-orders"]
GROUP_ID = os.getenv("KAFKA_GROUP", "unified-operations-consumer")

ROUTES = {
    "appdynamics": (event_store.upsert_appdynamics, lambda m: f"AppDynamics alert {m.get('alert_id')} "
                                                              f"{m.get('alert_status')} ({m.get('severity')}) {m.get('tier')}"),
    "servicenow": (event_store.upsert_servicenow, lambda m: f"ServiceNow {m.get('number')} {m.get('state')} "
                                                            f"({m.get('priority')})"),
    "mongodb": (event_store.upsert_order, lambda m: f"IO order {m.get('orderId')} {m.get('status')}"),
    "appdynamics-topology": (event_store.upsert_tier, lambda m: f"tier {m.get('application')}/{m.get('tier')}"),
}


def log(text):
    """One line in the terminal and in the shared demo log logs/io_demo.log."""
    demo_log("Kafka -> Dashbrd", text)


def main():
    con = event_store.connect()
    c = Consumer({"bootstrap.servers": KAFKA_SERVER, "group.id": GROUP_ID,
                  "auto.offset.reset": "earliest", "enable.auto.commit": True})
    c.subscribe(TOPICS)
    log(f"[START]  consuming {TOPICS} from {KAFKA_SERVER} (group {GROUP_ID}) -> {event_store.DB_PATH}")
    try:
        while True:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log(f"[KAFKA]  {msg.error()}")
                continue
            try:
                data = json.loads(msg.value())
            except (json.JSONDecodeError, TypeError):
                log(f"[SKIP]   {msg.topic()} offset {msg.offset()}: not JSON")
                continue
            route = ROUTES.get(data.get("source"))
            if not route:
                log(f"[SKIP]   {msg.topic()} offset {msg.offset()}: unknown source {data.get('source')!r}")
                continue
            upsert, describe = route
            upsert(con, data)
            text = f"received from Kafka topic {msg.topic()} (offset {msg.offset()}): {describe(data)} -> on the dashboard"
            if data.get("source") == "appdynamics-topology":
                print(text, flush=True)                 # the tier list repeats every 10 min: terminal only
            else:
                log(text)
    except KeyboardInterrupt:
        log("[STOP]   consumer stopped")
    finally:
        c.close()
        con.close()


if __name__ == "__main__":
    main()
