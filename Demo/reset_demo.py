import json
import os
import shutil
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

from pymongo import MongoClient

BASE = Path(__file__).resolve().parent.parent
sys.path.append(str(BASE))
import demo_log  # noqa: E402

DB =BASE / "Unified_Operations" / "operations.db"
SNOW = BASE / "mock" / "data" / "servicenow_incidents.json"
LOGS = BASE / "logs"
BACKUPS = BASE / "backups"
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")


def db_files():
    return [p for p in (DB, DB.with_name(DB.name + "-wal"), DB.with_name(DB.name + "-shm")) if p.exists()]


def clear_store(folder):
    """Back up operations.db (a consistent copy, WAL included) and delete every row of every table."""
    src = sqlite3.connect(DB, timeout=15)
    try:
        dst = sqlite3.connect(folder / DB.name)
        with dst:
            src.backup(dst)                           # the backup file: restore puts it back as operations.db
        dst.close()
        tables = [r[0] for r in src.execute("SELECT name FROM sqlite_master WHERE type='table' "
                                            "AND name NOT LIKE 'sqlite_%'")]
        with src:
            for t in tables:
                src.execute(f'DELETE FROM "{t}"')
        src.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        src.close()


def orders():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)["io-order"]["orders"]


def reset():
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    folder = BACKUPS / f"demo_reset_{stamp}"
    col = orders()
    count = col.count_documents({})                     # fails here (nothing changed) if MongoDB is not running
    folder.mkdir(parents=True)

    # 1. dashboard store: copied with SQLite's own backup, then every table emptied with SQL. This works even when
    #    Windows keeps a lock on the file (moving the file would fail with "in use").
    if DB.exists():
        try:
            clear_store(folder)
        except sqlite3.OperationalError as e:
            print(f"[STOP]   operations.db is busy ({e}). Stop the Kafka consumer and the dashboard "
                  f"(python start_demo.py stop, or Ctrl+C in their terminals), then run again.")
            sys.exit(1)
    print(f"[OK]     dashboard store saved and cleared ({DB.name})")

    # 2. MongoDB orders: copy to a backup collection + a JSON file, then empty the collection
    docs = list(col.find({}))
    if docs:
        col.database[f"orders_backup_{stamp}"].insert_many(docs)
    (folder / "orders.json").write_text(json.dumps(docs, default=str, indent=1), encoding="utf-8")
    col.delete_many({})
    print(f"[OK]     {count} MongoDB order records saved (collection orders_backup_{stamp}) and cleared")

    # 3. ServiceNow sample file
    if SNOW.exists():
        shutil.copy2(SNOW, folder / SNOW.name)
    SNOW.write_text("[]\n", encoding="utf-8")
    print("[OK]     ServiceNow incidents saved and cleared")

    # 4. log files
    if LOGS.exists():
        (folder / "logs").mkdir()
        for f in LOGS.glob("*.log"):
            shutil.move(str(f), folder / "logs" / f.name)
        for f in LOGS.glob("*.lock"):
            f.unlink(missing_ok=True)
    print("[OK]     demo log saved and cleared (logs/io_demo.log starts empty)")

    (folder / "README.txt").write_text(
        f"Backup made by reset_demo.py on {datetime.now():%d-%b-%Y %H:%M:%S}\n"
        f"MongoDB orders: collection io-order.orders_backup_{stamp} ({count} records) and orders.json\n"
        f"Restore: python reset_demo.py --restore {folder.name}\n", encoding="utf-8")
    print(f"\nBackup folder: {folder}")
    print(f"To undo:       python reset_demo.py --restore {folder.name}")
    print("\nNext: start the AppDynamics mock in quiet mode, the Kafka consumer, the 3 producers and the dashboard.")


def reset_log():
    """Only the demo log: copied to backups/log_reset_<date_time>, then emptied in place. Nothing else is touched,
    so yesterday's orders, alerts and incidents stay on the dashboard and the new live events come in on top."""
    logs = [f for f in LOGS.glob("*.log") if f.stat().st_size] if LOGS.exists() else []
    if not logs:
        print("[OK]     the demo log is already empty - nothing to clear")
        return
    folder = BACKUPS / f"log_reset_{datetime.now():%Y%m%d_%H%M%S}"
    folder.mkdir(parents=True, exist_ok=True)
    fd = demo_log._lock()                              # the running programs wait a moment, no line is cut
    try:
        for f in logs:
            shutil.copy2(f, folder / f.name)
            f.write_text("", encoding="utf-8")         # emptied in place: the running programs keep writing to it
    except PermissionError:
        print("[STOP]   the log file is locked by another program - close it there and run again.")
        sys.exit(1)
    finally:
        if fd is not None:
            os.close(fd)
            try:
                os.remove(demo_log.LOCK)
            except OSError:
                pass
    demo_log.log("USE CASE", f"===== New demo log - earlier lines saved in backups/{folder.name} =====")
    print(f"[OK]     demo log saved to {folder} and emptied - dashboard data NOT touched")


def restore(name):
    folder = BACKUPS / name
    if not folder.exists():
        print(f"[STOP]   no backup folder {folder}")
        sys.exit(1)
    stamp = name.replace("demo_reset_", "")
    saved = folder / DB.name
    if saved.exists():
        try:
            src, dst = sqlite3.connect(saved), sqlite3.connect(DB, timeout=15)
            with dst:
                src.backup(dst)                       # writes the saved store into operations.db (no file move)
            src.close()
            dst.close()
        except sqlite3.OperationalError as e:
            print(f"[STOP]   operations.db is busy ({e}). Stop the Kafka consumer and the dashboard, then run again.")
            sys.exit(1)
        print("[OK]     dashboard store restored")

    col = orders()
    backup = list(col.database[f"orders_backup_{stamp}"].find({}))
    col.delete_many({})
    if backup:
        col.insert_many(backup)
    print(f"[OK]     {len(backup)} MongoDB order records restored")

    if (folder / SNOW.name).exists():
        shutil.copy2(folder / SNOW.name, SNOW)
        print("[OK]     ServiceNow incidents restored")
    print("\nNow restart the consumer, the producers and the dashboard.")


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "--restore":
        restore(sys.argv[2])
    elif len(sys.argv) >= 2 and sys.argv[1] == "--log-only":
        reset_log()
    else:
        reset()
