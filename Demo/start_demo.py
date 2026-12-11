import json
import os
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.request
import webbrowser
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
DEMO = BASE / "Demo"
LOG = BASE / "logs" / "io_demo.log"
PARTS_LOGS = BASE / "logs" / "parts"         # the output of each part (instead of a window)
PIDS = DEMO / "demo_windows.json"            # the parts this script started (so 'stop' stops only those)
PY = sys.executable                          # the same Python (and virtual environment) as this terminal
APPD_PORT = 8091
SNOW_API_PORT = 8092
DASH_PORT = 8501
STORE_DB = BASE / "Unified_Operations" / "operations.db"
SCRIPTS = ("server:app", "kafka_consumer.py", "appdynamics_producer.py", "mongo_producer.py", "servicenow_producer.py",
           "dashboard.py", "ai_agent.py", "snow_api:app")

PARTS = [   # name, folder, python arguments, extra environment for that part only
    ("T1 AppDynamics mock", "mock/appdynamics_mock", f"-m uvicorn server:app --port {APPD_PORT}", {"APPD_QUIET": "1"}),
    ("T2 Kafka consumer", "Unified_Operations", "kafka_consumer.py", {}),
    ("T3 AppDynamics producer", "producers", "appdynamics_producer.py", {"APPD_BASE_URL": f"http://localhost:{APPD_PORT}"}),
    ("T4 MongoDB producer", "producers", "mongo_producer.py", {}),
    ("T5 ServiceNow producer", "producers", "servicenow_producer.py", {}),
    ("T6 Dashboard", "Unified_Operations", "-m streamlit run dashboard.py", {}),
    ("T8 ServiceNow mock API", "mock/servicenow", f"-m uvicorn snow_api:app --port {SNOW_API_PORT}", {}),
    ("T7 AI agent", "Unified_Operations", "ai_agent.py", {}),
]


def say(text):
    print(f"{time.strftime('%H:%M:%S')}  {text}", flush=True)


# ------------------------------------------------------------------ checks
def port_open(port, host="localhost"):
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex((host, port)) == 0


def http_ok(url):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))   # localhost: never via a proxy
    try:
        with opener.open(url, timeout=3) as r:
            return r.status < 500
    except Exception:
        return False


def wait_for(check, what, timeout, proc=None):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if proc is not None and proc.poll() is not None:     # the part stopped: still_running() shows the error
            return False
        if check():
            say(f"[OK]    {what} ({time.time() - t0:.0f} s)")
            return True
        time.sleep(2)
    say(f"[WAIT]  {what} is not ready after {timeout} s - look at its output in logs\\parts for an error")
    return False


def log_settled(quiet_seconds=8, timeout=150):
    """Wait until the producers have re-sent the old records and the consumer has stored them (the log stops
    growing), so the cleaned log only shows the demo."""
    t0, last, same_since = time.time(), -1, time.time()
    while time.time() - t0 < timeout:
        size = LOG.stat().st_size if LOG.exists() else 0
        if size != last:
            last, same_since = size, time.time()
        elif time.time() - same_since >= quiet_seconds:
            say(f"[OK]    old records loaded, the pipeline is quiet ({time.time() - t0:.0f} s)")
            return
        time.sleep(2)
    say("[WAIT]  the pipeline is still busy - continuing anyway")


def ai_progress():
    """(ready, waiting) of the AI agent's work, read from the store (table ai_results)."""
    try:
        con = sqlite3.connect(STORE_DB, timeout=10)
        rows = con.execute("SELECT status, COUNT(*) FROM ai_results GROUP BY status").fetchall()
        con.close()
    except sqlite3.Error:
        return 0, 0
    c = dict(rows)
    return c.get("done", 0) + c.get("skipped", 0) + c.get("error", 0), c.get("queued", 0) + c.get("running", 0)


def wait_for_ai_agent(agent_proc, timeout=45 * 60):
    """Wait until the AI agent (T7) has prepared every failed order and open alert that already exists, so every
    pop-up opened in the demo shows a ready answer. Only new events (after this) are prepared while the client
    watches (about 1-3 min each on the CPU server)."""
    say("The AI agent prepares the existing failed orders and open alerts now (diagnosis + RCA), one by one ...")
    time.sleep(25)                                  # the agent looks at the store every 15 s
    t0, last = time.time(), None
    while time.time() - t0 < timeout:
        if agent_proc.poll() is not None:
            say("[WARN]  the AI agent stopped - see logs\\parts\\t7_ai_agent.log")
            return
        ready, waiting = ai_progress()
        if (ready, waiting) != last:
            say(f"[AI]    {ready} ready, {waiting} still to prepare ({time.time() - t0:.0f} s)")
            last = (ready, waiting)
        if not waiting:
            say(f"[OK]    the AI agent has prepared all {ready} existing record(s) - every pop-up shows a ready answer")
            return
        time.sleep(10)
    say("[WAIT]  the AI agent is still busy - continuing; the rest is prepared in the background")


def my_old_processes():
    """Parts of the demo that already run under YOUR Windows user (e.g. in VS Code terminals). Only listed,
    never stopped by this script - other people's processes on this VM are not touched."""
    ps = ("Get-CimInstance Win32_Process -Filter \"Name='python.exe'\" | ForEach-Object { "
          "$o = Invoke-CimMethod -InputObject $_ -MethodName GetOwner; "
          "'{0}|{1}|{2}' -f $_.ProcessId, $o.User, $_.CommandLine }")
    try:
        out = subprocess.run(["powershell", "-NoProfile", "-Command", ps], capture_output=True, text=True,
                             timeout=30).stdout
    except (OSError, subprocess.SubprocessError):
        return []
    me = os.getenv("USERNAME", "").lower()
    found = []
    for line in out.splitlines():
        parts = line.split("|", 2)
        if len(parts) == 3 and parts[1].lower() == me and any(x in parts[2] for x in SCRIPTS):
            found.append((parts[0], parts[2].strip()))
    return found


# ------------------------------------------------------------------ parts (background, no window)
def part_log(title):
    return PARTS_LOGS / (title.lower().replace(" ", "_") + ".log")


def start_part(title, folder, args, extra):
    """Start one part with NO window; everything it prints goes to its own file in logs/parts."""
    PARTS_LOGS.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, PYTHONUNBUFFERED="1", PYTHONIOENCODING="utf-8", **extra)
    with open(part_log(title), "w", encoding="utf-8") as out:
        p = subprocess.Popen([PY, "-u", *args.split()], cwd=BASE / folder, env=env, stdin=subprocess.DEVNULL,
                             stdout=out, stderr=subprocess.STDOUT, creationflags=subprocess.CREATE_NO_WINDOW)
    say(f"[START] {title}  (output: logs\\parts\\{part_log(title).name})")
    return p


def still_running(title, p):
    """True if the part is running. If it stopped, show the end of its output (the error) and stop everything."""
    if p.poll() is None:
        return True
    say(f"[FAIL]  {title} stopped (exit code {p.returncode}). Last lines of logs\\parts\\{part_log(title).name}:")
    try:
        for line in part_log(title).read_text(encoding="utf-8", errors="replace").splitlines()[-15:]:
            print("          " + line)
    except OSError:
        pass
    stop_windows()
    sys.exit("Fix the error above, then run  python start_demo.py  again.")


def saved_pids():
    try:
        return json.loads(PIDS.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def command_line(pid):
    try:
        return subprocess.run(["powershell", "-NoProfile", "-Command",
                               f"(Get-CimInstance Win32_Process -Filter 'ProcessId={int(pid)}').CommandLine"],
                              capture_output=True, text=True, timeout=30).stdout
    except (OSError, subprocess.SubprocessError):
        return ""


def stop_windows():
    pids = saved_pids()
    for title, entry in pids.items():
        if isinstance(entry, dict):                       # a background part: check it is still that program
            pid, mark = entry["pid"], entry["mark"]
        else:                                             # a window from the earlier version of this script
            pid, mark = entry, f"title {title}"
        if mark not in command_line(pid):                 # that PID is no longer ours (e.g. after a reboot)
            continue
        subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True)
        say(f"[STOP]  {title}")
    PIDS.unlink(missing_ok=True)
    if not pids:
        say("Nothing to stop - no parts were started by start_demo.py.")


# ------------------------------------------------------------------ main
def start(every, pause, wait_ai=False, no_story=False):
    if os.name != "nt":
        sys.exit("start_demo.py is made for the Windows VM - run it there.")
    say("Checking the containers ...")
    kafka = os.getenv("KAFKA_SERVER", "localhost:9092").split(",")[0]
    host, port = kafka.rsplit(":", 1)
    if not port_open(int(port), host):
        sys.exit(f"Kafka is not reachable on {kafka}. Start the Kafka container (docker ps), then run again.")
    if not port_open(27017):
        sys.exit("MongoDB is not reachable on localhost:27017. Start the MongoDB container, then run again.")
    if not os.getenv("SPLUNK_PASSWORD"):
        say("[NOTE]  SPLUNK_PASSWORD is not set in this terminal - Splunk searches will use the local log file.")
        say("        To use Splunk: Ctrl+C now, run  $env:SPLUNK_PASSWORD = '...'  and start again. Continuing in 10 s")
        time.sleep(10)

    if saved_pids():
        say("Stopping the parts from the last run ...")
        stop_windows()
        time.sleep(3)
    old = my_old_processes()
    if old:
        say("[CHECK] These programs are already running under your Windows user:")
        for pid, cmd in old:
            say(f"          PID {pid}: {cmd[:110]}")
        say("        If they are your old demo terminals, stop them (Ctrl+C there) and run this again -")
        say("        otherwise they would send everything twice. If one is not yours (e.g. a teammate's app), go on.")
        if input("        Continue anyway? [y/N] ").strip().lower() != "y":
            sys.exit("Stopped - nothing was started.")
    for port, what in ((APPD_PORT, "the AppDynamics mock"), (DASH_PORT, "the dashboard"),
                       (SNOW_API_PORT, "the ServiceNow mock API")):
        if port_open(port):
            sys.exit(f"Port {port} is already in use ({what} is probably still running in another terminal). "
                     f"Stop it with Ctrl+C there, then run again.")

    pids, procs = {}, []
    for i, (title, folder, args, extra) in enumerate(PARTS):
        p = start_part(title, folder, args, extra)
        procs.append((title, p))
        mark = next(x for x in SCRIPTS if x in args)        # e.g. 'kafka_consumer.py' - checked again by 'stop'
        pids[title] = {"pid": p.pid, "mark": mark}
        PIDS.write_text(json.dumps(pids, indent=1), encoding="utf-8")
        if i == 0:
            wait_for(lambda: http_ok(f"http://localhost:{APPD_PORT}/health"), "AppDynamics mock answers", 90, p)
        elif i == 1:
            time.sleep(8)                       # the consumer joins its Kafka group before the producers send
        elif title.startswith("T6"):
            wait_for(lambda: http_ok(f"http://localhost:{DASH_PORT}"), "dashboard answers", 120, p)
        elif title.startswith("T8"):
            wait_for(lambda: http_ok(f"http://localhost:{SNOW_API_PORT}/health"), "ServiceNow mock API answers", 60, p)
        else:
            time.sleep(3)
        still_running(title, p)

    if wait_ai:                                 # first: every existing failed order / open alert gets its answer
        wait_for_ai_agent(dict(procs)["T7 AI agent"])
    say("Waiting until the old records are loaded ...")
    log_settled()
    for title, p in procs:
        still_running(title, p)
    subprocess.run([PY, "reset_demo.py", "--log-only"], cwd=DEMO)
    try:
        subprocess.Popen(f'code "{LOG}"', shell=True)          # open the demo log in VS Code
    except OSError:
        os.startfile(LOG)
    webbrowser.open(f"http://localhost:{DASH_PORT}")          # the dashboard
    say(f"Demo log: {LOG}  (opened in VS Code - put it next to the dashboard)")
    say(f"Dashboard: http://localhost:{DASH_PORT}  (opened in the browser)")
    if no_story:
        say("No demo story / live data (--no-story): only the scenarios you run create orders and incidents. "
            "Run them in another terminal (Demo folder): python run_code_scenarios.py ...")
        say("To stop the parts:  python start_demo.py stop")
        return
    say("The demo story starts in 10 s: use case 1, then live data until you press Ctrl+C")
    time.sleep(10)
    try:
        subprocess.call([PY, "run_usecases.py", "demo", "--every", str(every), "--pause", str(pause)], cwd=DEMO)
    except KeyboardInterrupt:
        pass
    say("Demo story stopped. T1-T7 keep running in the background, so the dashboard stays live.")
    say("To stop them:  python start_demo.py stop")


def main():
    args = sys.argv[1:]
    if args[:1] == ["stop"]:
        stop_windows()
        return
    every = int(args[args.index("--every") + 1]) if "--every" in args else 120
    pause = int(args[args.index("--pause") + 1]) if "--pause" in args else 30
    try:
        start(every, pause, wait_ai="--wait-ai" in args, no_story="--no-story" in args)
    except KeyboardInterrupt:
        say("Start interrupted. To stop the parts already started:  python start_demo.py stop")


if __name__ == "__main__":
    main()
