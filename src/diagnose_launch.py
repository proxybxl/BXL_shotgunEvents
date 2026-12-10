#!/usr/bin/env python3
#
# Copyright (c) 2026 Boxel Studio.
#
# :Module: diagnose_launch.py
# :Description: Read-only check of why supervisor.py can't bring the
#               daemon up. Never starts or stops anything and never
#               posts to Slack.
#
#               1. Files: are the deployed .py files the expected
#                  versions (sudo env launch, daemon_actions import...)?
#               2. The running supervisor: its interpreter and the
#                  exact environment it hands to the daemon (read from
#                  /proc/<pid>/environ), flagging PYTHON* variables and
#                  values with '%'.
#               3. Load test: runs `shotgunEventDaemon.py` with NO
#                  action (imports every module, prints usage and
#                  exits 2 - no Engine, no SG connection, no events)
#                  three ways: with the supervisor's own environment
#                  (how the no-sudo build launches it), through `sudo`
#                  (how it worked before) and through `sudo env` (the
#                  fix). Any traceback/"can't open file" shows here.
#               4. Config: builds the daemon's Config like it does on
#                  start, with each of those environments.
#               5. State: pidfiles, processes, slack_session.json, the
#                  tail of the supervisor/daemon logs, kernel log
#                  access.
#
#               Usage (as root, with the daemon's interpreter):
#                   sudo python3 diagnose_launch.py [--src DIR]
#               The report is printed and saved to
#               /tmp/diagnose_launch_<timestamp>.txt
#
# :Author: Fidel Moreno Miranda <fidel.moreno@boxelstudio.com>
#

# Standard modules
import argparse
import hashlib
import io
import os
import subprocess
import sys
import time

LOG_DIR = "/var/log/shotgunEventDaemon"
SUPERVISOR_PID_FILE = os.path.join(LOG_DIR, "shotgunEventSupervisor.pid")
DAEMON_PID_FILE = os.path.join(LOG_DIR, "shotgunEventDaemon.pid")
SUPERVISOR_LOG = os.path.join(LOG_DIR, "shotgunEventSupervisor.log")
DAEMON_LOG = os.path.join(LOG_DIR, "shotgunEventDaemon")
SESSION_FILE = os.path.join(LOG_DIR, "slack_session.json")

FILES = ("supervisor.py", "shotgunEventDaemon.py", "daemon_actions.py",
         "daemon_health.py", "daemonizer.py", "db_logger.py",
         "importlib_wrapper.py", "shotgunEventDaemon.conf")

# (file, text, meaning) - which build each file is
MARKERS = (
    ("supervisor.py", "import daemon_actions",
     "supervisor uses daemon_actions (50f586d or later)"),
    ("supervisor.py", "daemon_actions.daemon_env()",
     "supervisor launches WITHOUT sudo (50f586d - the broken build)"),
    ("daemon_actions.py", '"sudo", "env"',
     "daemon_actions launches with `sudo env` (the fix)"),
    ("shotgunEventDaemon.py", "import daemon_actions",
     "daemon imports daemon_actions"),
    ("shotgunEventDaemon.py", "from distutils.version import StrictVersion",
     "daemon imports distutils (needs setuptools on Python 3.12+)"),
    ("supervisor.py", "SlackSession",
     "supervisor has Slack sessions (d9b8cfd or later)"),
)

TIMEOUT = 60

_out = io.StringIO()


def say(text=""):
    print(text)
    _out.write(text + "\n")


def banner(title):
    say()
    say("=" * 78)
    say(title)
    say("=" * 78)


def run(cmd, env=None, cwd=None):
    """Run a command, return (code, stdout+stderr)."""
    try:
        proc = subprocess.run(
            cmd, capture_output=True, text=True, timeout=TIMEOUT,
            env=env, cwd=cwd)
        return proc.returncode, (proc.stdout + proc.stderr).strip()
    except subprocess.TimeoutExpired:
        return "timeout", f"(no exit after {TIMEOUT}s)"
    except Exception as exc:
        return "error", f"{type(exc).__name__}: {exc}"


def read_pid(path):
    try:
        with open(path) as handle:
            return int(handle.read().strip())
    except Exception:
        return None


def tail(path, lines=30):
    try:
        with open(path, "rb") as handle:
            handle.seek(0, 2)
            size = handle.tell()
            handle.seek(max(0, size - 65536))
            text = handle.read().decode("utf-8", errors="replace")
        return "\n".join(text.splitlines()[-lines:])
    except Exception as exc:
        return f"(could not read {path}: {exc})"


def proc_environ(pid):
    try:
        with open(f"/proc/{pid}/environ", "rb") as handle:
            raw = handle.read().split(b"\0")
    except Exception as exc:
        return None, f"{type(exc).__name__}: {exc}"
    env = {}
    for item in raw:
        if b"=" in item:
            key, _, value = item.partition(b"=")
            env[key.decode(errors="replace")] = value.decode(
                errors="replace")
    return env, None


def proc_exe(pid):
    try:
        return os.readlink(f"/proc/{pid}/exe")
    except Exception:
        return None


def ps_lines(marker):
    code, text = run(["ps", "-eo", "pid,ppid,etimes,user,args"])
    if code != 0:
        return [f"(ps failed: {text})"]
    return [line for line in text.splitlines() if marker in line]


def check_files(src):
    banner("1. Deployed files")
    for name in FILES:
        path = os.path.join(src, name)
        if not os.path.exists(path):
            say(f"  MISSING   {name}")
            continue
        with open(path, "rb") as handle:
            data = handle.read()
        stamp = time.strftime("%Y-%m-%d %H:%M",
                              time.localtime(os.path.getmtime(path)))
        crlf = " CRLF!" if b"\r\n" in data else ""
        say(f"  {hashlib.md5(data).hexdigest()[:10]}  {stamp}  "
            f"{len(data):>7} B  {name}{crlf}")
    say()
    for name, text, meaning in MARKERS:
        path = os.path.join(src, name)
        try:
            with open(path, encoding="utf-8", errors="replace") as handle:
                found = text in handle.read()
        except Exception:
            found = None
        flag = {True: "YES", False: "no ", None: "n/a"}[found]
        say(f"  [{flag}] {meaning}")
    triggers = os.path.join(src, "bxl_triggers", "common")
    for name in ("slack_session.py", "slack_msj.py"):
        exists = os.path.exists(os.path.join(triggers, name))
        say(f"  [{'YES' if exists else 'no '}] bxl_triggers/common/{name}")


def check_supervisor_env():
    banner("2. Running supervisor and the environment it passes on")
    for line in ps_lines("supervisor.py") + ps_lines("shotgunEventDaemon.py"):
        say(f"  {line}")
    pid = read_pid(SUPERVISOR_PID_FILE)
    say(f"\n  supervisor pidfile: {pid}")
    if not pid:
        # foreground mode writes no pidfile: take it from ps (skipping
        # sudo wrappers and `stop` helpers)
        for line in ps_lines("supervisor.py"):
            parts = line.split(None, 4)
            if len(parts) == 5 and not parts[4].startswith("sudo ") \
                    and not parts[4].endswith(" stop"):
                pid = int(parts[0])
                say(f"  supervisor from ps: {pid}")
                break
    if not pid:
        return None, None
    exe = proc_exe(pid)
    env, error = proc_environ(pid)
    say(f"  interpreter (/proc/{pid}/exe): {exe}")
    if env is None:
        say(f"  could not read its environment: {error}")
        return exe, None
    say(f"  {len(env)} environment variables")
    for key in sorted(env):
        value = env[key]
        notes = []
        if key.startswith("PYTHON") or key in ("VIRTUAL_ENV", "LD_LIBRARY_PATH",
                                               "LD_PRELOAD"):
            notes.append("affects Python")
        if "%" in value:
            notes.append("has '%'")
        if key in ("PATH", "HOME", "USER", "SUDO_USER", "SHELL", "SITE",
                   "LANG") or notes:
            shown = value if len(value) < 160 else value[:160] + "..."
            say(f"    {key}={shown}"
                + (f"   <-- {', '.join(notes)}" if notes else ""))
    return exe, env


def load_tests(src, python, sup_env):
    banner("3. Loading shotgunEventDaemon.py with no action "
           "(expected: usage + exit 2)")
    script = os.path.join(src, "shotgunEventDaemon.py")
    variants = []
    if sup_env is not None:
        env = dict(sup_env)
        env["BXL_LAUNCHED_BY"] = "supervisor"
        variants.append(("supervisor's env, no sudo (50f586d launch)",
                         [python, script], env))
    variants.append(("sudo (how it worked before)",
                     ["sudo", python, script], None))
    variants.append(("sudo env BXL_LAUNCHED_BY=supervisor (the fix)",
                     ["sudo", "env", "BXL_LAUNCHED_BY=supervisor",
                      python, script], None))
    for label, cmd, env in variants:
        code, text = run(cmd, env=env, cwd="/")
        ok = code == 2 and "usage:" in text
        say(f"\n  --- {label}")
        say(f"  exit={code}  {'OK (loads fine)' if ok else 'PROBLEM'}")
        lines = [ln for ln in text.splitlines()
                 if not ln.startswith("Boxel adding")]
        for line in lines[-25:]:
            say(f"    | {line}")


def config_tests(src, python, sup_env):
    banner("4. Building the daemon Config like a start does")
    snippet = (
        "import sys, os\n"
        f"sys.argv = [{os.path.join(src, 'shotgunEventDaemon.py')!r}]\n"
        f"sys.path.insert(0, {src!r})\n"
        "import shotgunEventDaemon as d\n"
        "path = d._getConfigPath()\n"
        "cfg = d.Config(path)\n"
        "print('config:', path)\n"
        "for getter in ('getEngineScriptName', 'getEnginePIDFile',\n"
        "               'getEventIdFile', 'getLogFile', 'getLogMode'):\n"
        "    fn = getattr(cfg, getter, None)\n"
        "    if fn is None: continue\n"
        "    try:\n"
        "        print(getter, '->', fn())\n"
        "    except Exception as exc:\n"
        "        print(getter, 'FAILED:', type(exc).__name__, exc)\n"
    )
    variants = []
    if sup_env is not None:
        variants.append(("supervisor's env, no sudo",
                         [python, "-c", snippet], dict(sup_env)))
    variants.append(("sudo", ["sudo", python, "-c", snippet], None))
    for label, cmd, env in variants:
        code, text = run(cmd, env=env, cwd="/")
        say(f"\n  --- {label}: exit={code}")
        lines = [ln for ln in text.splitlines()
                 if not ln.startswith("Boxel adding")]
        for line in lines[-20:]:
            say(f"    | {line}")


def state():
    banner("5. State and logs")
    say(f"  daemon pidfile: {read_pid(DAEMON_PID_FILE)}")
    try:
        with open(SESSION_FILE) as handle:
            say(f"  slack_session.json:\n{handle.read()}")
    except Exception as exc:
        say(f"  slack_session.json: {exc}")
    code, text = run(["journalctl", "-k", "--no-pager", "-q",
                      "--since", "-30min"])
    say(f"\n  journalctl -k (last 30 min): exit={code}, "
        f"{len(text.splitlines())} lines")
    for line in [ln for ln in text.splitlines()
                 if "oom" in ln.lower() or "killed process" in ln.lower()
                 or "segfault" in ln.lower()][-10:]:
        say(f"    | {line}")
    say(f"\n  --- {SUPERVISOR_LOG} (tail)")
    for line in tail(SUPERVISOR_LOG, 40).splitlines():
        say(f"    | {line}")
    say(f"\n  --- {DAEMON_LOG} (tail)")
    for line in tail(DAEMON_LOG, 25).splitlines():
        say(f"    | {line}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--src", default=os.path.dirname(os.path.abspath(__file__)),
        help="Daemon src folder (default: this script's folder).")
    args = parser.parse_args()
    src = os.path.abspath(args.src)

    banner("diagnose_launch.py")
    say(f"  when: {time.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    say(f"  host: {os.uname().nodename}")
    say(f"  this python: {sys.executable} ({sys.version.split()[0]})")
    say(f"  euid: {os.geteuid()}  src: {src}")

    check_files(src)
    sup_python, sup_env = check_supervisor_env()
    python = sup_python or sys.executable
    say(f"\n  load/config tests use: {python}")
    load_tests(src, python, sup_env)
    config_tests(src, python, sup_env)
    state()

    report = f"/tmp/diagnose_launch_{time.strftime('%Y%m%d_%H%M%S')}.txt"
    try:
        with open(report, "w") as handle:
            handle.write(_out.getvalue())
        print(f"\nReport saved to {report}")
    except Exception as exc:
        print(f"\nCould not save the report: {exc}")


if __name__ == "__main__":
    main()
