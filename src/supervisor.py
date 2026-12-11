#!/usr/bin/env python
#
# :Module: supervisor.py
# :Description: Supervisor and Watchdog for shotgunEventDaemon.py.
#               Launches the daemon, restarts it on SIGHUP (sent by
#               bxlApp_triggers_git_autopull.py after a successful pull),
#               and runs a coordinated background watchdog thread that:
#                 1. Detects unexpected daemon stops/crashes, cleans up
#                    stale pidfiles, relaunches the daemon (with crash-loop
#                    backoff), and reports both the crash context and
#                    recovery status to Slack (#log-pipe-triggers).
#                 2. Detects and terminates duplicate shotgunEventDaemon.py
#                    processes not registered in the pidfile.
#
#               Slack: each supervisor run is one *session* in
#               #log-pipe-triggers (bxl_triggers.common.slack_session):
#               a parent message edited in place with the live status,
#               and every lifecycle/watchdog message as a reply in its
#               thread. Critical replies (crash loop, failed relaunch,
#               hung daemon, aborted reload) are also broadcast to the
#               channel and mention the owners. Crash replies carry a
#               post-mortem built by daemon_health.py (resource
#               samples, kernel log, log errors, plugin backlogs).
#
#               Usage mirrors the daemon's own CLI exactly:
#                   sudo python3 supervisor.py start|stop|restart|foreground
#               The mode given here is the mode the child daemon is
#               launched with too, and is preserved across every reload.
#

import configparser
import os
import pickle
import signal
import socket
import subprocess
import sys
import threading
import time

import daemon_actions
import daemon_health
import daemonizer

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

# Vendored dependencies & bxl_triggers for Slack reporting
_PACKAGES_DIR = "/srv/shotgunEvents-master/src/site-packages"
if _PACKAGES_DIR not in sys.path and os.path.isdir(_PACKAGES_DIR):
    sys.path.append(_PACKAGES_DIR)

_TRIGGERS_DIR = "/srv/shotgunEvents-master/src/bxl_triggers"
if _TRIGGERS_DIR not in sys.path and os.path.isdir(_TRIGGERS_DIR):
    sys.path.append(_TRIGGERS_DIR)

DAEMON_SCRIPT = os.path.join(SCRIPT_DIR, "shotgunEventDaemon.py")
DAEMON_CONF_FILE = os.path.join(SCRIPT_DIR, "shotgunEventDaemon.conf")
DAEMON_PID_FILE = "/var/log/shotgunEventDaemon/shotgunEventDaemon.pid"
DAEMON_LOG_FILE = "/var/log/shotgunEventDaemon/shotgunEventDaemon"
DEFAULT_EVENT_ID_FILE = "/var/log/shotgunEventDaemon/shotgunEventDaemon.id"

# Output of each `shotgunEventDaemon.py start` launcher (before the
# daemon detaches), shown when a daemon fails to come up.
DAEMON_LAUNCH_LOG = "/var/log/shotgunEventDaemon/daemon_launch.log"
LAUNCH_LOG_MAX_BYTES = 1024 * 1024

SUPERVISOR_PID_FILE = "/var/log/shotgunEventDaemon/shotgunEventSupervisor.pid"
SUPERVISOR_LOG_FILE = "/var/log/shotgunEventDaemon/shotgunEventSupervisor.log"

LOG_PIPE_TRIGGERS_CHANNEL_ID = "C08UT5TSH33"

_SITE_DOMAIN_MAP = {
    "Boxel": ["boxel.lan", "No domain found (Localhost/Workgroup)"],
    "Centergrid": ["centergrid.boxel.lan"],
}

# How often to check whether the daemon has actually stopped, and how
# often to log a "still waiting" status line while doing so. Deliberately
# no upper bound after which the supervisor gives up and launches a
# replacement anyway: launching a new daemon while the old one might
# still be alive is exactly how two processes end up racing over the
# same eventIdFile, producing duplicate event processing. If a stop
# genuinely never finishes, that needs a human to look at it - the
# supervisor keeps logging that it's waiting, it does not paper over the
# situation by starting a replacement.
DAEMON_STOP_POLL_INTERVAL_SECONDS = 1
DAEMON_STOP_LOG_INTERVAL_SECONDS = 10
DAEMON_STOP_GRACE_SECONDS = 60

# How long to wait for a new pidfile to appear after 'start' before giving
# up. Unlike the stop side above, giving up here is safe: no replacement
# process is launched as a result, so there's nothing left racing against
# anything - a human just needs to look at why 'start' didn't come up.
DAEMON_START_CONFIRM_TIMEOUT_SECONDS = 15

# Same reasoning as DAEMON_STOP_* above, for a foreground-mode child
# (tracked via its Popen handle instead of a pidfile) - no give-up point
# that would let a replacement be launched before this one is confirmed
# gone.
FOREGROUND_STOP_POLL_INTERVAL_SECONDS = 1
FOREGROUND_STOP_LOG_INTERVAL_SECONDS = 10

# Watchdog check interval & crash-loop backoff parameters
WATCHDOG_CHECK_INTERVAL_SECONDS = 5
CRASH_WINDOW_SECONDS = 300
CRASH_BACKOFF_SCHEDULE_SECONDS = (0, 10, 30, 60)
DUPLICATE_STOP_TIMEOUT_SECONDS = 30

# Watchdog stall & lag detection thresholds:
# - shotgunEventDaemon.py saves eventIdFile on every _mainLoop pass (~5s).
#   If eventIdFile hasn't been touched for STUCK_EVENT_ID_FILE_SECONDS while
#   the daemon process is alive, the main loop is hung/frozen.
STUCK_EVENT_ID_FILE_SECONDS = 600
HUNG_DAEMON_STOP_TIMEOUT_SECONDS = 60
PLUGIN_LAG_CHECK_INTERVAL_SECONDS = 60
PLUGIN_LAG_WARN_THRESHOLD = 500
PLUGIN_LAG_CLEAR_THRESHOLD = 100

# Right after a (re)launch the daemon is expected to be behind while it
# catches up - lag alerts in that window are noise, not news.
LAG_GRACE_AFTER_LAUNCH_SECONDS = 180

# This many crashes inside CRASH_WINDOW_SECONDS is a crash loop: the
# reply is broadcast to the channel and mentions the owners.
CRASH_LOOP_ALERT_COUNT = 3

# Health sampling: a line in the supervisor log every
# HEALTH_LOG_INTERVAL_SECONDS (history that survives a crash even
# without Slack), and the processed-event head read from eventIdFile
# every HEAD_SAMPLE_EVERY_N_CHECKS watchdog checks (for throughput).
HEALTH_LOG_INTERVAL_SECONDS = 60
HEAD_SAMPLE_EVERY_N_CHECKS = 6

# Who gets mentioned on critical replies. Override with
# `owner_emails = a@x, b@y` under [supervisor] in shotgunEventDaemon.conf.
DEFAULT_OWNER_EMAILS = ("fidel.moreno@boxelstudio.com",)

SESSION_SUPERSEDED_TEXT = (
    ":black_circle: Session closed: the supervisor started again "
    "without a clean stop recorded for this session (crash, kill or "
    "reboot).")

# Parent message status -> (icon, label)
STATUS_DISPLAY = {
    "starting": (":large_yellow_circle:", "Daemon starting"),
    "running": (":large_green_circle:", "Daemon running"),
    "degraded": (":large_yellow_circle:",
                 "Daemon running, plugins lagging"),
    "crash_loop": (":red_circle:", "Daemon crash loop"),
    "down": (":red_circle:", "Daemon not running, (re)launch failing"),
    "stopped": (":black_circle:", "Session ended"),
}


def _log(message: str) -> None:
    """Print a timestamped, immediately-flushed status line.

    Args:
        message (str): The message to log.
    """
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {message}", flush=True)


def _resolve_site_and_host():
    """Return (site_name, hostname, domain) for Slack notifications."""
    hostname = socket.gethostname()
    fqdn = socket.getfqdn()
    domain = (
        fqdn.split(".", 1)[1]
        if "." in fqdn
        else "No domain found (Localhost/Workgroup)"
    )
    site_name = os.environ.get("SITE")
    if not site_name:
        site_name = "Boxel"
        for cand_site, domains in _SITE_DOMAIN_MAP.items():
            if domain in domains:
                site_name = cand_site
                break
    return site_name, hostname, domain


def _slack_session_module():
    """Return bxl_triggers.common.slack_session, or None.

    None (e.g. an older bxl_triggers clone without it) means every
    message is posted flat to the channel, as before sessions.
    """
    try:
        from bxl_triggers.common import slack_session
        return slack_session
    except Exception as exc:
        _log(f"slack_session unavailable, flat Slack messages: {exc}")
        return None


def _owner_emails() -> list:
    """Return the owner emails mentioned on critical replies.

    Read from `owner_emails` under [supervisor] in the daemon conf,
    falling back to DEFAULT_OWNER_EMAILS.
    """
    if os.path.isfile(DAEMON_CONF_FILE):
        try:
            cfg = configparser.ConfigParser()
            cfg.read(DAEMON_CONF_FILE)
            raw = cfg.get("supervisor", "owner_emails", fallback="")
            emails = [e.strip() for e in raw.split(",") if e.strip()]
            if emails:
                return emails
        except Exception:
            pass
    return list(DEFAULT_OWNER_EMAILS)


_owner_mentions_cache = None


def _owner_mentions() -> str:
    """Return Slack mentions (`<@U..>`) for the owners, cached.

    Only a successful lookup is cached, so a Slack hiccup is retried
    on the next critical reply.
    """
    global _owner_mentions_cache
    if _owner_mentions_cache:
        return _owner_mentions_cache
    try:
        from bxl_triggers.common import slack_msj as bxl_slack
        ids = [bxl_slack.get_user_id_by_email(e) for e in _owner_emails()]
    except Exception as exc:
        _log(f"Could not resolve owner Slack ids: {exc}")
        return ""
    mentions = " ".join(f"<@{uid}>" for uid in ids if uid)
    if mentions:
        _owner_mentions_cache = mentions
    return mentions


def _post_slack(message: str, broadcast: bool = False,
                mention_owner: bool = False):
    """Post to #log-pipe-triggers, in the open session thread if any.

    Blocking; use _notify_slack_async from the lifecycle/watchdog
    loops.

    Returns:
        The Slack response (has `ts` when ok), or None.
    """
    if mention_owner:
        mentions = _owner_mentions()
        if mentions:
            message = f"{message}\n     • *Owner:* {mentions}"
    session_mod = _slack_session_module()
    if session_mod is not None:
        try:
            return session_mod.post(
                message, channel_id=LOG_PIPE_TRIGGERS_CHANNEL_ID,
                broadcast=broadcast)
        except Exception as exc:
            _log(f"Session post failed, trying flat: {exc}")
    try:
        from bxl_triggers.common import slack_msj as bxl_slack
        return bxl_slack.send_slack_message_to_channel(
            message, LOG_PIPE_TRIGGERS_CHANNEL_ID
        )
    except Exception:
        pass
    try:
        import slack_msj as local_slack
        local_slack.send_slack_message(message)
    except Exception as exc:
        _log(f"Slack notification failed: {exc}")
    return None


def _notify_slack_async(message: str, broadcast: bool = False,
                        mention_owner: bool = False,
                        on_posted=None) -> None:
    """Post to Slack (see _post_slack) on a daemon thread.

    Never blocks the supervisor's lifecycle or watchdog loops, and never
    raises if Slack is unreachable.

    Args:
        message: Message text.
        broadcast: For a thread reply, also show it in the channel.
        mention_owner: Append the owners' mentions.
        on_posted: Called with the Slack response once posted ok
            (e.g. to keep its `ts` for a later edit).
    """
    def _worker():
        response = _post_slack(message, broadcast, mention_owner)
        if on_posted is None:
            return
        try:
            if response and response.get("ok"):
                on_posted(response)
        except Exception as exc:
            _log(f"Slack post callback failed: {exc}")

    thread = threading.Thread(
        target=_worker, name="SupervisorSlackNotifier", daemon=True
    )
    thread.start()


def _edit_slack_message_async(ts: str, message: str) -> None:
    """Edit an earlier #log-pipe-triggers message on a daemon thread."""
    def _worker():
        try:
            from bxl_triggers.common import slack_msj as bxl_slack
            bxl_slack.update_slack_message(
                message, LOG_PIPE_TRIGGERS_CHANNEL_ID, ts)
        except Exception as exc:
            _log(f"Slack edit failed: {exc}")

    threading.Thread(
        target=_worker, name="SupervisorSlackEditor", daemon=True
    ).start()


def _clock(epoch: float) -> str:
    """Local HH:MM:SS of an epoch time."""
    return time.strftime("%H:%M:%S", time.localtime(epoch))


def _code_block(lines: list) -> str:
    """Wrap lines in a Slack code block (no triple backticks inside)."""
    body = "\n".join(line.replace("```", "'''") for line in lines)
    return f"```{body}```"


def _format_crash_message(
    crash_no: int,
    in_window: int,
    dead_pid,
    cause: str,
    report: dict,
    recovery_line: str,
    detected_at: float,
) -> str:
    """Build the crash reply: what died, why, and the post-mortem.

    Args:
        crash_no: Crash number within this session.
        in_window: Crashes within CRASH_WINDOW_SECONDS, this included.
        dead_pid: PID of the daemon that died.
        cause: Fallback cause from the watchdog's own observation.
        report: SupervisorDaemon._build_crash_report() result.
        recovery_line: Relaunch outcome.
        detected_at: When the watchdog noticed (epoch).
    """
    window_min = CRASH_WINDOW_SECONDS // 60
    icon = ":sos:" if in_window >= CRASH_LOOP_ALERT_COUNT else (
        ":rotating_light:")
    lines = [
        f"{icon} *Daemon down* · {_clock(detected_at)} — crash "
        f"#{crash_no} this session ({in_window} in the last "
        f"{window_min} min)"
    ]

    facts = f"     • *PID:* `{dead_pid}`"
    if report.get("lived") is not None:
        facts += f" · lived `{daemon_health.fmt_duration(report['lived'])}`"
    if report.get("silence") is not None:
        facts += (f" · log silent `"
                  f"{daemon_health.fmt_duration(report['silence'])}` "
                  f"before detection")
    lines.append(facts)

    kernel = report.get("kernel") or {}
    if kernel.get("detail"):
        lines.append(f"     • *Cause:* {kernel['detail']} · _per kernel log_")
    else:
        source = report.get("kernel_source", "unavailable")
        note = ("no kernel record" if source != "unavailable"
                else "kernel log unavailable")
        lines.append(f"     • *Cause:* {cause} ({note})")

    summary = report.get("summary")
    if summary:
        last_proc = summary["last"]["process"]
        n_children = len(last_proc.get("children") or [])
        lines.append(
            f"     • *Daemon memory:* `"
            f"{daemon_health.fmt_kb(summary['first_total_kb'])}` → "
            f"peak `{daemon_health.fmt_kb(summary['peak_total_kb'])}`"
            f" (incl. {n_children} worker process(es)) over the last "
            f"`{daemon_health.fmt_duration(summary['window_s'])}`")
        host = []
        if summary.get("min_mem_available_pct") is not None:
            host.append(
                f"free memory min `{summary['min_mem_available_pct']:.0f}%`")
        if summary.get("max_swap_used_pct") is not None:
            host.append(
                f"swap used max `{summary['max_swap_used_pct']:.0f}%`")
        if summary.get("max_psi") is not None:
            host.append(f"memory pressure max `{summary['max_psi']:.0f}%`")
        load = summary["last"]["system"].get("load")
        if load:
            host.append(f"load `{load[0]:.1f}`")
        if host:
            lines.append("     • *Host:* " + " · ".join(host))
        lines.append(
            f"     • *Threads / open files (last sample):* "
            f"`{last_proc.get('threads')}` / `{last_proc.get('fds')}`")
        if summary.get("events_per_min") is not None:
            lines.append(
                f"     • *Throughput:* ~`{summary['events_per_min']:.0f}`"
                f" events/min")
    else:
        lines.append("     • *Daemon memory:* no samples (it died "
                     "before the first watchdog check)")

    backlogs = report.get("backlogs") or []
    if backlogs:
        lines.append("     • *Biggest backlogs:* " + " · ".join(
            f"`{name}` {count}" for name, count in backlogs))
    top = report.get("top_processes") or []
    if top:
        lines.append("     • *Biggest processes now:* " + " · ".join(
            f"{cmd} ({pid}) {daemon_health.fmt_kb(rss)}"
            for pid, rss, cmd in top))
    lines.append(f"     • *Recovery:* {recovery_line}")

    if kernel.get("lines"):
        lines.append("     *Kernel log:*\n" + _code_block(kernel["lines"]))
    fault = report.get("fault")
    if fault:
        lines.append(
            f"     *Python stack at the crash* ({fault['fatal']}, "
            f"{fault['threads']} threads, full dump in "
            f"`{daemon_health.FAULT_LOG}`) — faulting thread, newest "
            f"call first:\n" + _code_block(fault["current"]
                                           or ["(no frames)"]))
        if fault.get("network"):
            lines.append("     *Other threads inside ssl/socket/http "
                         "code at that moment:*\n"
                         + _code_block(fault["network"]))
    stderr_lines = report.get("stderr") or []
    if stderr_lines and not fault:
        # A fault dump already has the stacks; stderr would repeat it.
        lines.append(f"     *Daemon stderr* (last lines, "
                     f"`{daemon_health.STDERR_LOG}`):\n"
                     + _code_block(stderr_lines))
    log = report.get("log") or {}
    if log.get("problem_lines"):
        lines.append("     *Last warnings/errors in the daemon log:*\n"
                     + _code_block(log["problem_lines"]))
    elif log.get("last_lines"):
        lines.append("     *Last daemon log lines (no errors):*\n"
                     + _code_block(log["last_lines"][-4:]))
    return "\n".join(lines)


def _pid_is_alive(pid: int) -> bool:
    """Return whether a process with the given PID is currently running.

    Args:
        pid (int): The process id to check.
    """
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def _read_pid_file(path: str):
    """Read an integer PID from a pidfile, if present and valid.

    Args:
        path (str): Path to the pidfile.

    Returns:
        int or None: The PID, or None if the file is missing/unreadable.
    """
    try:
        with open(path, "r") as pid_file:
            return int(pid_file.read().strip())
    except (IOError, ValueError):
        return None


def _write_pid_file(path: str, pid: int) -> None:
    """Write an integer PID to `path`."""
    try:
        with open(path, "w") as pid_file:
            pid_file.write(f"{pid}\n")
    except OSError as exc:
        _log(f"Could not write pidfile {path}: {exc}")


def _resolve_event_id_file() -> str:
    """Resolve the `eventIdFile` path from `shotgunEventDaemon.conf`,
    falling back to `DEFAULT_EVENT_ID_FILE`.
    """
    if os.path.isfile(DAEMON_CONF_FILE):
        try:
            cfg = configparser.ConfigParser()
            cfg.read(DAEMON_CONF_FILE)
            path = cfg.get("daemon", "eventIdFile", fallback="").strip()
            if path:
                return path
        except Exception:
            pass
    return DEFAULT_EVENT_ID_FILE


def _list_running_daemon_pids() -> list:
    """Return a list of live `shotgunEventDaemon.py` PIDs (excluding `stop`
    or `sudo` wrapper processes).
    """
    if os.name == "nt":
        return []
    try:
        result = subprocess.run(
            ["ps", "-eo", "pid,cmd"],
            capture_output=True,
            text=True,
            timeout=10,
        )
    except Exception:
        return []

    pids = []
    for line in result.stdout.splitlines()[1:]:
        parts = line.split(None, 1)
        if len(parts) < 2:
            continue
        cmd = parts[1].strip()
        if "shotgunEventDaemon.py" not in cmd:
            continue
        if (
            "diagnose_daemon.py" in cmd
            or cmd.endswith(" stop")
            or cmd.startswith("sudo ")
        ):
            continue
        try:
            pid = int(parts[0])
            if _pid_is_alive(pid):
                pids.append(pid)
        except ValueError:
            continue
    return pids


def _list_running_supervisor_pids(exclude_pids=()) -> list:
    """Return a list of live `supervisor.py` PIDs (excluding `stop` or `sudo`
    wrapper processes and any PID in `exclude_pids`).
    """
    if os.name == "nt":
        return []
    excluded = set(exclude_pids or ())
    try:
        result = subprocess.run(
            ["ps", "-eo", "pid,cmd"],
            capture_output=True,
            text=True,
            timeout=10,
        )
    except Exception:
        return []

    pids = []
    for line in result.stdout.splitlines()[1:]:
        parts = line.split(None, 1)
        if len(parts) < 2:
            continue
        cmd = parts[1].strip()
        if "supervisor.py" not in cmd:
            continue
        if (
            "diagnose_daemon.py" in cmd
            or cmd.endswith(" stop")
            or cmd.startswith("sudo ")
        ):
            continue
        try:
            pid = int(parts[0])
            if pid not in excluded and _pid_is_alive(pid):
                pids.append(pid)
        except ValueError:
            continue
    return pids


def _purge_extra_supervisor_processes(keep_pid=None) -> list:
    """Terminate (`SIGKILL`) all `supervisor.py` processes other than `keep_pid`
    (and `os.getpid()`), ensuring `SUPERVISOR_PID_FILE` matches `keep_pid`.

    `SIGKILL` is used deliberately so an extra supervisor's `SIGTERM` handler
    does not stop the daemon referenced by the shared `DAEMON_PID_FILE`.
    """
    exclude = {os.getpid()}
    if keep_pid is not None:
        exclude.add(keep_pid)
    extra_pids = _list_running_supervisor_pids(exclude_pids=exclude)
    purged = []
    for pid in extra_pids:
        try:
            _log(f"[Purge] Terminating extra supervisor process pid={pid} (SIGKILL).")
            os.kill(pid, signal.SIGKILL)
            purged.append(pid)
        except OSError as exc:
            _log(f"[Purge] Could not kill extra supervisor pid={pid}: {exc}")

    if keep_pid is not None and _pid_is_alive(keep_pid):
        if _read_pid_file(SUPERVISOR_PID_FILE) != keep_pid:
            _write_pid_file(SUPERVISOR_PID_FILE, keep_pid)
    return purged


def _purge_all_daemon_processes(
    grace_timeout: int = DUPLICATE_STOP_TIMEOUT_SECONDS,
) -> list:
    """Purge all running `shotgunEventDaemon.py` processes on the host so a
    subsequent `start` or `stop` begins from a completely clean state.

    Sends `SIGTERM` first so any active daemon can flush its `eventIdFile`,
    waits up to `grace_timeout` seconds, and escalates to `SIGKILL` for any
    process that does not exit in time. Also removes any leftover
    `DAEMON_PID_FILE`.
    """
    pids = _list_running_daemon_pids()
    pidfile_pid = _read_pid_file(DAEMON_PID_FILE)
    if (
        pidfile_pid is not None
        and pidfile_pid not in pids
        and _pid_is_alive(pidfile_pid)
    ):
        pids.append(pidfile_pid)

    purged = []
    if pids:
        _log(f"[Purge] Stopping all running daemon process(es): {pids}.")
        for pid in pids:
            try:
                os.kill(pid, signal.SIGTERM)
            except OSError:
                pass

        deadline = time.time() + max(1, grace_timeout)
        while time.time() < deadline:
            alive = [p for p in pids if _pid_is_alive(p)]
            if not alive:
                break
            time.sleep(1)

        for pid in pids:
            if _pid_is_alive(pid):
                _log(
                    f"[Purge] Daemon pid={pid} still alive after "
                    f"{grace_timeout}s; sending SIGKILL."
                )
                try:
                    os.kill(pid, signal.SIGKILL)
                except OSError:
                    pass
                kill_deadline = time.time() + 10
                while time.time() < kill_deadline and _pid_is_alive(pid):
                    time.sleep(0.5)
            if not _pid_is_alive(pid):
                purged.append(pid)

    if os.path.exists(DAEMON_PID_FILE):
        try:
            os.remove(DAEMON_PID_FILE)
        except OSError:
            pass
    return purged


class SupervisorDaemon(daemonizer.Daemon):
    """Owns the daemon's lifecycle, reloads it on SIGHUP, and runs a
    coordinated watchdog thread that monitors the child daemon process,
    cleans up duplicate instances, auto-restarts on unexpected exits,
    and reports lifecycle/watchdog events to Slack (#log-pipe-triggers).
    """

    def __init__(self, child_mode: str):
        """Initialize the supervisor.

        Args:
            child_mode (str): Either "start" or "foreground" - the mode
                the child daemon is launched with, and re-launched with on
                every reload.
        """
        self.child_mode = child_mode
        self._daemon_proc = None  # Popen handle, only used in foreground mode
        self._tracked_daemon_pid = None
        self._restart_requested = False
        self._stopping = False
        self._child_stop_done = False
        self._lifecycle_lock = threading.Lock()
        self._crash_timestamps = []
        self._last_launch_time = time.time()
        self._last_lag_check_time = 0.0
        self._lagging_plugins_alerted = set()
        self._event_id_file = _resolve_event_id_file()

        # Post-mortem data (see daemon_health.py)
        self._sampler = daemon_health.ResourceSampler()
        self._checks_done = 0
        self._last_head_event_id = None
        self._last_health_log_time = 0.0

        # Slack session (see bxl_triggers.common.slack_session). The
        # counters belong to the session whose parent is _session_ts:
        # a newer session (e.g. a release opened by the autopull
        # trigger) resets them.
        self._session_ts = None
        self._session_title = None
        self._session_started_at = time.time()
        self._session_crashes = 0
        self._session_reloads = 0
        self._last_incident = None  # (epoch, short text)
        self._last_launch_ok = True
        self._last_launch_attempt_time = time.time()
        self._launch_log_offset = None
        self._session_failed_starts = 0
        self._failed_start_alerted = False
        self._crash_loop_alerted = False
        self._stopped = False
        self._parent_text_sent = None
        self._parent_lock = threading.Lock()

        # Open lag alert replies, edited when their plugins recover:
        # plugin name -> alert dict (see _check_plugin_cursor_lag).
        self._lag_alerts = {}
        self._lag_lock = threading.Lock()

        super(SupervisorDaemon, self).__init__(
            "shotgunEventSupervisor",
            SUPERVISOR_PID_FILE,
            stdout=SUPERVISOR_LOG_FILE,
            stderr=SUPERVISOR_LOG_FILE,
        )

    def _handle_reload(self, signum, frame) -> None:
        """SIGHUP handler: request a reload on the next loop tick."""
        _log("Received reload signal (SIGHUP); restart requested.")
        self._restart_requested = True

    def _launch_child(self) -> bool:
        """Purge any duplicate/orphan supervisor or daemon processes, then
        launch a fresh daemon in `self.child_mode` and confirm it came up.

        Returns:
            bool: True if the daemon was confirmed running after launch.
        """
        _purge_extra_supervisor_processes(keep_pid=os.getpid())
        lingering = _purge_all_daemon_processes(
            grace_timeout=DUPLICATE_STOP_TIMEOUT_SECONDS
        )
        if lingering:
            _log(
                f"[Purge] Cleaned up lingering daemon process(es) before "
                f"launch: {lingering}."
            )

        _log(f"Launching daemon in '{self.child_mode}' mode.")
        if self.child_mode == "start":
            # Ensure a stale pidfile from a previous crash/SIGKILL does not
            # block daemonizer.Daemon.start() from starting.
            existing_pid = _read_pid_file(DAEMON_PID_FILE)
            if existing_pid is not None and not _pid_is_alive(existing_pid):
                _log(
                    f"Removing stale daemon pidfile {DAEMON_PID_FILE} "
                    f"(dead pid {existing_pid}) before launch."
                )
                try:
                    os.remove(DAEMON_PID_FILE)
                except OSError:
                    pass

        # Marked as a supervisor launch: the daemon then skips its own
        # "Executing action" Slack message (see daemon_actions.py).
        cmd = daemon_actions.daemon_command(DAEMON_SCRIPT, self.child_mode)

        self._last_launch_attempt_time = time.time()
        if self.child_mode == "start":
            # The launcher's own output (anything printed before the
            # daemon detaches: import errors, usage, tracebacks while
            # building the engine) goes to DAEMON_LAUNCH_LOG instead of
            # /dev/null, so a daemon that never comes up says why.
            launch_log = self._open_launch_log(cmd)
            try:
                subprocess.Popen(
                    cmd, stdout=launch_log or subprocess.DEVNULL,
                    stderr=subprocess.STDOUT if launch_log
                    else subprocess.DEVNULL,
                ).wait(timeout=DAEMON_START_CONFIRM_TIMEOUT_SECONDS)
            finally:
                if launch_log:
                    launch_log.close()
            self._daemon_proc = None
            started = self._confirm_daemon_started()
            self._after_launch(started)
            return started
        else:
            # foreground mode never detaches - it stays alive as our own
            # child for as long as the daemon runs.
            self._daemon_proc = subprocess.Popen(cmd)
            time.sleep(2)
            if self._daemon_proc.poll() is not None:
                _log(
                    "Daemon exited immediately after launch in "
                    f"foreground mode (code {self._daemon_proc.returncode})."
                )
                self._tracked_daemon_pid = None
                self._after_launch(False)
                return False
            self._tracked_daemon_pid = self._daemon_proc.pid
            self._last_launch_time = time.time()
            self._lagging_plugins_alerted.clear()
            self._after_launch(True)
            return True

    def _open_launch_log(self, cmd: list):
        """Open DAEMON_LAUNCH_LOG for one launch, noting where it starts.

        Truncated once it passes LAUNCH_LOG_MAX_BYTES. Returns None
        (launch output discarded, as before) if it can't be opened.
        """
        try:
            mode = "a"
            if (os.path.exists(DAEMON_LAUNCH_LOG) and
                    os.path.getsize(DAEMON_LAUNCH_LOG) > LAUNCH_LOG_MAX_BYTES):
                mode = "w"
            handle = open(DAEMON_LAUNCH_LOG, mode)
            handle.write(f"\n[{time.strftime('%Y-%m-%d %H:%M:%S')}] "
                         f"Launching: {' '.join(cmd)}\n")
            handle.flush()
            self._launch_log_offset = handle.tell()
            return handle
        except OSError as exc:
            _log(f"Could not open {DAEMON_LAUNCH_LOG}: {exc}")
            self._launch_log_offset = None
            return None

    def _launch_output(self, max_lines: int = 15) -> list:
        """Lines the last `start` launcher printed (see _open_launch_log).

        The daemon's own "Boxel adding ..." banner lines are dropped.
        """
        if self._launch_log_offset is None or \
                not os.path.isfile(DAEMON_LAUNCH_LOG):
            return []
        try:
            with open(DAEMON_LAUNCH_LOG, "rb") as handle:
                handle.seek(self._launch_log_offset)
                text = handle.read(65536).decode("utf-8", errors="replace")
        except OSError:
            return []
        lines = [ln.rstrip() for ln in text.splitlines()
                 if ln.strip() and not ln.startswith("Boxel adding")]
        return [ln[:300] for ln in lines[-max_lines:]]

    def _launch_output_block(self) -> str:
        """Launch output as a reply section ("" when there is none)."""
        if self.child_mode != "start":
            return "\n     _Launch output: see the supervisor's terminal_"
        lines = self._launch_output()
        if not lines:
            return ("\n     _The launcher printed nothing (see "
                    f"`{DAEMON_LAUNCH_LOG}`)._")
        return ("\n     *Launch output* (`" + DAEMON_LAUNCH_LOG + "`):\n"
                + _code_block(lines))

    def _after_launch(self, started: bool) -> None:
        """Bookkeeping after every launch attempt.

        Lag tracking restarts from zero with the new process, so any
        lag alert still open is closed (edited) instead of being left
        waiting for a "recovered" that will never come.
        """
        self._last_launch_ok = started
        if started:
            self._failed_start_alerted = False
        self._close_lag_alerts("lag tracking reset by daemon relaunch")

    def _confirm_daemon_started(self) -> bool:
        """Poll for a live daemon pidfile after a `start` launch.

        Only meaningful in `start` mode - `foreground` mode is confirmed
        via the Popen handle directly in `_launch_child`.
        """
        deadline = time.time() + DAEMON_START_CONFIRM_TIMEOUT_SECONDS
        while time.time() < deadline:
            pid = _read_pid_file(DAEMON_PID_FILE)
            if pid is not None and _pid_is_alive(pid):
                self._tracked_daemon_pid = pid
                self._last_launch_time = time.time()
                self._lagging_plugins_alerted.clear()
                _log(f"Daemon confirmed running (pid {pid}).")
                return True
            time.sleep(0.5)
        _log(
            "Daemon did not confirm as running within "
            f"{DAEMON_START_CONFIRM_TIMEOUT_SECONDS}s of launch."
        )
        return False

    def _stop_child(self) -> bool:
        """Stop the daemon and purge any stray/duplicate daemon processes.

        Returns:
            bool: True once all daemon processes are confirmed fully stopped.
        """
        _purge_extra_supervisor_processes(keep_pid=os.getpid())
        if self.child_mode == "start":
            ok = self._stop_child_via_cli()
        else:
            ok = self._stop_child_via_process_handle()

        # Final sweep: purge any orphan/duplicate shotgunEventDaemon.py
        # processes that were not tracked in DAEMON_PID_FILE.
        stragglers = _purge_all_daemon_processes(
            grace_timeout=DUPLICATE_STOP_TIMEOUT_SECONDS
        )
        if stragglers:
            _log(
                f"[Purge] Purged stray daemon process(es) during stop: "
                f"{stragglers}."
            )
        return ok and not _list_running_daemon_pids()

    def _stop_child_via_cli(self) -> bool:
        """Stop a `start`-mode daemon via its own pidfile-based `stop`,
        escalating to SIGKILL after `DAEMON_STOP_GRACE_SECONDS` if wedged.
        """
        pid = _read_pid_file(DAEMON_PID_FILE) or self._tracked_daemon_pid
        if pid is None or not _pid_is_alive(pid):
            if os.path.exists(DAEMON_PID_FILE):
                try:
                    os.remove(DAEMON_PID_FILE)
                except OSError:
                    pass
            self._tracked_daemon_pid = None
            _log("No live tracked daemon found in pidfile.")
            return True

        _log(f"Stopping daemon (pid {pid}) via its own 'stop' command.")
        try:
            stop_helper = subprocess.Popen(
                daemon_actions.daemon_command(DAEMON_SCRIPT, "stop"),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        except OSError as exc:
            _log(f"Could not launch daemon 'stop' command: {exc}")
            return False

        waited = 0
        while _pid_is_alive(pid):
            time.sleep(DAEMON_STOP_POLL_INTERVAL_SECONDS)
            waited += DAEMON_STOP_POLL_INTERVAL_SECONDS
            if waited % DAEMON_STOP_LOG_INTERVAL_SECONDS == 0:
                _log(
                    f"Still waiting for daemon (pid {pid}) to stop "
                    f"({waited}s elapsed)..."
                )
            if waited >= DAEMON_STOP_GRACE_SECONDS and _pid_is_alive(pid):
                _log(
                    f"[Purge] Daemon (pid {pid}) did not exit after "
                    f"{DAEMON_STOP_GRACE_SECONDS}s; escalating to SIGKILL."
                )
                try:
                    os.kill(pid, signal.SIGKILL)
                except OSError:
                    pass
                kill_deadline = time.time() + 10
                while time.time() < kill_deadline and _pid_is_alive(pid):
                    time.sleep(0.5)
                break

        try:
            stop_helper.wait(timeout=5)
        except subprocess.TimeoutExpired:
            _log(
                f"Note: the 'stop' helper process (pid {stop_helper.pid}) "
                f"hasn't exited yet even though the daemon itself has - "
                f"harmless, it will be reaped eventually."
            )

        self._tracked_daemon_pid = None
        if os.path.exists(DAEMON_PID_FILE):
            _log(
                f"Warning: daemon pidfile still present even though pid "
                f"{pid} has exited. Removing stale pidfile."
            )
            try:
                os.remove(DAEMON_PID_FILE)
            except OSError:
                pass
        else:
            _log(f"Daemon stop confirmed (pid {pid} exited, pidfile gone).")
        return not _pid_is_alive(pid)

    def _stop_child_via_process_handle(self) -> bool:
        """Stop a `foreground`-mode daemon directly - it has no pidfile."""
        if self._daemon_proc is None or self._daemon_proc.poll() is not None:
            self._daemon_proc = None
            self._tracked_daemon_pid = None
            return True

        _log("Stopping foreground daemon (SIGTERM to tracked process).")
        self._daemon_proc.terminate()

        waited = 0
        while True:
            try:
                self._daemon_proc.wait(
                    timeout=FOREGROUND_STOP_POLL_INTERVAL_SECONDS
                )
                break
            except subprocess.TimeoutExpired:
                waited += FOREGROUND_STOP_POLL_INTERVAL_SECONDS
                if waited % FOREGROUND_STOP_LOG_INTERVAL_SECONDS == 0:
                    _log(
                        "Still waiting for foreground daemon (pid "
                        f"{self._daemon_proc.pid}) to stop ({waited}s "
                        "elapsed)..."
                    )
                if waited >= DAEMON_STOP_GRACE_SECONDS:
                    _log(
                        f"[Purge] Foreground daemon (pid "
                        f"{self._daemon_proc.pid}) did not exit after "
                        f"{DAEMON_STOP_GRACE_SECONDS}s; sending SIGKILL."
                    )
                    self._daemon_proc.kill()
                    self._daemon_proc.wait(timeout=10)
                    break

        _log(f"Foreground daemon (pid {self._daemon_proc.pid}) stop confirmed.")
        self._daemon_proc = None
        self._tracked_daemon_pid = None
        return True

    def _reload_child(self) -> None:
        """Stop and relaunch the daemon in its original mode."""
        with self._lifecycle_lock:
            reload_started = time.time()
            # A release may have opened its own session before sending
            # SIGHUP: adopt it so these replies land in its thread.
            self._sync_session()
            old_pid = self._tracked_daemon_pid or _read_pid_file(DAEMON_PID_FILE)
            _log(f"Reloading daemon (current pid={old_pid}).")
            if not self._stop_child():
                msg = (
                    "Reload aborted: could not confirm the daemon fully "
                    "stopped. Not launching a replacement - two daemons "
                    "running at once is worse than one running old code a "
                    "bit longer. Investigate manually, then send SIGHUP "
                    "again once the old process is confirmed gone."
                )
                _log(msg)
                self._last_incident = (time.time(), "reload aborted")
                _notify_slack_async(
                    f":x: *Reload aborted* · {_clock(time.time())}\n"
                    f"     • Could not confirm the previous daemon (pid "
                    f"`{old_pid}`) stopped, so no replacement was "
                    f"launched: the old code keeps running.\n"
                    f"     • Check `ps aux | grep shotgunEventDaemon`, "
                    f"then send SIGHUP to the supervisor again.",
                    broadcast=True, mention_owner=True,
                )
                self._refresh_parent()
                return

            started = self._launch_child()
            new_pid = self._tracked_daemon_pid
            took = daemon_health.fmt_duration(time.time() - reload_started)
            if started:
                self._session_reloads += 1
                _log(f"Reload complete (old pid={old_pid} -> new pid={new_pid}).")
                _notify_slack_async(
                    f":arrows_counterclockwise: *Daemon reloaded* (SIGHUP)"
                    f" · {_clock(time.time())} in `{took}`\n"
                    f"     • *PID:* `{old_pid}` → `{new_pid}`"
                )
            else:
                _log("Reload failed: daemon did not confirm running after start.")
                self._last_incident = (time.time(), "reload failed")
                _notify_slack_async(
                    f":rotating_light: *Reload failed* · "
                    f"{_clock(time.time())}\n"
                    f"     • Previous PID `{old_pid}` stopped, but the new "
                    f"daemon did not confirm running within "
                    f"`{DAEMON_START_CONFIRM_TIMEOUT_SECONDS}s` (the "
                    f"watchdog keeps retrying)."
                    + self._launch_output_block(),
                    broadcast=True, mention_owner=True,
                )
                # Already alerted: the watchdog's retries stay quiet
                self._failed_start_alerted = True
            self._refresh_parent()

    def _watchdog_loop(self) -> None:
        """Background watchdog thread running alongside the supervisor.

        Every WATCHDOG_CHECK_INTERVAL_SECONDS:
          1. Acquires `self._lifecycle_lock` (non-blocking) so it never
             interferes with an in-progress start, stop, or SIGHUP reload.
          2. Verifies whether the child `shotgunEventDaemon.py` is alive.
             If it died unexpectedly, logs and sends a Slack alert with the
             exit context and log tail, cleans up any stale pidfile, and
             relaunches it with crash-loop backoff.
          3. Detects any duplicate `shotgunEventDaemon.py` processes not
             matching the official PID file, terminates them, and notifies
             Slack.
        """
        _log("Watchdog thread started.")
        while not self._stopping:
            time.sleep(WATCHDOG_CHECK_INTERVAL_SECONDS)
            if self._stopping or self._restart_requested:
                continue

            if not self._lifecycle_lock.acquire(blocking=False):
                # A planned start/stop/reload is currently in progress.
                continue

            try:
                if self._stopping or self._restart_requested:
                    continue
                self._watchdog_check_once()
            except Exception as exc:
                _log(f"Watchdog check error: {exc}")
            finally:
                self._lifecycle_lock.release()

            # Only edits Slack when the status text actually changed
            # (e.g. a crash loop window expiring).
            try:
                self._refresh_parent()
            except Exception as exc:
                _log(f"Session parent refresh error: {exc}")

    def _watchdog_check_once(self) -> None:
        """Perform a single watchdog check under `self._lifecycle_lock`."""
        site_name, hostname, _ = _resolve_site_and_host()

        if self.child_mode == "foreground":
            alive = (
                self._daemon_proc is not None
                and self._daemon_proc.poll() is None
            )
            if alive:
                self._check_daemon_progress(
                    self._tracked_daemon_pid, site_name, hostname
                )
                return
            dead_pid = self._tracked_daemon_pid
            cause = (
                f"foreground process exited "
                f"(code={getattr(self._daemon_proc, 'returncode', '?')})"
            )
        else:
            pidfile_pid = _read_pid_file(DAEMON_PID_FILE)
            running_pids = _list_running_daemon_pids()

            # Check for duplicate daemon processes first
            if len(running_pids) > 1:
                keep_pid = (
                    pidfile_pid
                    if pidfile_pid in running_pids
                    else (
                        self._tracked_daemon_pid
                        if self._tracked_daemon_pid in running_pids
                        else running_pids[0]
                    )
                )
                extra_pids = [p for p in running_pids if p != keep_pid]
                _log(
                    f"[Watchdog] Multiple daemon processes detected: "
                    f"{running_pids}. Keeping pid={keep_pid}, "
                    f"terminating extra={extra_pids}."
                )
                terminated = []
                for extra_pid in extra_pids:
                    try:
                        os.kill(extra_pid, signal.SIGTERM)
                        deadline = time.time() + DUPLICATE_STOP_TIMEOUT_SECONDS
                        while (
                            time.time() < deadline and _pid_is_alive(extra_pid)
                        ):
                            time.sleep(1)
                        if _pid_is_alive(extra_pid):
                            _log(
                                f"[Watchdog] Extra daemon pid={extra_pid} did "
                                f"not exit after SIGTERM; sending SIGKILL."
                            )
                            os.kill(extra_pid, signal.SIGKILL)
                        terminated.append(extra_pid)
                    except OSError as exc:
                        _log(
                            f"[Watchdog] Error stopping extra daemon "
                            f"{extra_pid}: {exc}"
                        )

                if _read_pid_file(DAEMON_PID_FILE) != keep_pid:
                    _write_pid_file(DAEMON_PID_FILE, keep_pid)
                self._tracked_daemon_pid = keep_pid

                _notify_slack_async(
                    f":warning: *Duplicate daemon terminated* · "
                    f"{_clock(time.time())}\n"
                    f"     • *Kept PID (in pidfile):* `{keep_pid}`\n"
                    f"     • *Terminated duplicate PID(s):* `{terminated}`"
                )
                return

            # If exactly 1 daemon is running, ensure pidfile & tracked_pid match
            if len(running_pids) == 1:
                live_pid = running_pids[0]
                if pidfile_pid != live_pid:
                    _log(
                        f"[Watchdog] Repairing daemon pidfile {DAEMON_PID_FILE} "
                        f"(was {pidfile_pid}, writing live pid {live_pid})."
                    )
                    _write_pid_file(DAEMON_PID_FILE, live_pid)
                self._tracked_daemon_pid = live_pid
                self._check_daemon_progress(live_pid, site_name, hostname)
                return

            # Check if pidfile_pid or tracked_daemon_pid is alive even if `ps`
            # was unavailable
            if pidfile_pid is not None and _pid_is_alive(pidfile_pid):
                self._tracked_daemon_pid = pidfile_pid
                self._check_daemon_progress(pidfile_pid, site_name, hostname)
                return
            if (
                self._tracked_daemon_pid is not None
                and _pid_is_alive(self._tracked_daemon_pid)
            ):
                if pidfile_pid != self._tracked_daemon_pid:
                    _write_pid_file(DAEMON_PID_FILE, self._tracked_daemon_pid)
                self._check_daemon_progress(
                    self._tracked_daemon_pid, site_name, hostname
                )
                return

            # 0 daemon processes are alive!
            dead_pid = self._tracked_daemon_pid or pidfile_pid
            if pidfile_pid is not None:
                cause = (
                    f"Abrupt exit / crash / SIGKILL "
                    f"(stale pidfile left with pid={pidfile_pid})"
                )
            else:
                cause = (
                    "Process stopped and pidfile removed "
                    "(manual 'stop' or SIGTERM outside supervisor)"
                )

        # Record crash timestamp & compute backoff
        now = time.time()
        self._crash_timestamps = [
            t for t in self._crash_timestamps if (now - t) < CRASH_WINDOW_SECONDS
        ]
        self._crash_timestamps.append(now)
        in_window = len(self._crash_timestamps)

        if not self._last_launch_ok:
            # The last launch never confirmed: nothing crashed, the
            # daemon isn't coming up at all.
            self._retry_failed_start(in_window)
            return
        if in_window == 1:
            self._crash_loop_alerted = False
        self._session_crashes += 1
        crash_no = self._session_crashes
        backoff_idx = min(
            in_window - 1, len(CRASH_BACKOFF_SCHEDULE_SECONDS) - 1
        )
        backoff_sec = CRASH_BACKOFF_SCHEDULE_SECONDS[backoff_idx]

        _log(
            f"[Watchdog] Daemon (pid={dead_pid}) is NOT running! "
            f"Cause: {cause}. Crash #{crash_no} this session, "
            f"{in_window} in the last {CRASH_WINDOW_SECONDS}s "
            f"(backoff={backoff_sec}s)."
        )
        # Gathered before relaunching: the new daemon would overwrite
        # the log tail and the eventIdFile backlogs.
        report = self._build_crash_report(dead_pid, now)
        kernel_detail = (report.get("kernel") or {}).get("detail")
        _log(f"[Watchdog] Post-mortem: {kernel_detail or cause}")
        self._last_incident = (now, self._short_cause(report, cause))

        if backoff_sec > 0:
            time.sleep(backoff_sec)
            if self._stopping:
                return

        restarted = self._launch_child()
        new_pid = self._tracked_daemon_pid
        if restarted:
            recovery_line = (
                f":white_check_mark: relaunched as `pid={new_pid}`"
                + (f" after `{backoff_sec}s` backoff" if backoff_sec else "")
            )
        else:
            recovery_line = (
                ":x: relaunch failed: the daemon did not confirm running "
                "(the watchdog keeps retrying)"
            )

        loop_alert = (in_window >= CRASH_LOOP_ALERT_COUNT
                      and not self._crash_loop_alerted)
        if loop_alert:
            self._crash_loop_alerted = True
        critical = loop_alert or not restarted

        _notify_slack_async(
            _format_crash_message(
                crash_no, in_window, dead_pid, cause, report,
                recovery_line, now),
            broadcast=critical,
            mention_owner=critical,
        )
        self._refresh_parent()

    def _retry_failed_start(self, in_window: int) -> None:
        """Relaunch after a launch that never confirmed, and report it.

        Reported as a failed start (not a crash) with the launcher's
        own output. Only the first failure of a streak is broadcast
        with the owners mentioned; retries stay in the thread until a
        launch succeeds.
        """
        failed_output = self._launch_output_block()
        failed_at = self._last_launch_attempt_time
        self._session_failed_starts += 1
        attempt = self._session_failed_starts
        backoff_idx = min(in_window - 1, len(CRASH_BACKOFF_SCHEDULE_SECONDS) - 1)
        backoff_sec = CRASH_BACKOFF_SCHEDULE_SECONDS[backoff_idx]
        _log(f"[Watchdog] Daemon failed to start (attempt #{attempt}); "
             f"retrying after {backoff_sec}s.")
        self._last_incident = (failed_at, "failed to start")

        if backoff_sec > 0:
            time.sleep(backoff_sec)
            if self._stopping:
                return
        restarted = self._launch_child()
        if restarted:
            recovery = (f":white_check_mark: the retry came up as "
                        f"`pid={self._tracked_daemon_pid}`")
        else:
            recovery = (":x: the retry did not confirm either (the "
                        "watchdog keeps retrying)")
        critical = not self._failed_start_alerted
        self._failed_start_alerted = True
        _notify_slack_async(
            f":no_entry: *Daemon failed to start* · {_clock(failed_at)} — "
            f"attempt #{attempt} this session\n"
            f"     • Launched in `{self.child_mode}` mode, not running "
            f"`{DAEMON_START_CONFIRM_TIMEOUT_SECONDS}s` later\n"
            f"     • *Retry:* {recovery}"
            + (f" (after `{backoff_sec}s` backoff)" if backoff_sec else "")
            + failed_output,
            broadcast=critical, mention_owner=critical,
        )
        self._refresh_parent()

    def _build_crash_report(self, dead_pid, detected_at: float) -> dict:
        """Collect the post-mortem of a daemon that just died.

        Args:
            dead_pid: PID of the dead daemon (may be None).
            detected_at: When the watchdog noticed (epoch).

        Returns:
            dict: lived, silence, summary (resource samples), kernel
            (analyze_kernel_log), kernel_source, log
            (summarize_log_tail), backlogs, top_processes.
        """
        report = {"lived": detected_at - self._last_launch_time}
        last = self._sampler.last(dead_pid) if dead_pid else None
        report["summary"] = (
            self._sampler.summary(dead_pid) if dead_pid else None)
        children = (last["process"].get("children") if last else []) or []
        # Threads come and go: keep every one seen while alive.
        tids = set()
        for sample in (self._sampler.samples_for(dead_pid)
                       if dead_pid else []):
            tids.update(sample["process"].get("tids") or [])
        window_start = last["time"] if last else self._last_launch_time

        source, kernel_text = daemon_health.read_kernel_log(
            since=self._last_launch_time - 5)
        report["kernel_source"] = source
        report["kernel"] = daemon_health.analyze_kernel_log(
            kernel_text, dead_pid, children,
            pid_filter_only=(source == "dmesg"),
            thread_id_list=sorted(tids),
            window=(window_start, detected_at))
        report["fault"] = daemon_health.read_fault_dump(
            daemon_health.FAULT_LOG, dead_pid)
        report["stderr"] = daemon_health.read_stderr_tail(
            daemon_health.STDERR_LOG, dead_pid)

        log = daemon_health.summarize_log_tail(
            daemon_health.read_log_tail(DAEMON_LOG_FILE),
            since=self._last_launch_time - 2)
        report["log"] = log
        report["silence"] = (
            detected_at - log["last_time"] if log["last_time"] else None)

        plugins = daemon_health.read_event_id_state(self._event_id_file)
        report["backlogs"] = sorted(
            ((name, info["backlog"]) for name, info in plugins.items()
             if info["backlog"]),
            key=lambda item: item[1], reverse=True)[:3]
        report["top_processes"] = daemon_health.top_memory_processes(3)
        return report

    @staticmethod
    def _short_cause(report: dict, cause: str) -> str:
        """Few-word cause for the parent message."""
        verdict = (report.get("kernel") or {}).get("verdict")
        return {
            "oom_daemon": "OOM",
            "oom_child": "OOM (worker)",
            "oom_other": "OOM elsewhere",
            "segfault": "segfault",
            "segfault_likely": "segfault",
        }.get(verdict, "abrupt exit" if "Abrupt" in cause else "stopped")

    def _check_daemon_progress(
        self, live_pid: int, site_name: str, hostname: str
    ) -> None:
        """Validate that a live daemon process is actually advancing its main
        loop (`eventIdFile` mtime) and check for plugin cursor lag.
        """
        self._sample_health(live_pid)

        event_id_file = self._event_id_file
        if not event_id_file or not os.path.isfile(event_id_file):
            return

        now = time.time()
        try:
            mtime = os.path.getmtime(event_id_file)
        except OSError:
            return

        age_sec = max(0.0, now - mtime)
        uptime_since_launch = now - self._last_launch_time

        # 1. Hung/frozen main loop check:
        # shotgunEventDaemon.py saves eventIdFile on every _mainLoop pass (~5s),
        # even when 0 events are returned. If the file hasn't been touched for
        # STUCK_EVENT_ID_FILE_SECONDS while the daemon has been up at least that
        # long, the main loop is wedged.
        if (
            age_sec > STUCK_EVENT_ID_FILE_SECONDS
            and uptime_since_launch > STUCK_EVENT_ID_FILE_SECONDS
        ):
            self._recover_hung_daemon(live_pid, age_sec, site_name, hostname)
            return

        # 2. Periodic plugin cursor lag check (every
        # PLUGIN_LAG_CHECK_INTERVAL_SECONDS), skipped while a fresh
        # daemon is still catching up.
        if uptime_since_launch < LAG_GRACE_AFTER_LAUNCH_SECONDS:
            return
        if (now - self._last_lag_check_time) >= PLUGIN_LAG_CHECK_INTERVAL_SECONDS:
            self._last_lag_check_time = now
            self._check_plugin_cursor_lag(live_pid, site_name, hostname)

    def _sample_health(self, live_pid: int) -> None:
        """Sample the live daemon for a possible post-mortem.

        Every watchdog check (5s) records memory/threads/files of the
        daemon and its workers plus host memory; every
        HEAD_SAMPLE_EVERY_N_CHECKS it also reads the processed-event
        head from eventIdFile (throughput), and every
        HEALTH_LOG_INTERVAL_SECONDS it writes a [Health] line to the
        supervisor log.
        """
        if not live_pid:
            return
        self._checks_done += 1
        if self._checks_done % HEAD_SAMPLE_EVERY_N_CHECKS == 1:
            plugins = daemon_health.read_event_id_state(self._event_id_file)
            self._last_head_event_id = daemon_health.head_event_id(plugins)
        sample = self._sampler.sample(
            live_pid, head_event_id=self._last_head_event_id)
        now = time.time()
        if sample and (now - self._last_health_log_time
                       >= HEALTH_LOG_INTERVAL_SECONDS):
            self._last_health_log_time = now
            _log(f"[Health] {daemon_health.format_health_line(sample)}")

    def _recover_hung_daemon(
        self, hung_pid: int, age_sec: float, site_name: str, hostname: str
    ) -> None:
        """Terminate a hung daemon whose `eventIdFile` has not updated in
        `age_sec` seconds, relaunch it, and alert `#log-pipe-triggers`.
        """
        age_min = age_sec / 60.0
        log = daemon_health.summarize_log_tail(
            daemon_health.read_log_tail(DAEMON_LOG_FILE),
            since=self._last_launch_time - 2)
        last_sample = self._sampler.last(hung_pid)
        _log(
            f"[Watchdog] Hung daemon main loop detected (pid={hung_pid}): "
            f"{self._event_id_file} has not been updated for {age_min:.1f}m "
            f"({int(age_sec)}s). Restarting daemon."
        )

        # Attempt graceful SIGTERM first with a bounded timeout; escalate to
        # SIGKILL if the hung daemon does not exit within the timeout.
        killed_with = "SIGTERM"
        if self.child_mode == "foreground" and self._daemon_proc is not None:
            self._daemon_proc.terminate()
            try:
                self._daemon_proc.wait(timeout=HUNG_DAEMON_STOP_TIMEOUT_SECONDS)
            except subprocess.TimeoutExpired:
                killed_with = "SIGKILL"
                self._daemon_proc.kill()
                self._daemon_proc.wait(timeout=10)
            self._daemon_proc = None
        else:
            try:
                os.kill(hung_pid, signal.SIGTERM)
                deadline = time.time() + HUNG_DAEMON_STOP_TIMEOUT_SECONDS
                while time.time() < deadline and _pid_is_alive(hung_pid):
                    time.sleep(1)
                if _pid_is_alive(hung_pid):
                    killed_with = "SIGKILL"
                    _log(
                        f"[Watchdog] Hung daemon pid={hung_pid} did not exit "
                        f"after {HUNG_DAEMON_STOP_TIMEOUT_SECONDS}s; sending SIGKILL."
                    )
                    os.kill(hung_pid, signal.SIGKILL)
                    deadline_kill = time.time() + 10
                    while time.time() < deadline_kill and _pid_is_alive(hung_pid):
                        time.sleep(0.5)
            except OSError as exc:
                _log(f"[Watchdog] Error stopping hung daemon {hung_pid}: {exc}")

        if os.path.exists(DAEMON_PID_FILE):
            try:
                os.remove(DAEMON_PID_FILE)
            except OSError:
                pass
        self._tracked_daemon_pid = None

        restarted = self._launch_child()
        new_pid = self._tracked_daemon_pid
        self._session_crashes += 1
        self._last_incident = (time.time(), "hung main loop")
        if restarted:
            recovery_str = (
                f":white_check_mark: stopped the hung process "
                f"(`{killed_with}`) and relaunched as `pid={new_pid}`"
            )
            icon = ":snowflake:"
        else:
            recovery_str = (
                f":x: stopped the hung process (`{killed_with}`), but the "
                f"new daemon did not confirm running"
            )
            icon = ":sos:"

        lines = [
            f"{icon} *Hung daemon main loop* · {_clock(time.time())}",
            f"     • *Hung PID:* `{hung_pid}` · `eventIdFile` not updated "
            f"for `{age_min:.1f} min` (threshold "
            f"`{STUCK_EVENT_ID_FILE_SECONDS}s`)",
        ]
        if last_sample:
            lines.append(
                "     • *Last sample:* "
                f"`{daemon_health.format_health_line(last_sample)}`")
        lines.append(f"     • *Recovery:* {recovery_str}")
        problem_lines = log.get("problem_lines") or log.get("last_lines")
        if problem_lines:
            lines.append("     *Last daemon log lines:*\n"
                         + _code_block(problem_lines))
        # A hung loop stops all triggers silently: always broadcast.
        _notify_slack_async("\n".join(lines), broadcast=True,
                            mention_owner=True)
        self._refresh_parent()

    def _check_plugin_cursor_lag(
        self, live_pid: int, site_name: str, hostname: str
    ) -> None:
        """Inspect the on-disk `eventIdFile` for plugins whose cursor has
        fallen significantly behind the collection's max cursor, alerting
        Slack with hysteresis so notifications do not spam.
        """
        try:
            with open(self._event_id_file, "rb") as fh:
                data = pickle.load(fh)
        except Exception:
            return

        if not isinstance(data, dict):
            return

        newly_lagging = []
        recovered = []

        for col_path, plugin_states in data.items():
            if not isinstance(plugin_states, dict) or not plugin_states:
                continue

            # Only check plugins whose .py file currently exists on disk
            disk_plugins = None
            if os.path.isdir(col_path):
                try:
                    disk_plugins = {
                        os.path.splitext(fn)[0]
                        for fn in os.listdir(col_path)
                        if fn.endswith(".py") and not fn.startswith(".")
                    }
                except OSError:
                    disk_plugins = None

            cursors = {}
            backlogs = {}
            for pname, state in plugin_states.items():
                if disk_plugins is not None and pname not in disk_plugins:
                    continue
                last_id = None
                backlog = {}
                if isinstance(state, tuple) and len(state) == 2:
                    last_id, backlog = state
                elif isinstance(state, int):
                    last_id = state
                if isinstance(last_id, int):
                    cursors[pname] = last_id
                    backlogs[pname] = (
                        len(backlog) if isinstance(backlog, dict) else 0
                    )

            if not cursors:
                continue

            max_id = max(cursors.values())
            for pname, lid in cursors.items():
                lag = max_id - lid
                if (
                    lag >= PLUGIN_LAG_WARN_THRESHOLD
                    and pname not in self._lagging_plugins_alerted
                ):
                    self._lagging_plugins_alerted.add(pname)
                    newly_lagging.append((pname, lid, max_id, lag, backlogs[pname]))
                elif (
                    lag <= PLUGIN_LAG_CLEAR_THRESHOLD
                    and pname in self._lagging_plugins_alerted
                ):
                    self._lagging_plugins_alerted.discard(pname)
                    recovered.append((pname, lid, max_id, lag))

        if newly_lagging:
            newly_lagging.sort(key=lambda r: r[3], reverse=True)
            _log(
                f"[Watchdog] Plugin cursor lag detected on {site_name}: "
                f"{[(r[0], r[3]) for r in newly_lagging]}"
            )
            self._open_lag_alert(live_pid, newly_lagging)

        if recovered:
            _log(
                f"[Watchdog] Plugin cursor lag recovered on {site_name}: "
                f"{[r[0] for r in recovered]}"
            )
            self._mark_lag_recovered(recovered)

        if newly_lagging or recovered:
            self._refresh_parent()

    # ----------------------------------------------------------------
    # Lag alerts: one reply per detection, edited as plugins recover
    # ----------------------------------------------------------------
    def _open_lag_alert(self, live_pid: int, lagging: list) -> None:
        """Post one lag reply for these plugins, kept for later edits.

        Args:
            live_pid: The daemon pid.
            lagging: (name, cursor, head, lag, backlog) tuples.
        """
        alert = {
            "ts": None,
            "opened_at": time.time(),
            "pid": live_pid,
            "lagging": {
                name: (f"`{name}`: behind by `{lag}` events (cursor "
                       f"`{lid}` vs head `{head}`, backlog `{bk}`)")
                for name, lid, head, lag, bk in lagging[:10]
            },
            "recovered": {},
            "closed_note": None,
            "dirty": False,
        }
        with self._lag_lock:
            for name in alert["lagging"]:
                self._lag_alerts[name] = alert

        def _keep_ts(response):
            with self._lag_lock:
                alert["ts"] = response.get("ts")
                dirty = alert["dirty"]
            if dirty:
                self._edit_lag_alert(alert)

        _notify_slack_async(self._render_lag_alert(alert),
                            on_posted=_keep_ts)

    def _mark_lag_recovered(self, recovered: list) -> None:
        """Edit the lag replies whose plugins caught up.

        Args:
            recovered: (name, cursor, head, lag) tuples.
        """
        touched = []
        with self._lag_lock:
            for name, lid, _head, lag in recovered:
                alert = self._lag_alerts.pop(name, None)
                if alert is None:
                    continue
                alert["recovered"][name] = (
                    f"`{name}`: caught up at {_clock(time.time())} "
                    f"(cursor `{lid}`, `{lag}` behind head)")
                if alert not in touched:
                    touched.append(alert)
        for alert in touched:
            self._edit_lag_alert(alert)

    def _close_lag_alerts(self, note: str) -> None:
        """Close every open lag reply with a note (e.g. on relaunch)."""
        with self._lag_lock:
            alerts = []
            for alert in self._lag_alerts.values():
                if alert not in alerts:
                    alerts.append(alert)
            self._lag_alerts.clear()
        for alert in alerts:
            alert["closed_note"] = note
            self._edit_lag_alert(alert)

    def _edit_lag_alert(self, alert: dict) -> None:
        """Edit a lag reply, or flag it for when its `ts` arrives."""
        with self._lag_lock:
            ts = alert["ts"]
            if ts is None:
                alert["dirty"] = True
                return
            alert["dirty"] = False
        _edit_slack_message_async(ts, self._render_lag_alert(alert))

    @staticmethod
    def _render_lag_alert(alert: dict) -> str:
        """Text of a lag reply in its current state."""
        pending = [name for name in alert["lagging"]
                   if name not in alert["recovered"]]
        opened = _clock(alert["opened_at"])
        if not pending:
            took = daemon_health.fmt_duration(
                time.time() - alert["opened_at"])
            header = (f":hourglass_flowing_sand: → :white_check_mark: "
                      f"*Plugin cursor lag recovered* · detected {opened},"
                      f" all caught up after `{took}`")
        elif alert["closed_note"]:
            header = (f":hourglass_flowing_sand: *Plugin cursor lag* · "
                      f"detected {opened} — _{alert['closed_note']}_")
        else:
            header = (f":hourglass_flowing_sand: *Plugin cursor lag* · "
                      f"{opened} (daemon pid `{alert['pid']}`)")
        lines = [header]
        for name, text in alert["lagging"].items():
            if name in alert["recovered"]:
                lines.append(f"     • :white_check_mark: "
                             f"{alert['recovered'][name]}")
            else:
                lines.append(f"     • {text}")
        return "\n".join(lines)

    def _run(self) -> None:
        """Launch the daemon, start the watchdog thread, wait for reload/stop
        signals, then clean up.
        """
        signal.signal(signal.SIGHUP, self._handle_reload)

        with self._lifecycle_lock:
            started = self._launch_child()

        self._open_session()
        if started:
            # PIDs live in the parent; this reply only marks the start
            # in the thread's timeline.
            _notify_slack_async(
                f":rocket: *Supervisor started* · {_clock(time.time())} "
                f"(mode `{self.child_mode}`)"
            )
        else:
            # The watchdog's first "failed to start" reply (with the
            # launch output) is the alert; this one only marks the start.
            _notify_slack_async(
                f":rocket: *Supervisor started* · {_clock(time.time())} "
                f"(mode `{self.child_mode}`) — the daemon did not confirm, "
                f"the watchdog retries it"
            )

        watchdog_thread = threading.Thread(
            target=self._watchdog_loop,
            name="SupervisorWatchdog",
            daemon=True,
        )
        watchdog_thread.start()

        try:
            while not self._stopping:
                if self._restart_requested:
                    self._restart_requested = False
                    self._reload_child()
                time.sleep(1)
        except KeyboardInterrupt:
            # foreground mode: Ctrl+C is a stop like any other, so the
            # daemon is stopped and the Slack session closed cleanly.
            _log("Interrupted (Ctrl+C): stopping.")
            self._stopping = True

        with self._lifecycle_lock:
            self._ensure_child_stopped()

        self._close_session()

    # ----------------------------------------------------------------
    # Slack session (parent message = live status, replies = events)
    # ----------------------------------------------------------------
    def _open_session(self) -> None:
        """Open this run's Slack session (blocking, best effort).

        Without slack_session, or if Slack is down, every message is
        simply posted flat to the channel.
        """
        self._session_started_at = time.time()
        session_mod = _slack_session_module()
        if session_mod is None:
            return
        try:
            session = session_mod.SlackSession.open(
                self._parent_text(),
                kind="supervisor",
                channel_id=LOG_PIPE_TRIGGERS_CHANNEL_ID,
                data={"supervisor_pid": os.getpid()},
                close_previous_text=SESSION_SUPERSEDED_TEXT,
            )
        except Exception as exc:
            _log(f"Could not open the Slack session: {exc}")
            return
        if session is not None:
            self._session_ts = session.parent_ts
            self._parent_text_sent = self._parent_text()
            _log(f"Slack session opened (thread ts {session.parent_ts}).")

    def _sync_session(self):
        """Adopt a newer session opened by another process.

        The autopull trigger opens a "release" session before sending
        SIGHUP; from then on this run's counters and parent edits
        belong to that session.

        Returns:
            The current SlackSession, or None.
        """
        session_mod = _slack_session_module()
        if session_mod is None:
            return None
        try:
            session = session_mod.current_session()
        except Exception as exc:
            _log(f"Could not read the Slack session: {exc}")
            return None
        if session is None:
            return None
        if session.parent_ts != self._session_ts:
            _log(f"Adopting Slack session {session.parent_ts} "
                 f"({session.kind}).")
            self._session_ts = session.parent_ts
            self._session_started_at = session.opened_at or time.time()
            self._session_crashes = 0
            self._session_failed_starts = 0
            self._session_reloads = 0
            self._last_incident = None
            self._parent_text_sent = None
        self._session_title = session.data.get("title")
        return session

    def _status(self) -> str:
        """Current status key for the parent message."""
        if self._stopped:
            return "stopped"
        if not self._last_launch_ok:
            return "down"
        now = time.time()
        recent = [t for t in self._crash_timestamps
                  if now - t < CRASH_WINDOW_SECONDS]
        if len(recent) >= CRASH_LOOP_ALERT_COUNT:
            return "crash_loop"
        if self._lagging_plugins_alerted:
            return "degraded"
        if not self._tracked_daemon_pid:
            return "starting"
        return "running"

    def _parent_text(self) -> str:
        """Text of the session parent message for the current state."""
        site_name, hostname, _ = _resolve_site_and_host()
        icon, label = STATUS_DISPLAY[self._status()]
        lines = [f"{icon} *{site_name}* · `{hostname}` — {label}"]
        if self._session_title:
            lines.append(f"     _{self._session_title}_")
        since = time.strftime("%m-%d %H:%M",
                              time.localtime(self._session_started_at))
        lines.append(
            f"     • *Since:* {since} · *Daemon PID:* "
            f"`{self._tracked_daemon_pid}` · *Supervisor PID:* "
            f"`{os.getpid()}`")
        restarts = f"     • *Crash restarts:* {self._session_crashes}"
        if self._last_incident:
            when, what = self._last_incident
            restarts += f" (last {_clock(when)}: {what})"
        if self._session_failed_starts:
            restarts += f" · *Failed starts:* {self._session_failed_starts}"
        restarts += f" · *Reloads:* {self._session_reloads}"
        lines.append(restarts)
        if self._lagging_plugins_alerted:
            names = sorted(self._lagging_plugins_alerted)
            shown = ", ".join(f"`{n}`" for n in names[:5])
            more = f" +{len(names) - 5}" if len(names) > 5 else ""
            lines.append(f"     • *Lagging plugins:* {shown}{more}")
        if self._stopped:
            lines.append(
                f"     • *Ended:* {time.strftime('%m-%d %H:%M')} after "
                f"`{daemon_health.fmt_duration(time.time() - self._session_started_at)}`")
        lines.append("     _Details in the thread_ :thread:")
        return "\n".join(lines)

    def _refresh_parent(self) -> None:
        """Edit the parent message if its text changed (async)."""
        if self._session_ts is None:
            return
        text = self._parent_text()
        with self._parent_lock:
            if text == self._parent_text_sent:
                return
            self._parent_text_sent = text
        _edit_slack_message_async(self._session_ts, text)

    def _close_session(self) -> None:
        """Last reply and final parent text (blocking, best effort)."""
        self._stopped = True
        site_name, hostname, _ = _resolve_site_and_host()
        duration = daemon_health.fmt_duration(
            time.time() - self._session_started_at)
        final = (
            f":octagonal_sign: *Supervisor stopped cleanly* · "
            f"*{site_name}* `{hostname}` · {_clock(time.time())}\n"
            f"     • *Session lasted:* `{duration}` · *Crash restarts:* "
            f"{self._session_crashes}"
            + (f" · *Failed starts:* {self._session_failed_starts}"
               if self._session_failed_starts else "")
            + f" · *Reloads:* {self._session_reloads}")
        session_mod = _slack_session_module()
        session = None
        if session_mod is not None and self._session_ts is not None:
            try:
                session = session_mod.current_session()
            except Exception:
                session = None
        if session is None or session.parent_ts != self._session_ts:
            _post_slack(final)
            return
        try:
            # Broadcast: after hours of other messages the session
            # parent is far up the channel, the stop must show at the
            # bottom (with its link back to the thread).
            session.close(final_text=final, parent_text=self._parent_text(),
                          broadcast=True)
        except Exception as exc:
            _log(f"Could not close the Slack session: {exc}")

    def stop(self) -> None:
        """Stop the supervisor and purge any remaining supervisor or daemon
        processes on the host.
        """
        super(SupervisorDaemon, self).stop()
        purged_daemons = _purge_all_daemon_processes(
            grace_timeout=DUPLICATE_STOP_TIMEOUT_SECONDS
        )
        purged_sups = _purge_extra_supervisor_processes(keep_pid=None)
        if os.path.exists(SUPERVISOR_PID_FILE):
            try:
                os.remove(SUPERVISOR_PID_FILE)
            except OSError:
                pass
        if purged_daemons or purged_sups:
            _log(
                f"[Purge] Post-stop cleanup removed lingering processes "
                f"(daemons={purged_daemons}, supervisors={purged_sups})."
            )

    def _ensure_child_stopped(self) -> None:
        """Stop the child daemon, but only ever do it once."""
        if self._child_stop_done:
            return
        self._child_stop_done = True
        self._stop_child()

    def _cleanup(self) -> None:
        """Flag for exit. Deliberately does nothing slow."""
        self._stopping = True


def main() -> int:
    """CLI entry point: start|stop|restart|foreground."""
    valid_actions = ("start", "stop", "restart", "foreground")
    action = sys.argv[1] if len(sys.argv) > 1 else None

    if action not in valid_actions:
        print(f"usage: {sys.argv[0]} {'|'.join(valid_actions)}")
        return 2

    child_mode = "foreground" if action == "foreground" else "start"
    supervisor = SupervisorDaemon(child_mode)
    getattr(supervisor, action)()
    return 0


if __name__ == "__main__":
    sys.exit(main())
