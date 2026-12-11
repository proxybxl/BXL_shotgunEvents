#
# Copyright (c) 2026 Boxel Studio.
#
# :Module: daemon_health.py
# :Description: Post-mortem data for supervisor.py's crash reports.
#               A dead daemon can't be inspected, so the supervisor
#               samples it while it's alive (memory, threads, open
#               files, worker subprocesses, host memory/swap/load)
#               and, when it dies, combines the last minutes of
#               samples with the kernel log (OOM killer, segfaults),
#               the error lines of the daemon log, the plugin queues
#               saved in eventIdFile, the Python stacks the daemon
#               dumps on a fatal signal (faulthandler) and the tail of
#               its stderr.
#
#               Linux only (/proc, journalctl); on other systems every
#               reader returns empty data instead of failing.
#
# :Author: Fidel Moreno Miranda <fidel.moreno@boxelstudio.com>
#

# Standard modules
import collections
import datetime
import os
import pickle
import re
import subprocess
import time
from typing import IO, Any, Deque, Dict, List, Optional, Tuple

PROC_ROOT = "/proc"

# Samples kept per daemon: WATCHDOG_CHECK_INTERVAL_SECONDS (5s) x 120
# = the last 10 minutes before a crash.
SAMPLE_HISTORY = 120

KERNEL_CMD_TIMEOUT_SECONDS = 10
MAX_KERNEL_LINES = 6
MAX_KERNEL_LINE_CHARS = 240
LOG_TAIL_BYTES = 65536

# Python stacks of every thread on a fatal signal (segfault, abort),
# written by the daemon and read by the supervisor's post-mortem.
FAULT_LOG = "/var/log/shotgunEventDaemon/daemon_faults.log"
FAULT_LOG_MAX_BYTES = 1024 * 1024
MAX_FAULT_FRAMES = 8
_FAULT_HEADER = "=== daemon pid="
# The daemon's stderr once it runs in the background (was /dev/null):
# exceptions in threads and other output that skips the logging module.
STDERR_LOG = "/var/log/shotgunEventDaemon/daemon_stderr.log"
STDERR_LOG_MAX_BYTES = 5 * 1024 * 1024
MAX_STDERR_LINES = 10
_FAULT_THREAD_RE = re.compile(r"^(Current thread|Thread) 0x[0-9a-fA-F]+")
_FAULT_NETWORK_RE = re.compile(r"ssl|socket|http|urllib|shotgun_api3")
_FAULT_STDLIB_RE = re.compile(r"/lib/python3\.\d+/(?!site-packages)")

_KILLED_RE = re.compile(r"Killed process (\d+) \(([^)]*)\)")
_OOM_TASK_RE = re.compile(r"oom-kill:.*?task=([^,]+),pid=(\d+)")
_SEGFAULT_RE = re.compile(r"([\w.\-]+)\[(\d+)\]: segfault")
_SEGFAULT_LIB_RE = re.compile(r" in ([\w.\-+]+)\[")
_KERNEL_TS_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:[+-]\d{2}:?\d{2})?)")
_KERNEL_KEYWORDS = (
    "out of memory", "oom-kill", "oom_reaper", "invoked oom-killer",
    "killed process", "segfault", "general protection")
_LOG_TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})")
_LOG_PROBLEM_MARKERS = (
    " - WARNING - ", " - ERROR - ", " - CRITICAL - ", "Traceback",
    "Error:", "Exception")


# --------------------------------------------------------------------
# Formatting
# --------------------------------------------------------------------
def fmt_kb(kb: Optional[float]) -> str:
    """Format a kB amount as MB/GB.

    Args:
        kb: Amount in kB, or None.

    Returns:
        str: E.g. ``7.8 GB``, ``512 MB`` or ``n/a``.
    """
    if kb is None:
        return "n/a"
    if kb >= 1024 * 1024:
        return f"{kb / (1024.0 * 1024.0):.1f} GB"
    return f"{kb / 1024.0:.0f} MB"


def fmt_duration(seconds: Optional[float]) -> str:
    """Format seconds as a short duration.

    Args:
        seconds: Duration in seconds, or None.

    Returns:
        str: E.g. ``2d3h``, ``1h05m``, ``4m07s``, ``12s``.
    """
    if seconds is None:
        return "n/a"
    seconds = int(max(0, seconds))
    days, rem = divmod(seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, secs = divmod(rem, 60)
    if days:
        return f"{days}d{hours}h"
    if hours:
        return f"{hours}h{minutes:02d}m"
    if minutes:
        return f"{minutes}m{secs:02d}s"
    return f"{secs}s"


# --------------------------------------------------------------------
# /proc readers
# --------------------------------------------------------------------
def parse_status_kb(text: str, key: str) -> Optional[int]:
    """Read a ``Key:   123 kB`` value from /proc status/meminfo text.

    Args:
        text: Contents of /proc/<pid>/status or /proc/meminfo.
        key: The field name, e.g. ``VmRSS``.

    Returns:
        int or None: The value in kB.
    """
    for line in text.splitlines():
        name, _, rest = line.partition(":")
        if name.strip() == key:
            parts = rest.split()
            if parts:
                try:
                    return int(parts[0])
                except ValueError:
                    return None
    return None


def _read_text(path: str) -> Optional[str]:
    try:
        with open(path, "r") as handle:
            return handle.read()
    except (OSError, UnicodeDecodeError):
        return None


def thread_ids(pid: int, proc_root: str = PROC_ROOT) -> List[int]:
    """Return the thread ids (TIDs) of ``pid``.

    The kernel names the faulting thread, not the process, in a
    segfault line, so the supervisor keeps these to match it.

    Args:
        pid: Process id.
        proc_root: /proc mount point (tests use a fake one).

    Returns:
        list: Thread ids (empty when unknown).
    """
    try:
        names = os.listdir(os.path.join(proc_root, str(pid), "task"))
    except OSError:
        return []
    return sorted(int(name) for name in names if name.isdigit())


def child_pids(pid: int, proc_root: str = PROC_ROOT) -> List[int]:
    """Return the direct child PIDs of ``pid``.

    Args:
        pid: Parent process id.
        proc_root: /proc mount point (tests use a fake one).

    Returns:
        list: Child PIDs (empty when unknown).
    """
    children = []
    task_dir = os.path.join(proc_root, str(pid), "task")
    tids = thread_ids(pid, proc_root)
    for tid in map(str, tids):
        text = _read_text(os.path.join(task_dir, tid, "children"))
        if text:
            children.extend(int(p) for p in text.split() if p.isdigit())
    return children


def read_process_stats(
    pid: int, proc_root: str = PROC_ROOT
) -> Optional[Dict[str, Any]]:
    """Snapshot one process and its direct children.

    Args:
        pid: Process id.
        proc_root: /proc mount point (tests use a fake one).

    Returns:
        dict or None: ``rss_kb``, ``hwm_kb``, ``threads``, ``tids``,
        ``fds``, ``children`` (pids) and ``children_rss_kb``; None
        when the process can't be read.
    """
    status = _read_text(os.path.join(proc_root, str(pid), "status"))
    if status is None:
        return None
    try:
        fds = len(os.listdir(os.path.join(proc_root, str(pid), "fd")))
    except OSError:
        fds = None
    children = child_pids(pid, proc_root)
    children_rss = 0
    for child in children:
        child_status = _read_text(
            os.path.join(proc_root, str(child), "status"))
        if child_status:
            children_rss += parse_status_kb(child_status, "VmRSS") or 0
    return {
        "rss_kb": parse_status_kb(status, "VmRSS"),
        "hwm_kb": parse_status_kb(status, "VmHWM"),
        "threads": parse_status_kb(status, "Threads"),
        "tids": thread_ids(pid, proc_root),
        "fds": fds,
        "children": children,
        "children_rss_kb": children_rss,
    }


def read_system_stats(proc_root: str = PROC_ROOT) -> Dict[str, Any]:
    """Snapshot host memory, swap, load and memory pressure.

    Args:
        proc_root: /proc mount point (tests use a fake one).

    Returns:
        dict: ``mem_total_kb``, ``mem_available_kb``,
        ``swap_total_kb``, ``swap_free_kb``, ``load`` (1/5/15m
        tuple) and ``psi_some_avg10`` (% of time stalled on memory);
        missing values are None.
    """
    stats = {
        "mem_total_kb": None,
        "mem_available_kb": None,
        "swap_total_kb": None,
        "swap_free_kb": None,
        "load": None,
        "psi_some_avg10": None,
    }
    meminfo = _read_text(os.path.join(proc_root, "meminfo"))
    if meminfo:
        stats["mem_total_kb"] = parse_status_kb(meminfo, "MemTotal")
        stats["mem_available_kb"] = parse_status_kb(
            meminfo, "MemAvailable")
        stats["swap_total_kb"] = parse_status_kb(meminfo, "SwapTotal")
        stats["swap_free_kb"] = parse_status_kb(meminfo, "SwapFree")
    loadavg = _read_text(os.path.join(proc_root, "loadavg"))
    if loadavg:
        try:
            stats["load"] = tuple(float(v) for v in loadavg.split()[:3])
        except ValueError:
            pass
    pressure = _read_text(os.path.join(proc_root, "pressure", "memory"))
    if pressure:
        match = re.search(r"^some avg10=([\d.]+)", pressure, re.M)
        if match:
            stats["psi_some_avg10"] = float(match.group(1))
    return stats


def mem_available_pct(system: Dict[str, Any]) -> Optional[float]:
    """Return available host memory as a percentage.

    Args:
        system: A ``read_system_stats()`` result.

    Returns:
        float or None.
    """
    total = system.get("mem_total_kb")
    avail = system.get("mem_available_kb")
    if not total or avail is None:
        return None
    return 100.0 * avail / total


def swap_used_pct(system: Dict[str, Any]) -> Optional[float]:
    """Return used swap as a percentage (None without swap).

    Args:
        system: A ``read_system_stats()`` result.

    Returns:
        float or None.
    """
    total = system.get("swap_total_kb")
    free = system.get("swap_free_kb")
    if not total or free is None:
        return None
    return 100.0 * (total - free) / total


def top_memory_processes(limit: int = 3) -> List[Tuple[int, int, str]]:
    """Return the host's biggest processes by RSS (via ``ps``).

    Shows whether something else on the server was eating the
    memory when the daemon died.

    Args:
        limit: How many processes to return.

    Returns:
        list: ``(pid, rss_kb, command)`` tuples, biggest first.
    """
    if os.name == "nt":
        return []
    try:
        result = subprocess.run(
            ["ps", "-eo", "pid,rss,comm", "--sort=-rss"],
            capture_output=True, text=True, timeout=10)
    except Exception:
        return []
    rows = []
    for line in result.stdout.splitlines()[1:]:
        parts = line.split(None, 2)
        if len(parts) < 3:
            continue
        try:
            rows.append((int(parts[0]), int(parts[1]), parts[2].strip()))
        except ValueError:
            continue
        if len(rows) >= limit:
            break
    return rows


# --------------------------------------------------------------------
# Sampler
# --------------------------------------------------------------------
class ResourceSampler(object):
    """Keeps the last minutes of samples of the daemon and host."""

    def __init__(self, history: int = SAMPLE_HISTORY,
                 proc_root: str = PROC_ROOT):
        """Create an empty sampler.

        Args:
            history: Max samples kept.
            proc_root: /proc mount point (tests use a fake one).
        """
        self._samples: Deque[Dict[str, Any]] = collections.deque(
            maxlen=history)
        self._proc_root = proc_root

    def sample(self, pid: int, head_event_id: Optional[int] = None,
               now: Optional[float] = None) -> Optional[Dict[str, Any]]:
        """Take one sample of ``pid`` and the host.

        Args:
            pid: The live daemon pid.
            head_event_id: Newest processed event id, if known, to
                compute event throughput.
            now: Sample time (epoch), defaults to now.

        Returns:
            dict or None: The sample, None if ``pid`` is unreadable.
        """
        process = read_process_stats(pid, self._proc_root)
        if process is None:
            return None
        sample = {
            "time": now if now is not None else time.time(),
            "pid": pid,
            "process": process,
            "system": read_system_stats(self._proc_root),
            "head_event_id": head_event_id,
        }
        self._samples.append(sample)
        return sample

    def add(self, sample: Dict[str, Any]) -> None:
        """Append a prebuilt sample (tests, replays).

        Args:
            sample: A dict shaped like ``sample()``'s result.
        """
        self._samples.append(sample)

    def last(self, pid: Optional[int] = None) -> Optional[Dict[str, Any]]:
        """Return the newest sample, optionally only for ``pid``.

        Args:
            pid: Only consider samples of this pid.

        Returns:
            dict or None.
        """
        for sample in reversed(self._samples):
            if pid is None or sample["pid"] == pid:
                return sample
        return None

    def samples_for(self, pid: int) -> List[Dict[str, Any]]:
        """Return the kept samples of ``pid``, oldest first.

        Args:
            pid: Process id.

        Returns:
            list: Samples.
        """
        return [s for s in self._samples if s["pid"] == pid]

    def summary(self, pid: int) -> Optional[Dict[str, Any]]:
        """Summarize the kept samples of ``pid`` for a crash report.

        Args:
            pid: The (dead) daemon pid.

        Returns:
            dict or None: ``first``/``last`` samples, ``window_s``,
            ``peak_total_kb`` (daemon + children RSS) and when it
            happened, ``min_mem_available_pct``,
            ``max_swap_used_pct``, ``max_psi`` and
            ``events_per_min``; None without samples.
        """
        samples = self.samples_for(pid)
        if not samples:
            return None
        first, last = samples[0], samples[-1]

        def total_kb(sample):
            proc = sample["process"]
            return (proc.get("rss_kb") or 0) + (
                proc.get("children_rss_kb") or 0)

        peak = max(samples, key=total_kb)
        mem_pcts = [p for p in (mem_available_pct(s["system"])
                                for s in samples) if p is not None]
        swap_pcts = [p for p in (swap_used_pct(s["system"])
                                 for s in samples) if p is not None]
        psis = [s["system"].get("psi_some_avg10") for s in samples
                if s["system"].get("psi_some_avg10") is not None]

        events_per_min = None
        heads = [(s["time"], s["head_event_id"]) for s in samples
                 if s.get("head_event_id")]
        if len(heads) >= 2 and heads[-1][0] > heads[0][0]:
            minutes = (heads[-1][0] - heads[0][0]) / 60.0
            events_per_min = (heads[-1][1] - heads[0][1]) / minutes

        return {
            "first": first,
            "last": last,
            "window_s": last["time"] - first["time"],
            "first_total_kb": total_kb(first),
            "last_total_kb": total_kb(last),
            "peak_total_kb": total_kb(peak),
            "peak_time": peak["time"],
            "min_mem_available_pct": min(mem_pcts) if mem_pcts else None,
            "max_swap_used_pct": max(swap_pcts) if swap_pcts else None,
            "max_psi": max(psis) if psis else None,
            "events_per_min": events_per_min,
        }


def format_health_line(sample: Optional[Dict[str, Any]]) -> str:
    """One-line health summary for the supervisor log.

    Args:
        sample: A ``ResourceSampler.sample()`` result.

    Returns:
        str: E.g. ``pid=12 rss=2.1 GB children=3 (450 MB) ...``.
    """
    if not sample:
        return "no sample"
    proc = sample["process"]
    system = sample["system"]
    avail = mem_available_pct(system)
    swap = swap_used_pct(system)
    load = system.get("load")
    return (
        f"pid={sample['pid']} rss={fmt_kb(proc.get('rss_kb'))} "
        f"children={len(proc.get('children') or [])} "
        f"({fmt_kb(proc.get('children_rss_kb'))}) "
        f"threads={proc.get('threads')} fds={proc.get('fds')} "
        f"host_mem_free="
        f"{'n/a' if avail is None else f'{avail:.0f}%'} "
        f"swap_used={'n/a' if swap is None else f'{swap:.0f}%'} "
        f"load={load[0] if load else 'n/a'} "
        f"head_event={sample.get('head_event_id')}")


# --------------------------------------------------------------------
# Kernel log
# --------------------------------------------------------------------
def read_kernel_log(since: float) -> Tuple[str, str]:
    """Return kernel log text since ``since`` (needs root).

    Tries ``journalctl -k`` first and falls back to ``dmesg -T``
    (which can't be filtered by time, so callers filter by pid).

    Args:
        since: Epoch seconds.

    Returns:
        tuple: (source, text); source is ``journalctl``, ``dmesg``
        or ``unavailable``.
    """
    if os.name == "nt":
        return "unavailable", ""
    commands = (
        ("journalctl", ["journalctl", "-k", "--no-pager", "-q",
                        "-o", "short-iso", "--since",
                        f"@{int(since)}"]),
        ("dmesg", ["dmesg", "-T"]),
    )
    for source, cmd in commands:
        try:
            result = subprocess.run(
                cmd, capture_output=True, text=True,
                timeout=KERNEL_CMD_TIMEOUT_SECONDS)
        except Exception:
            continue
        if result.returncode == 0:
            return source, result.stdout
    return "unavailable", ""


def parse_kernel_time(line: str) -> Optional[float]:
    """Return the epoch time of a ``journalctl -o short-iso`` line.

    Args:
        line: One kernel log line.

    Returns:
        float or None: Epoch seconds, None without an ISO timestamp.
    """
    match = _KERNEL_TS_RE.match(line.strip())
    if not match:
        return None
    stamp = match.group(1)
    # Python < 3.11 needs the colon in the UTC offset.
    stamp = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", stamp)
    try:
        return datetime.datetime.fromisoformat(stamp).timestamp()
    except ValueError:
        return None


def _segfault_detail(name: str, kpid: int, line: str,
                     suffix: str) -> str:
    """Build the human text of a segfault verdict."""
    lib = _SEGFAULT_LIB_RE.search(line)
    where = f" in `{lib.group(1)}`" if lib else ""
    return f"Segfault in {name}[{kpid}]{where} {suffix}"


def analyze_kernel_log(
    text: str, pid: Optional[int], child_pid_list: Optional[List[int]]
    = None, pid_filter_only: bool = False,
    thread_id_list: Optional[List[int]] = None,
    window: Optional[Tuple[float, float]] = None,
) -> Dict[str, Any]:
    """Find why the kernel may have killed the daemon.

    A segfault line names the faulting thread, so it matches the
    daemon by pid or by any thread id seen in the samples. A thread
    born after the last sample can't be matched that way: a
    ``python`` segfault inside ``window`` (last sample to detection)
    is then reported as ``segfault_likely``.

    Args:
        text: Kernel log text.
        pid: The dead daemon pid.
        child_pid_list: Its worker subprocess pids (last sample).
        pid_filter_only: Only keep lines naming ``pid``, a thread or
            a child (for dmesg, whose output isn't time-filtered).
        thread_id_list: Thread ids of the daemon seen while alive.
        window: ``(start, end)`` epoch seconds in which the daemon
            died, for the unmatched-thread fallback.

    Returns:
        dict: ``verdict`` (``oom_daemon``, ``oom_child``,
        ``segfault``, ``segfault_likely``, ``oom_other`` or None),
        ``detail`` (short human text) and ``lines`` (the relevant
        kernel lines).
    """
    children = set(child_pid_list or [])
    threads = set(thread_id_list or [])
    if pid is not None:
        threads.add(pid)
    watched = {str(p) for p in children | threads}

    relevant = []
    for line in text.splitlines():
        lower = line.lower()
        if not any(k in lower for k in _KERNEL_KEYWORDS):
            continue
        if pid_filter_only and not any(
                re.search(rf"\b{p}\b", line) for p in watched):
            continue
        relevant.append(line.strip()[:MAX_KERNEL_LINE_CHARS])

    verdict, detail = None, None
    for line in relevant:
        kpid, name = None, None
        killed = _KILLED_RE.search(line)
        if killed:
            kpid, name = int(killed.group(1)), killed.group(2)
        else:
            task = _OOM_TASK_RE.search(line)
            if task:
                kpid, name = int(task.group(2)), task.group(1)
        if kpid is not None:
            if kpid == pid:
                verdict = "oom_daemon"
                detail = f"OOM killer killed the daemon ({name})"
                break
            if kpid in children:
                verdict = "oom_child"
                detail = (f"OOM killer killed a worker subprocess "
                          f"(pid {kpid}, {name})")
            elif verdict is None:
                verdict = "oom_other"
                detail = (f"OOM killer was active (killed {name}, "
                          f"pid {kpid})")
        seg = _SEGFAULT_RE.search(line)
        if not seg or verdict in ("oom_daemon", "segfault"):
            continue
        name, kpid = seg.group(1), int(seg.group(2))
        if kpid in threads:
            verdict = "segfault"
            owner = ("the daemon" if kpid == pid
                     else f"a daemon thread (pid {pid})")
            detail = _segfault_detail(name, kpid, line, f"killed {owner}")
        elif verdict is None and window and name.startswith("python"):
            at = parse_kernel_time(line)
            if at is not None and window[0] - 1 <= at <= window[1]:
                verdict = "segfault_likely"
                detail = _segfault_detail(
                    name, kpid, line,
                    "right before the daemon died (thread not seen "
                    "in the samples, likely the daemon)")
    return {
        "verdict": verdict,
        "detail": detail,
        "lines": relevant[-MAX_KERNEL_LINES:],
    }


# --------------------------------------------------------------------
# Python fault dump (faulthandler)
# --------------------------------------------------------------------
def enable_fault_dump(path: str = FAULT_LOG,
                      pid: Optional[int] = None) -> Optional[IO[str]]:
    """Make a fatal signal dump every thread's Python stack to ``path``.

    Called by the daemon once it runs in the background (its stderr
    is /dev/null by then). Each start appends a ``=== daemon pid=``
    header so the supervisor reads only the dump of the pid that died.

    Args:
        path: Dump file, truncated when over FAULT_LOG_MAX_BYTES.
        pid: Header pid, defaults to this process.

    Returns:
        file or None: The open handle (keep it open for the process
        lifetime), None when the file can't be opened.
    """
    import faulthandler
    try:
        trim_log(path, FAULT_LOG_MAX_BYTES)
        handle = open(path, "a")
        handle.write(pid_header(pid))
        handle.flush()
        faulthandler.enable(file=handle, all_threads=True)
        return handle
    except (OSError, ValueError, RuntimeError):
        return None


def pid_header(pid: Optional[int] = None) -> str:
    """The line that opens one daemon run's section in a shared log.

    Args:
        pid: Daemon pid, defaults to this process.

    Returns:
        str: E.g. ``=== daemon pid=12 started 2026-12-10 16:00:00 ===``.
    """
    pid = os.getpid() if pid is None else pid
    return (f"{_FAULT_HEADER}{pid} started "
            f"{time.strftime('%Y-%m-%d %H:%M:%S')} ===\n")


def trim_log(path: str, max_bytes: int) -> None:
    """Empty ``path`` when it grew over ``max_bytes`` (best effort)."""
    try:
        if os.path.getsize(path) > max_bytes:
            with open(path, "w"):
                pass
    except OSError:
        pass


def read_pid_section(path: str, pid: Optional[int]) -> Optional[str]:
    """Return what daemon ``pid`` wrote to a log with pid_header()s.

    Args:
        path: Log shared by every daemon run (fault dump, stderr).
        pid: The daemon pid.

    Returns:
        str or None: The text after ``pid``'s header up to the next
        header; None when ``pid`` has no section.
    """
    if pid is None:
        return None
    try:
        with open(path, "r", errors="replace") as handle:
            text = handle.read()
    except OSError:
        return None
    start = text.rfind(f"{_FAULT_HEADER}{pid} ")
    if start < 0:
        return None
    _header, _newline, section = text[start:].partition("\n")
    end = section.find(_FAULT_HEADER)
    return section[:end] if end >= 0 else section


def read_stderr_tail(path: str, pid: Optional[int],
                     max_lines: int = MAX_STDERR_LINES) -> List[str]:
    """Last non-empty lines daemon ``pid`` wrote to its stderr log.

    Catches what never reaches the logging module: exceptions in
    threads (``Exception in thread ...``), warnings, C-level errors.

    Args:
        path: The stderr log (STDERR_LOG).
        pid: The dead daemon pid.
        max_lines: Lines kept from the end.

    Returns:
        list: Lines (empty when it wrote nothing).
    """
    section = read_pid_section(path, pid) or ""
    lines = [line.rstrip()[:MAX_KERNEL_LINE_CHARS]
             for line in section.splitlines() if line.strip()]
    return lines[-max_lines:]


def read_fault_dump(path: str, pid: Optional[int],
                    max_frames: int = MAX_FAULT_FRAMES
                    ) -> Optional[Dict[str, Any]]:
    """Summarize the faulthandler dump of ``pid``, if it left one.

    Args:
        path: Dump file written by enable_fault_dump().
        pid: The dead daemon pid.
        max_frames: Frames kept for the faulting thread.

    Returns:
        dict or None: ``fatal`` (e.g. ``Fatal Python error:
        Segmentation fault``), ``current`` (the faulting thread's
        frames, newest first), ``threads`` (thread count) and
        ``network`` (top frame of every other thread that was inside
        ssl/socket/http code); None when ``pid`` dumped nothing.
    """
    section = read_pid_section(path, pid)
    if not section:
        return None
    fatal = next((line.strip() for line in section.splitlines()
                  if line.startswith("Fatal Python error")), None)
    if not fatal:
        return None

    blocks: List[Tuple[bool, List[str]]] = []
    for line in section.splitlines():
        header = _FAULT_THREAD_RE.match(line)
        if header:
            blocks.append((header.group(1) == "Current thread", []))
        elif blocks and line.strip().startswith("File "):
            blocks[-1][1].append(line.strip())
    current: List[str] = []
    network: List[str] = []
    for is_current, frames in blocks:
        if is_current:
            current = frames[:max_frames]
        elif any(_FAULT_NETWORK_RE.search(f) for f in frames[:3]):
            # Top frame plus the first one outside the stdlib: who
            # was making the call.
            caller = next((f for f in frames[1:]
                           if not _FAULT_STDLIB_RE.search(f)), None)
            network.append(frames[0] + (f"  <-  {caller}" if caller
                                        else ""))
    return {
        "fatal": fatal,
        "current": current,
        "threads": len(blocks),
        "network": network[:MAX_FAULT_FRAMES],
    }


# --------------------------------------------------------------------
# Daemon log
# --------------------------------------------------------------------
def parse_log_time(line: str) -> Optional[float]:
    """Return the epoch time of a daemon log line, if it has one.

    Args:
        line: A ``YYYY-MM-DD HH:MM:SS,mmm - name - LEVEL - msg`` line.

    Returns:
        float or None.
    """
    match = _LOG_TS_RE.match(line)
    if not match:
        return None
    try:
        parsed = datetime.datetime.strptime(
            match.group(1), "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None
    return time.mktime(parsed.timetuple())


def summarize_log_tail(
    text: str, max_lines: int = 6, since: Optional[float] = None
) -> Dict[str, Any]:
    """Pick the useful part of the daemon log's tail.

    Args:
        text: The last chunk of the daemon log.
        max_lines: Max lines returned.
        since: Only report lines written at or after this epoch
            (e.g. the dead daemon's launch), so errors of an older
            process don't show up as this one's. Untimestamped
            lines (tracebacks) follow the line they belong to.

    Returns:
        dict: ``problem_lines`` (WARNING/ERROR/CRITICAL/traceback
        lines, newest last), ``last_lines`` (plain tail),
        ``last_time`` (epoch of the newest timestamped line, in the
        whole chunk).
    """
    all_lines = [ln.rstrip() for ln in text.splitlines() if ln.strip()]
    last_time = None
    for line in reversed(all_lines):
        last_time = parse_log_time(line)
        if last_time is not None:
            break

    lines = all_lines
    if since is not None:
        lines = []
        keep = False
        for line in all_lines:
            stamp = parse_log_time(line)
            if stamp is not None:
                keep = stamp >= since
            if keep:
                lines.append(line)
    problems = [ln for ln in lines
                if any(m in ln for m in _LOG_PROBLEM_MARKERS)]
    return {
        "problem_lines": [ln[:300] for ln in problems[-max_lines:]],
        "last_lines": [ln[:300] for ln in lines[-max_lines:]],
        "last_time": last_time,
    }


def read_log_tail(path: str, max_bytes: int = LOG_TAIL_BYTES) -> str:
    """Return the last ``max_bytes`` of a log file (best effort).

    Args:
        path: Log file path.
        max_bytes: Bytes to read from the end.

    Returns:
        str: The text, empty when unreadable.
    """
    try:
        size = os.path.getsize(path)
        with open(path, "rb") as handle:
            if size > max_bytes:
                handle.seek(size - max_bytes)
            return handle.read().decode("utf-8", errors="replace")
    except OSError:
        return ""


# --------------------------------------------------------------------
# eventIdFile
# --------------------------------------------------------------------
def read_event_id_state(path: str) -> Dict[str, Dict[str, Any]]:
    """Read per-plugin cursors and backlogs from eventIdFile.

    Args:
        path: The daemon's eventIdFile.

    Returns:
        dict: ``{plugin_name: {"cursor": int, "backlog": int}}``;
        empty when unreadable.
    """
    try:
        with open(path, "rb") as handle:
            data = pickle.load(handle)
    except Exception:
        return {}
    plugins = {}
    if not isinstance(data, dict):
        return plugins
    for states in data.values():
        if not isinstance(states, dict):
            continue
        for name, state in states.items():
            cursor, backlog = None, {}
            if isinstance(state, tuple) and len(state) == 2:
                cursor, backlog = state
            elif isinstance(state, int):
                cursor = state
            if isinstance(cursor, int):
                plugins[name] = {
                    "cursor": cursor,
                    "backlog": len(backlog)
                    if isinstance(backlog, dict) else 0,
                }
    return plugins


def head_event_id(plugins: Dict[str, Dict[str, Any]]) -> Optional[int]:
    """Return the newest cursor among plugins.

    Args:
        plugins: A ``read_event_id_state()`` result.

    Returns:
        int or None.
    """
    cursors = [p["cursor"] for p in plugins.values()]
    return max(cursors) if cursors else None
