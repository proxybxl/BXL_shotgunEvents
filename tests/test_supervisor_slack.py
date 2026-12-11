#
# Copyright (c) 2026 Boxel Studio.
#
# :Module: test_supervisor_slack.py
# :Description: Supervisor post-mortems and Slack session messages:
#               daemon_health readers/analyzers against a fake /proc
#               and real-looking kernel/daemon logs, and the
#               supervisor's crash, crash-loop, lag-alert, reload and
#               session flows with Slack and the daemon faked.
#               Runs with plain unittest or pytest.
#
# :Author: Fidel Moreno Miranda <fidel.moreno@boxelstudio.com>
#

# Standard modules
import os
import pickle
import shutil
import sys
import tempfile
import time
import unittest
from unittest import mock

_SRC = os.path.join(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))), "src")
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)

import daemon_health  # noqa: E402
import supervisor  # noqa: E402

KERNEL_OOM_DAEMON = """\
2026-12-10T10:29:20+0000 centauri kernel: python3 invoked oom-killer: gfp_mask=0x140cca
2026-12-10T10:29:20+0000 centauri kernel: Out of memory: Killed process 1008274 (python3) total-vm:9000000kB, anon-rss:7800000kB
2026-12-10T10:29:20+0000 centauri kernel: oom_reaper: reaped process 1008274 (python3), now anon-rss:0kB
2026-12-10T10:29:20+0000 centauri kernel: usb 1-1: unrelated line
"""

# Boxel 2026-12-10 14:16: the kernel names the faulting thread
# (1026628), not the daemon pid (1026601).
KERNEL_SEGFAULT_THREAD = (
    "2026-12-10T14:16:51-08:00 centauri.boxel.lan kernel: "
    "python3[1026628]: segfault at 1 ip 00007fc9bf35ab64 sp "
    "00007fc94b7fcf00 error 4 in libssl.so.3[a0b64,7fc9bf2dd000+a9000] "
    "likely on CPU 11 (core 12, socket 0)\n")

FAULT_DUMP_BODY = """\
Fatal Python error: Segmentation fault

Thread 0x00007fc94bfff640 (most recent call first):
  File "/usr/lib/python3.10/ssl.py", line 1130 in read
  File "/usr/lib/python3.10/http/client.py", line 465 in read
  File "/srv/x/shotgun.py", line 3800 in _http_request

Thread 0x00007fc95c7fe640 (most recent call first):
  File "/usr/lib/python3.10/threading.py", line 320 in wait

Current thread 0x00007fc94b7fd640 (most recent call first):
  File "/usr/lib/python3.10/ssl.py", line 1130 in read
  File "/srv/slack_sdk/web/base_client.py", line 330 in _perform
  File "/srv/bxl_triggers/common/slack_msj.py", line 90 in send

Extension modules: _ssl (total: 1)
"""

DAEMON_LOG = """\
2026-12-10 10:26:39,421 - engine - INFO - Aggregated 13 plugin run sample(s)
2026-12-10 10:27:00,100 - plugin.BXL_X - ERROR - Something failed
Traceback (most recent call last):
  File "x.py", line 1, in <module>
2026-12-10 10:27:46,974 - engine - INFO - Loading plugin at /srv/a.py
"""


def _write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as handle:
        handle.write(text)


class FakeProcMixin(object):
    """Builds a minimal fake /proc for a daemon and one worker."""

    def make_proc(self, rss_kb=2000000, child_rss_kb=500000,
                  avail_kb=4000000):
        root = os.path.join(self.tmp, "proc")
        _write(os.path.join(root, "100", "status"),
               f"Name:\tpython3\nVmHWM:\t{rss_kb + 1000} kB\n"
               f"VmRSS:\t{rss_kb} kB\nThreads:\t42\n")
        os.makedirs(os.path.join(root, "100", "fd"), exist_ok=True)
        for fd in range(3):
            _write(os.path.join(root, "100", "fd", str(fd)), "")
        _write(os.path.join(root, "100", "task", "100", "children"),
               "200 ")
        _write(os.path.join(root, "200", "status"),
               f"VmRSS:\t{child_rss_kb} kB\n")
        _write(os.path.join(root, "meminfo"),
               f"MemTotal:\t16000000 kB\nMemAvailable:\t{avail_kb} kB\n"
               f"SwapTotal:\t2000000 kB\nSwapFree:\t500000 kB\n")
        _write(os.path.join(root, "loadavg"), "3.50 2.00 1.00 2/300 999\n")
        _write(os.path.join(root, "pressure", "memory"),
               "some avg10=12.50 avg60=3.00 avg300=1.00 total=1\n"
               "full avg10=1.00 avg60=0.00 avg300=0.00 total=1\n")
        return root


class DaemonHealthTest(FakeProcMixin, unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="daemon_health_test_")
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_process_and_system_stats(self):
        root = self.make_proc()
        proc = daemon_health.read_process_stats(100, root)
        self.assertEqual(proc["rss_kb"], 2000000)
        self.assertEqual(proc["threads"], 42)
        self.assertEqual(proc["fds"], 3)
        self.assertEqual(proc["children"], [200])
        self.assertEqual(proc["tids"], [100])
        self.assertEqual(proc["children_rss_kb"], 500000)
        self.assertIsNone(daemon_health.read_process_stats(999, root))

        system = daemon_health.read_system_stats(root)
        self.assertEqual(system["load"], (3.5, 2.0, 1.0))
        self.assertEqual(system["psi_some_avg10"], 12.5)
        self.assertAlmostEqual(daemon_health.mem_available_pct(system), 25)
        self.assertAlmostEqual(daemon_health.swap_used_pct(system), 75)

    def test_sampler_summary_peak_and_throughput(self):
        sampler = daemon_health.ResourceSampler(
            proc_root=self.make_proc(rss_kb=1000000))
        sampler.sample(100, head_event_id=1000, now=0.0)
        self.make_proc(rss_kb=7000000, avail_kb=300000)
        sampler.sample(100, head_event_id=2500, now=120.0)
        summary = sampler.summary(100)
        self.assertEqual(summary["peak_total_kb"], 7500000)
        self.assertEqual(summary["first_total_kb"], 1500000)
        self.assertEqual(summary["window_s"], 120.0)
        self.assertAlmostEqual(summary["events_per_min"], 750.0)
        self.assertLess(summary["min_mem_available_pct"], 2)
        self.assertIsNone(sampler.summary(555))
        self.assertIn("rss=6.7 GB",
                      daemon_health.format_health_line(sampler.last()))

    def test_kernel_oom_of_the_daemon(self):
        result = daemon_health.analyze_kernel_log(
            KERNEL_OOM_DAEMON, 1008274, [])
        self.assertEqual(result["verdict"], "oom_daemon")
        self.assertIn("OOM killer killed the daemon", result["detail"])
        self.assertEqual(len(result["lines"]), 3)

    def test_kernel_oom_of_a_worker_and_of_others(self):
        child = daemon_health.analyze_kernel_log(
            "kernel: Killed process 555 (python3) total-vm:1kB", 100, [555])
        self.assertEqual(child["verdict"], "oom_child")
        other = daemon_health.analyze_kernel_log(
            "kernel: oom-kill:constraint=CONSTRAINT_NONE,task=nuke,pid=777,"
            "uid=0", 100, [555])
        self.assertEqual(other["verdict"], "oom_other")
        self.assertIn("nuke", other["detail"])

    def test_kernel_segfault_and_pid_filter(self):
        seg = daemon_health.analyze_kernel_log(
            "kernel: python3[100]: segfault at 0 ip 00 sp 00 error 4",
            100, [])
        self.assertEqual(seg["verdict"], "segfault")
        filtered = daemon_health.analyze_kernel_log(
            KERNEL_OOM_DAEMON, 4242, [], pid_filter_only=True)
        self.assertEqual(filtered["lines"], [])
        self.assertIsNone(filtered["verdict"])

    def test_kernel_segfault_of_a_daemon_thread(self):
        seg = daemon_health.analyze_kernel_log(
            KERNEL_SEGFAULT_THREAD, 1026601, [],
            thread_id_list=[1026601, 1026628])
        self.assertEqual(seg["verdict"], "segfault")
        self.assertIn("python3[1026628] in `libssl.so.3`", seg["detail"])
        self.assertIn("daemon thread (pid 1026601)", seg["detail"])
        # dmesg keeps the line when it names a known thread.
        dmesg = daemon_health.analyze_kernel_log(
            KERNEL_SEGFAULT_THREAD, 1026601, [], pid_filter_only=True,
            thread_id_list=[1026628])
        self.assertEqual(dmesg["verdict"], "segfault")

    def test_kernel_segfault_of_an_unseen_thread_uses_the_window(self):
        at = daemon_health.parse_kernel_time(KERNEL_SEGFAULT_THREAD)
        self.assertIsNotNone(at)
        likely = daemon_health.analyze_kernel_log(
            KERNEL_SEGFAULT_THREAD, 1026601, [], window=(at - 5, at + 4))
        self.assertEqual(likely["verdict"], "segfault_likely")
        self.assertIn("likely the daemon", likely["detail"])
        before = daemon_health.analyze_kernel_log(
            KERNEL_SEGFAULT_THREAD, 1026601, [], window=(at + 10, at + 20))
        self.assertIsNone(before["verdict"])
        other = daemon_health.analyze_kernel_log(
            KERNEL_SEGFAULT_THREAD.replace("python3[", "node["),
            1026601, [], window=(at - 5, at + 4))
        self.assertIsNone(other["verdict"])
        self.assertEqual(
            daemon_health.parse_kernel_time(
                "2026-12-10T10:29:20+0000 centauri kernel: x"),
            daemon_health.parse_kernel_time(
                "2026-12-10T10:29:20+00:00 centauri kernel: x"))

    def test_fault_dump_header_and_summary(self):
        import faulthandler
        path = os.path.join(self.tmp, "faults.log")
        handle = daemon_health.enable_fault_dump(path, pid=4321)
        self.assertIsNotNone(handle)
        faulthandler.disable()
        handle.close()
        # An older, clean run and then the dump of the run that died.
        with open(path, "a") as out:
            out.write(FAULT_DUMP_BODY)
            out.write("=== daemon pid=5555 started 2026-12-10 ===\n")
        dump = daemon_health.read_fault_dump(path, 4321)
        self.assertEqual(dump["fatal"],
                         "Fatal Python error: Segmentation fault")
        self.assertEqual(dump["threads"], 3)
        self.assertIn("ssl.py", dump["current"][0])
        self.assertIn("slack_msj.py", dump["current"][-1])
        self.assertEqual(len(dump["network"]), 1)
        self.assertIn("ssl.py", dump["network"][0])
        self.assertIn("<-  File \"/srv/x/shotgun.py\"", dump["network"][0])
        self.assertIsNone(daemon_health.read_fault_dump(path, 5555))
        self.assertIsNone(daemon_health.read_fault_dump(path, 999))
        self.assertIsNone(daemon_health.read_fault_dump(
            os.path.join(self.tmp, "missing"), 4321))

    def test_stderr_tail_of_one_run(self):
        path = os.path.join(self.tmp, "stderr.log")
        _write(path,
               daemon_health.pid_header(11) + "old run noise\n"
               + daemon_health.pid_header(22)
               + "Exception in thread Plugin-BXL_X:\n"
               + "Traceback (most recent call last):\n\n"
               + "RuntimeError: boom\n"
               + daemon_health.pid_header(33))
        self.assertEqual(daemon_health.read_stderr_tail(path, 22), [
            "Exception in thread Plugin-BXL_X:",
            "Traceback (most recent call last):",
            "RuntimeError: boom"])
        self.assertEqual(daemon_health.read_stderr_tail(path, 33), [])
        self.assertEqual(daemon_health.read_stderr_tail(path, 99), [])
        daemon_health.trim_log(path, 10)
        self.assertEqual(os.path.getsize(path), 0)

    def test_log_tail_summary(self):
        summary = daemon_health.summarize_log_tail(DAEMON_LOG)
        self.assertEqual(len(summary["problem_lines"]), 2)
        self.assertIn("ERROR", summary["problem_lines"][0])
        expected = time.mktime(time.strptime(
            "2026-12-10 10:27:46", "%Y-%m-%d %H:%M:%S"))
        self.assertEqual(summary["last_time"], expected)

    def test_log_tail_since_drops_older_lines(self):
        since = time.mktime(time.strptime(
            "2026-12-10 10:27:30", "%Y-%m-%d %H:%M:%S"))
        summary = daemon_health.summarize_log_tail(DAEMON_LOG, since=since)
        self.assertEqual(summary["problem_lines"], [])
        self.assertEqual(len(summary["last_lines"]), 1)
        self.assertIsNotNone(summary["last_time"])

    def test_event_id_state(self):
        path = os.path.join(self.tmp, "daemon.id")
        with open(path, "wb") as handle:
            pickle.dump({"/srv/plugins": {
                "A": (500, {1: "x", 2: "y"}),
                "B": 800,
                "C": "junk",
            }}, handle)
        state = daemon_health.read_event_id_state(path)
        self.assertEqual(state, {"A": {"cursor": 500, "backlog": 2},
                                 "B": {"cursor": 800, "backlog": 0}})
        self.assertEqual(daemon_health.head_event_id(state), 800)
        self.assertEqual(daemon_health.read_event_id_state(
            os.path.join(self.tmp, "missing")), {})

    def test_formatting(self):
        self.assertEqual(daemon_health.fmt_kb(7800000), "7.4 GB")
        self.assertEqual(daemon_health.fmt_kb(512 * 1024), "512 MB")
        self.assertEqual(daemon_health.fmt_duration(97), "1m37s")
        self.assertEqual(daemon_health.fmt_duration(3 * 86400 + 7200),
                         "3d2h")


class _SlackRecorder(object):
    """Replaces the supervisor's async Slack helpers synchronously."""

    def __init__(self):
        self.posts = []
        self.edits = []
        self._next_ts = 0

    def notify(self, message, broadcast=False, mention_owner=False,
               on_posted=None):
        self._next_ts += 1
        ts = f"{self._next_ts}.0"
        self.posts.append({"text": message, "broadcast": broadcast,
                           "mention": mention_owner, "ts": ts})
        if on_posted is not None:
            on_posted({"ok": True, "ts": ts})

    def edit(self, ts, message):
        self.edits.append((ts, message))


class SupervisorSlackFlowTest(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="supervisor_slack_test_")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.slack = _SlackRecorder()
        patches = [
            mock.patch.object(supervisor, "_notify_slack_async",
                              self.slack.notify),
            mock.patch.object(supervisor, "_edit_slack_message_async",
                              self.slack.edit),
            mock.patch.object(supervisor, "_slack_session_module",
                              return_value=None),
            mock.patch.object(supervisor, "CRASH_BACKOFF_SCHEDULE_SECONDS",
                              (0,)),
            mock.patch.object(supervisor, "DAEMON_LOG_FILE",
                              os.path.join(self.tmp, "daemon.log")),
            mock.patch.object(supervisor, "DAEMON_PID_FILE",
                              os.path.join(self.tmp, "daemon.pid")),
            mock.patch.object(supervisor, "_list_running_daemon_pids",
                              return_value=[]),
            mock.patch.object(daemon_health, "read_kernel_log",
                              return_value=("journalctl",
                                            KERNEL_OOM_DAEMON)),
            mock.patch.object(daemon_health, "top_memory_processes",
                              return_value=[(9, 3000000, "nuke")]),
            mock.patch.object(daemon_health, "FAULT_LOG",
                              os.path.join(self.tmp, "faults.log")),
            mock.patch.object(daemon_health, "STDERR_LOG",
                              os.path.join(self.tmp, "stderr.log")),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        # An old process' error (before this daemon's launch, must be
        # left out) and this daemon's own lines (relative to now)
        def stamp(ago):
            return time.strftime("%Y-%m-%d %H:%M:%S,000",
                                 time.localtime(time.time() - ago))
        _write(supervisor.DAEMON_LOG_FILE,
               f"{stamp(3600)} - engine - ERROR - OLD mariadb error\n"
               "Traceback (most recent call last):\n"
               f"{stamp(90)} - engine - INFO - Loading plugin at /srv/a.py\n"
               f"{stamp(60)} - plugin.BXL_X - ERROR - Something failed\n"
               "Traceback (most recent call last):\n"
               f"{stamp(30)} - engine - INFO - Aggregated 13 samples\n")
        supervisor_patches = [
            mock.patch.object(supervisor, "DAEMON_LAUNCH_LOG",
                              os.path.join(self.tmp, "launch.log")),
        ]
        for patch in supervisor_patches:
            patch.start()
            self.addCleanup(patch.stop)

        self.sup = supervisor.SupervisorDaemon("start")
        self.sup._event_id_file = os.path.join(self.tmp, "daemon.id")
        self.sup._session_ts = "100.0"
        self.next_pid = 1008274
        self.sup._tracked_daemon_pid = self.next_pid
        self.sup._last_launch_time = time.time() - 97

        def fake_launch():
            self.next_pid += 1
            self.sup._tracked_daemon_pid = self.next_pid
            self.sup._last_launch_time = time.time()
            self.sup._after_launch(True)
            return True

        self.sup._launch_child = fake_launch

    def _crash(self):
        with mock.patch.object(supervisor, "_pid_is_alive",
                               return_value=False):
            self.sup._watchdog_check_once()
        return self.slack.posts[-1]

    def test_crash_reply_has_post_mortem(self):
        post = self._crash()
        text = post["text"]
        self.assertIn("*Daemon down*", text)
        self.assertIn("crash #1 this session (1 in the last 5 min)", text)
        self.assertIn("OOM killer killed the daemon (python3) · "
                      "_per kernel log_", text)
        self.assertIn("lived `1m3", text)
        self.assertIn("no samples", text)
        self.assertIn("nuke (9) 2.9 GB", text)
        self.assertIn("Kernel log:", text)
        self.assertIn("plugin.BXL_X - ERROR", text)
        self.assertIn("relaunched as `pid=1008275`", text)
        self.assertFalse(post["broadcast"])
        self.assertEqual(self.sup._last_incident[1], "OOM")

    def test_crash_reply_segfault_of_a_thread_with_python_stack(self):
        dead = self.sup._tracked_daemon_pid
        self.sup._sampler.add({
            "time": time.time() - 5, "pid": dead,
            "process": {"rss_kb": 100000, "children": [],
                        "tids": [dead, 1026628]},
            "system": {}, "head_event_id": None})
        _write(daemon_health.FAULT_LOG,
               f"=== daemon pid={dead} started x ===\n" + FAULT_DUMP_BODY)
        with mock.patch.object(daemon_health, "read_kernel_log",
                               return_value=("journalctl",
                                             KERNEL_SEGFAULT_THREAD)):
            text = self._crash()["text"]
        self.assertIn("Segfault in python3[1026628] in `libssl.so.3` "
                      "killed a daemon thread", text)
        self.assertIn("*Python stack at the crash* (Fatal Python error: "
                      "Segmentation fault, 3 threads", text)
        self.assertIn("slack_msj.py", text)
        self.assertIn("inside ssl/socket/http code", text)
        self.assertEqual(self.sup._last_incident[1], "segfault")

    def test_crash_reply_has_daemon_stderr(self):
        dead = self.sup._tracked_daemon_pid
        _write(daemon_health.STDERR_LOG,
               daemon_health.pid_header(dead)
               + "Exception in thread SlackNotifier:\nOSError: boom\n")
        text = self._crash()["text"]
        self.assertIn("*Daemon stderr* (last lines", text)
        self.assertIn("OSError: boom", text)

    def test_crash_reply_skips_errors_from_older_processes(self):
        text = self._crash()["text"]
        self.assertNotIn("OLD mariadb error", text)
        self.assertEqual(text.count("Traceback"), 1)

    def test_failed_start_is_reported_with_launch_output(self):
        launch_log = supervisor.DAEMON_LAUNCH_LOG
        handle = self.sup._open_launch_log(["sudo", "env", "x", "start"])
        handle.write("Boxel adding third party modules\n"
                     "usage: shotgunEventDaemon.py start|stop\n")
        handle.close()
        self.assertIn("Launching: sudo env x start", open(launch_log).read())

        self.sup._tracked_daemon_pid = None
        self.sup._after_launch(False)
        self.sup._launch_child = lambda: (self.sup._after_launch(False),
                                          False)[1]
        first = self._crash()
        self.assertIn(":no_entry: *Daemon failed to start*", first["text"])
        self.assertIn("attempt #1 this session", first["text"])
        self.assertIn("usage: shotgunEventDaemon.py", first["text"])
        self.assertNotIn("Boxel adding", first["text"])
        self.assertNotIn("Daemon down", first["text"])
        self.assertTrue(first["broadcast"] and first["mention"])
        self.assertEqual(self.sup._session_crashes, 0)

        second = self._crash()
        self.assertIn("attempt #2", second["text"])
        self.assertFalse(second["broadcast"])
        self.assertIn("Failed starts:* 2", self.sup._parent_text())
        self.assertIn("(re)launch failing", self.sup._parent_text())

    def test_successful_retry_rearms_the_alert(self):
        self.sup._tracked_daemon_pid = None
        self.sup._after_launch(False)
        self._crash()
        self.assertTrue(self.sup._failed_start_alerted)
        self.sup._after_launch(True)
        self.assertFalse(self.sup._failed_start_alerted)

    def test_ctrl_c_stops_child_and_closes_session(self):
        self.sup._launch_child = lambda: True
        calls = []
        with mock.patch.object(supervisor, "signal"), \
                mock.patch.object(supervisor.threading, "Thread"), \
                mock.patch.object(self.sup, "_open_session"), \
                mock.patch.object(self.sup, "_ensure_child_stopped",
                                  lambda: calls.append("stop")), \
                mock.patch.object(self.sup, "_close_session",
                                  lambda: calls.append("close")), \
                mock.patch.object(supervisor.time, "sleep",
                                  side_effect=KeyboardInterrupt):
            self.sup._run()
        self.assertEqual(calls, ["stop", "close"])
        self.assertTrue(self.sup._stopping)

    def test_crash_loop_broadcasts_once(self):
        posts = [self._crash() for _ in range(4)]
        self.assertEqual([p["broadcast"] for p in posts],
                         [False, False, True, False])
        self.assertTrue(posts[2]["mention"])
        self.assertIn(":sos:", posts[2]["text"])
        self.assertIn("crash #4 this session (4 in the last 5 min)",
                      posts[3]["text"])
        self.assertEqual(self.sup._status(), "crash_loop")
        self.assertIn("Daemon crash loop", self.sup._parent_text())
        self.assertIn("Crash restarts:* 4", self.sup._parent_text())

    def test_failed_relaunch_is_critical(self):
        self.sup._launch_child = lambda: (self.sup._after_launch(False),
                                          False)[1]
        post = self._crash()
        self.assertTrue(post["broadcast"])
        self.assertIn("relaunch failed", post["text"])
        self.assertEqual(self.sup._status(), "down")

    def test_lag_alert_edited_until_recovered(self):
        self.sup._open_lag_alert(
            1, [("A", 10, 900, 890, 5), ("B", 20, 900, 880, 0)])
        alert_ts = self.slack.posts[-1]["ts"]
        self.assertIn("behind by `890`", self.slack.posts[-1]["text"])

        self.sup._mark_lag_recovered([("A", 900, 900, 0)])
        ts, text = self.slack.edits[-1]
        self.assertEqual(ts, alert_ts)
        self.assertIn(":white_check_mark: `A`: caught up", text)
        self.assertIn("`B`: behind by `880`", text)

        self.sup._mark_lag_recovered([("B", 900, 900, 0)])
        self.assertIn("Plugin cursor lag recovered",
                      self.slack.edits[-1][1])
        self.assertEqual(self.sup._lag_alerts, {})

    def test_relaunch_closes_open_lag_alerts(self):
        self.sup._open_lag_alert(1, [("A", 10, 900, 890, 5)])
        self.sup._launch_child()
        self.assertIn("lag tracking reset by daemon relaunch",
                      self.slack.edits[-1][1])

    def test_lag_edit_waits_for_the_ts(self):
        self.sup._open_lag_alert = supervisor.SupervisorDaemon.\
            _open_lag_alert.__get__(self.sup)
        pending = []
        with mock.patch.object(
                supervisor, "_notify_slack_async",
                lambda msg, on_posted=None, **kw: pending.append(on_posted)):
            self.sup._open_lag_alert(1, [("A", 10, 900, 890, 5)])
        self.sup._mark_lag_recovered([("A", 900, 900, 0)])
        self.assertEqual(self.slack.edits, [])
        pending[0]({"ok": True, "ts": "77.0"})
        self.assertEqual(self.slack.edits[-1][0], "77.0")
        self.assertIn("recovered", self.slack.edits[-1][1])

    def test_lag_check_skipped_right_after_launch(self):
        self.sup._last_launch_time = time.time()
        with open(self.sup._event_id_file, "wb") as handle:
            pickle.dump({}, handle)
        with mock.patch.object(self.sup, "_check_plugin_cursor_lag") as lag:
            self.sup._check_daemon_progress(os.getpid(), "Boxel", "host")
        lag.assert_not_called()

    def test_parent_refresh_only_on_change(self):
        self.sup._refresh_parent()
        self.sup._refresh_parent()
        self.assertEqual(len(self.slack.edits), 1)
        self.assertEqual(self.slack.edits[0][0], "100.0")
        self.sup._lagging_plugins_alerted.add("BXL_A")
        self.sup._refresh_parent()
        self.assertEqual(len(self.slack.edits), 2)
        self.assertIn("plugins lagging", self.slack.edits[-1][1])
        self.assertIn("`BXL_A`", self.slack.edits[-1][1])

    def test_adopts_release_session(self):
        session = mock.MagicMock(parent_ts="200.0", kind="release",
                                 opened_at=123.0,
                                 data={"title": "Release abc → def"})
        module = mock.MagicMock()
        module.current_session.return_value = session
        self.sup._session_crashes = 5
        with mock.patch.object(supervisor, "_slack_session_module",
                               return_value=module):
            self.sup._sync_session()
        self.assertEqual(self.sup._session_ts, "200.0")
        self.assertEqual(self.sup._session_crashes, 0)
        self.assertIn("_Release abc → def_", self.sup._parent_text())

    def test_reload_reply_counts_in_session(self):
        self.sup._stop_child = lambda: True
        self.sup._reload_child()
        self.assertIn("*Daemon reloaded* (SIGHUP)",
                      self.slack.posts[-1]["text"])
        self.assertEqual(self.sup._session_reloads, 1)
        self.assertIn("Reloads:* 1", self.sup._parent_text())

    def test_aborted_reload_is_critical(self):
        self.sup._stop_child = lambda: False
        self.sup._reload_child()
        post = self.slack.posts[-1]
        self.assertIn("*Reload aborted*", post["text"])
        self.assertTrue(post["broadcast"])
        self.assertTrue(post["mention"])

    def test_close_session_closes_the_thread(self):
        session = mock.MagicMock(parent_ts="100.0")
        module = mock.MagicMock()
        module.current_session.return_value = session
        with mock.patch.object(supervisor, "_slack_session_module",
                               return_value=module):
            self.sup._close_session()
        kwargs = session.close.call_args.kwargs
        self.assertIn("Supervisor stopped cleanly", kwargs["final_text"])
        site_name, hostname, _ = supervisor._resolve_site_and_host()
        self.assertIn(f"*{site_name}* `{hostname}`", kwargs["final_text"])
        self.assertIn("Session ended", kwargs["parent_text"])
        # Shown at the bottom of the channel too: the parent may be
        # hours (and many messages) up.
        self.assertTrue(kwargs["broadcast"])


class DaemonActionsTest(unittest.TestCase):

    def test_launch_keeps_sudo_clean_env_plus_marker(self):
        import daemon_actions
        cmd = daemon_actions.daemon_command("/srv/d.py", "start")
        self.assertEqual(cmd, ["sudo", "env", "BXL_LAUNCHED_BY=supervisor",
                               sys.executable, "/srv/d.py", "start"])
        self.assertTrue(daemon_actions.launched_by_supervisor(
            {"BXL_LAUNCHED_BY": "supervisor"}))

    def test_stop_helper_still_excluded_from_daemon_pids(self):
        import daemon_actions
        cmd = " ".join(daemon_actions.daemon_command("/srv/d.py", "stop"))
        self.assertTrue(cmd.startswith("sudo ") and cmd.endswith(" stop"))

    def test_manual_run_is_announced_with_user(self):
        import daemon_actions
        self.assertFalse(daemon_actions.launched_by_supervisor({}))
        self.assertEqual(
            daemon_actions.invoking_user({"SUDO_USER": "fidel"}), "fidel")
        text = daemon_actions.manual_action_message(
            "stop", "Centergrid", "fidel")
        self.assertIn("*Manual daemon action* `stop` on Centergrid", text)
        self.assertIn("`fidel`", text)

    def test_supervisor_launch_passes_the_marker(self):
        sup = supervisor.SupervisorDaemon("foreground")
        popen = mock.MagicMock()
        popen.return_value.poll.return_value = None
        popen.return_value.pid = 4321
        with mock.patch.object(supervisor.subprocess, "Popen", popen), \
                mock.patch.object(supervisor.time, "sleep"), \
                mock.patch.object(supervisor,
                                  "_purge_extra_supervisor_processes"), \
                mock.patch.object(supervisor, "_purge_all_daemon_processes",
                                  return_value=[]):
            self.assertTrue(sup._launch_child())
        cmd = popen.call_args.args[0]
        self.assertEqual(cmd[:3], ["sudo", "env",
                                   "BXL_LAUNCHED_BY=supervisor"])
        self.assertNotIn("env", popen.call_args.kwargs)


class _DaemonModuleMixin(object):
    """Imports shotgunEventDaemon with its SG/Windows/Slack deps faked."""

    @classmethod
    def setUpClass(cls):
        import types
        win32serviceutil = types.ModuleType("win32serviceutil")
        win32serviceutil.ServiceFramework = type(
            "ServiceFramework", (object,), {})
        fakes = {
            "win32serviceutil": win32serviceutil,
            "win32service": mock.MagicMock(),
            "win32event": mock.MagicMock(),
            "servicemanager": mock.MagicMock(),
            "shotgun_api3": mock.MagicMock(),
            "shotgun_api3.lib": mock.MagicMock(),
            "shotgun_api3.lib.sgtimezone": mock.MagicMock(),
            "pytz": mock.MagicMock(),
            "setuptools": mock.MagicMock(),
            "distutils": mock.MagicMock(),
            "distutils.version": mock.MagicMock(),
            "bxl_triggers": mock.MagicMock(),
            "bxl_triggers.common": mock.MagicMock(),
            "bxl_triggers.common.slack_msj": mock.MagicMock(),
            "bxl_triggers.common.slack_session": mock.MagicMock(),
        }
        cls._patch = mock.patch.dict(sys.modules, fakes)
        cls._patch.start()
        sys.modules.pop("shotgunEventDaemon", None)
        import shotgunEventDaemon
        cls.daemon_mod = shotgunEventDaemon

    @classmethod
    def tearDownClass(cls):
        cls._patch.stop()
        sys.modules.pop("shotgunEventDaemon", None)


class DaemonMainDispatchTest(_DaemonModuleMixin, unittest.TestCase):
    """shotgunEventDaemon.main() must run the action in every case.

    Regression: 50f586d nested the action dispatch under the "not
    launched by supervisor" check, so supervisor launches printed the
    usage and exited 2 without ever starting the daemon.
    """

    def _main(self, argv, environ):
        mod = self.daemon_mod
        fake_daemon = mock.MagicMock()
        with mock.patch.object(mod, "LinuxDaemon",
                               return_value=fake_daemon), \
                mock.patch.object(mod.sys, "argv", argv), \
                mock.patch.object(mod.sys, "platform", "linux"), \
                mock.patch.object(mod, "_announce_manual_action",
                                  create=True) as ann, \
                mock.patch.dict(os.environ, environ, clear=True):
            code = mod.main()
        return code, fake_daemon, ann

    def test_supervisor_launch_runs_action_silently(self):
        for action in ("start", "foreground", "stop"):
            code, daemon, announce = self._main(
                ["shotgunEventDaemon.py", action],
                {"BXL_LAUNCHED_BY": "supervisor"})
            self.assertEqual(code, 0, action)
            getattr(daemon, action).assert_called_once_with()
            announce.assert_not_called()

    def test_manual_launch_runs_action_and_announces(self):
        code, daemon, announce = self._main(
            ["shotgunEventDaemon.py", "stop"], {"SUDO_USER": "fidel"})
        self.assertEqual(code, 0)
        daemon.stop.assert_called_once_with()
        announce.assert_called_once_with("stop")

    def test_backlog_alerts_grouped_with_site_free_text(self):
        mod = self.daemon_mod
        plugins = []
        for name, pending, active in (("A", 4859, False), ("B", 4823, False),
                                      ("C", 10, True), ("D", 3000, False)):
            plugin = mock.MagicMock(_backlogAlertActive=active)
            plugin.getName.return_value = name
            plugin.getPendingCount.return_value = pending
            plugins.append(plugin)
        engine = mock.MagicMock(_pluginCollections=[plugins])
        engine.config.getPluginBacklogAlertThreshold.return_value = 4000
        engine.config.getPluginBacklogClearThreshold.return_value = 2800
        with mock.patch.object(mod, "_post_slack_async") as post:
            mod.Engine._checkPluginBacklogs(engine)
        texts = [c.args[0] for c in post.call_args_list]
        self.assertEqual(len(texts), 2)
        self.assertIn("*Plugin backlog critical*", texts[0])
        self.assertIn("`A`: `4859` queued", texts[0])
        self.assertIn("`B`: `4823` queued", texts[0])
        self.assertNotIn("`D`", texts[0])
        self.assertIn("*Plugin backlog recovered*", texts[1])
        self.assertIn("`C`: `10` queued", texts[1])
        self.assertNotIn("Boxel", "".join(texts))

    def test_no_action_prints_usage(self):
        code, daemon, announce = self._main(["shotgunEventDaemon.py"], {})
        self.assertEqual(code, 2)
        announce.assert_not_called()


PLUGIN_SOURCES = {
    "good.py": (
        "def cb(sg, logger, event, args):\n"
        "    pass\n"
        "def registerCallbacks(reg):\n"
        "    reg.registerCallback('s', 'k', cb, None, None)\n"),
    "idle.py": (
        "def registerCallbacks(reg):\n"
        "    return  # should_register_on_this_host() said no\n"),
    "broken.py": "import no_such_module_for_this_test\n",
    "noreg.py": "VALUE = 1\n",
    "bad.py": (
        "def explode(sg, logger, event, args):\n"
        "    raise KeyError('sg_missing_field')\n"
        "def registerCallbacks(reg):\n"
        "    reg.registerCallback('s', 'k', explode, None, None)\n"),
}


class PluginReportTest(_DaemonModuleMixin, unittest.TestCase):
    """Plugin load/reload/deactivation reports to the Slack session."""

    def setUp(self):
        import logging
        self.tmp = tempfile.mkdtemp(prefix="plugin_report_test_")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        for name, source in PLUGIN_SOURCES.items():
            _write(os.path.join(self.tmp, name), source)
        self.engine = mock.MagicMock()
        self.engine.config.getLogLevel.return_value = logging.INFO
        self.engine.config.getLogMode.return_value = 0
        self.engine.timing_logger = None
        self.engine._use_session_uuid = False
        self.engine.db_logger = None
        self.engine.isSuppressedSudoEvent.return_value = False
        self.posts = []
        patch = mock.patch.object(
            self.daemon_mod, "_post_slack_async",
            lambda message, broadcast=False:
            self.posts.append((message, broadcast)))
        patch.start()
        self.addCleanup(patch.stop)
        self.collection = self.daemon_mod.PluginCollection(
            self.engine, self.tmp)
        self.addCleanup(self.collection.shutdown)

    def _by_name(self, results):
        return {r["name"]: r for r in results}

    def test_startup_report_counts_and_failures(self):
        results = self._by_name(self.collection.load())
        self.assertTrue(results["good"]["ok"])
        self.assertEqual(results["good"]["callbacks"], 1)
        self.assertEqual(results["idle"]["callbacks"], 0)
        self.assertIn("import failed: ModuleNotFoundError",
                      results["broken"]["error"])
        self.assertEqual(results["noreg"]["error"],
                         "no registerCallbacks function")

        text = self.daemon_mod._plugin_load_message(
            list(results.values()), initial=True)
        self.assertIn(":warning: *Plugins loaded*", text)
        self.assertIn("2 active (2 callbacks) · 1 not registered on "
                      "this host · *2 failed*", text)
        self.assertIn("*Not on this host:* `idle`", text)
        self.assertIn(":x: `broken` — `import failed: "
                      "ModuleNotFoundError", text)

    def test_long_not_on_this_host_list_is_only_counted(self):
        idle = [{"name": f"p{i}", "ok": True, "error": None,
                 "callbacks": 0, "reloaded": False} for i in range(18)]
        text = self.daemon_mod._plugin_load_message(idle, initial=True)
        self.assertIn("18 not registered on this host", text)
        self.assertNotIn("Not on this host:", text)
        self.assertNotIn("`p0`", text)

    def test_reload_pass_reports_only_changes(self):
        self.collection.load()
        self.assertEqual(self.collection.load(), [])
        self.assertIsNone(self.daemon_mod._plugin_load_message(
            [], initial=False))

        good = os.path.join(self.tmp, "good.py")
        later = os.path.getmtime(good) + 10
        os.utime(good, (later, later))
        os.remove(os.path.join(self.tmp, "idle.py"))
        _write(os.path.join(self.tmp, "fresh.py"),
               PLUGIN_SOURCES["good.py"])
        text = self.daemon_mod._plugin_load_message(
            self.collection.load(), initial=False)
        self.assertIn(":jigsaw: *Plugins reloaded*", text)
        self.assertIn("`fresh` (new)", text)
        self.assertIn("`good`", text)
        self.assertIn("*Removed:* `idle`", text)
        self.assertNotIn("broken", text)

    def test_engine_broadcasts_only_failures(self):
        engine = self.daemon_mod.Engine.__new__(self.daemon_mod.Engine)
        engine.log = mock.MagicMock()
        ok = [{"name": "a", "ok": True, "error": None, "callbacks": 1,
               "reloaded": False}]
        engine._reportPluginLoad(ok, initial=True)
        engine._reportPluginLoad(
            ok + [{"name": "b", "ok": False, "error": "x",
                   "callbacks": 0, "reloaded": False}], initial=True)
        self.assertEqual([b for _m, b in self.posts], [False, True])

    def test_failing_callback_deactivates_plugin_with_alert(self):
        self.collection.load()
        plugin = next(p for p in self.collection if p.getName() == "bad")
        event = {"id": 777, "event_type": "Shotgun_Shot_Change",
                 "attribute_name": "code"}
        self.assertFalse(plugin._process(event))
        self.assertFalse(plugin.isActive())
        self.assertEqual(len(self.posts), 1)
        text, broadcast = self.posts[0]
        self.assertTrue(broadcast)
        self.assertIn("*Plugin deactivated* `bad`", text)
        self.assertIn("Callback `explode` raised on event `777`: "
                      "`KeyError: 'sg_missing_field'`", text)
        # Already inactive: no second alert.
        plugin._process(event)
        self.assertEqual(len(self.posts), 1)


class DiagnoseReportTest(unittest.TestCase):
    """diagnose_daemon.py posts its report in the session thread."""

    def setUp(self):
        self.slack_msj = mock.MagicMock()
        self.slack_msj.send_slack_message_to_channel.return_value = {
            "ok": True}
        self.slack_session = mock.MagicMock()
        common = mock.MagicMock(slack_msj=self.slack_msj,
                                slack_session=self.slack_session)
        patch = mock.patch.dict(sys.modules, {
            "bxl_triggers": mock.MagicMock(common=common),
            "bxl_triggers.common": common,
            "bxl_triggers.common.slack_msj": self.slack_msj,
            "bxl_triggers.common.slack_session": self.slack_session,
        })
        patch.start()
        self.addCleanup(patch.stop)
        import diagnose_daemon
        self.diag = diagnose_daemon

    def test_reply_in_open_session_with_the_file(self):
        session = self.slack_session.current_session.return_value
        session.channel_id = self.diag.LOG_PIPE_TRIGGERS_CHANNEL_ID
        session.reply.return_value = {"ok": True}
        _response, where = self.diag._post_report(
            "header", "/tmp/r.txt", "text", broadcast=True)
        self.assertEqual(where, "session thread")
        session.reply.assert_called_once_with(
            "header", broadcast=True, file_path="/tmp/r.txt")
        self.slack_msj.send_slack_message_to_channel.assert_not_called()

    def test_flat_with_raw_text_without_session(self):
        self.slack_session.current_session.return_value = None
        _response, where = self.diag._post_report(
            "header", "/tmp/r.txt", "text")
        self.assertEqual(where, "flat")
        self.slack_msj.send_slack_message_to_channel.assert_called_once()
        self.assertEqual(
            self.slack_msj.send_slack_message_to_channel.call_args[1][
                "raw_message"], "text")


class OwnerMentionTest(unittest.TestCase):

    def test_owner_emails_from_conf(self):
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp, True)
        conf = os.path.join(tmp, "d.conf")
        _write(conf, "[supervisor]\nowner_emails = a@x.com, b@y.com\n")
        with mock.patch.object(supervisor, "DAEMON_CONF_FILE", conf):
            self.assertEqual(supervisor._owner_emails(),
                             ["a@x.com", "b@y.com"])
        with mock.patch.object(supervisor, "DAEMON_CONF_FILE",
                               os.path.join(tmp, "none.conf")):
            self.assertEqual(supervisor._owner_emails(),
                             list(supervisor.DEFAULT_OWNER_EMAILS))


if __name__ == "__main__":
    unittest.main()
