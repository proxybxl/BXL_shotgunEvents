#
# Copyright (c) 2026 Boxel Studio.
#
# :Module: daemon_actions.py
# :Description: How shotgunEventDaemon.py's CLI actions (start, stop,
#               restart, foreground) are launched and announced.
#
#               supervisor.py runs those actions itself on every start,
#               stop, reload and crash relaunch, and already reports
#               each one in its Slack session thread - so the daemon's
#               own "Executing action" message is only wanted when a
#               person runs the CLI by hand. The supervisor marks its
#               launches with BXL_LAUNCHED_BY=supervisor, set through
#               ``sudo env`` so the daemon still gets sudo's clean
#               environment. Launched without sudo (inheriting the
#               supervisor's full root environment) the daemon died
#               on Centergrid before writing a single log line; an
#               inherited PYTHONPATH/PYTHONHOME or similar is the
#               likely cause (Config is also a ConfigParser seeded
#               with os.environ). Keep the sudo-reset environment.
#
# :Author: Fidel Moreno Miranda <fidel.moreno@boxelstudio.com>
#

# Standard modules
import getpass
import os
import sys
import time
from typing import Dict, List, Optional

LAUNCHED_BY_ENV = "BXL_LAUNCHED_BY"
LAUNCHED_BY_SUPERVISOR = "supervisor"


def daemon_command(daemon_script: str, action: str) -> List[str]:
    """Return the supervisor's command for a daemon CLI action.

    ``sudo`` as always (clean environment, see the module notes),
    with ``env`` adding only the supervisor marker. ``ps`` still
    shows the launcher as ``sudo ...`` and the daemon itself as
    ``python shotgunEventDaemon.py <action>`` (``env`` execs it), so
    the supervisor's process matching is unchanged.

    Args:
        daemon_script: Path to shotgunEventDaemon.py.
        action: ``start``, ``stop``, ``restart`` or ``foreground``.

    Returns:
        list: The command line.
    """
    return ["sudo", "env",
            f"{LAUNCHED_BY_ENV}={LAUNCHED_BY_SUPERVISOR}",
            sys.executable, daemon_script, action]


def launched_by_supervisor(environ: Optional[Dict[str, str]] = None) -> bool:
    """Return whether this CLI run was launched by supervisor.py.

    Args:
        environ: Environment to check, ``os.environ`` if None.

    Returns:
        bool
    """
    environ = os.environ if environ is None else environ
    return environ.get(LAUNCHED_BY_ENV) == LAUNCHED_BY_SUPERVISOR


def invoking_user(environ: Optional[Dict[str, str]] = None) -> str:
    """Return who ran the CLI (the sudo caller when run with sudo).

    Args:
        environ: Environment to check, ``os.environ`` if None.

    Returns:
        str: A user name, or ``unknown``.
    """
    environ = os.environ if environ is None else environ
    user = environ.get("SUDO_USER")
    if user:
        return user
    try:
        return getpass.getuser()
    except Exception:
        return "unknown"


def manual_action_message(
    action: str, site_name: str, user: str,
    now: Optional[float] = None,
) -> str:
    """Slack text for a daemon action run by hand.

    Args:
        action: The CLI action.
        site_name: ``Boxel`` or ``Centergrid``.
        user: Who ran it.
        now: Epoch time, defaults to now.

    Returns:
        str
    """
    clock = time.strftime("%H:%M:%S", time.localtime(
        time.time() if now is None else now))
    return (f":keyboard: *Manual daemon action* `{action}` on "
            f"{site_name} · {clock}\n"
            f"     • *Run by:* `{user}` (outside supervisor.py)")
