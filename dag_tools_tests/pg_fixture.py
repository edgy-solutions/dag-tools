"""A throwaway Postgres on 127.0.0.1, started from the ``pgserver`` binaries.

``pgserver.get_server`` is not used: on Linux it listens only on a Unix socket, and the
SQL IO manager reads through a ``protocol://user:pass@host:port/db`` URI, which cannot
name one. This starts the same binaries on a free TCP port instead.
"""
from __future__ import annotations

import contextlib
import os
import shutil
import socket
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, Iterator

import pytest

#: The first Python pgserver has no wheel for (0.1.4 ships cp39 to cp312). The ``dev`` extra
#: marks pgserver below it, so it is absent there by design, not by an under-installed CI.
PGSERVER_NO_WHEEL_FROM = (3, 13)


def skip_where_pgserver_has_no_wheel() -> None:
    """Skip, with a reason CI's dependency-skip guard accepts, on a Python pgserver does not ship for.

    The guard fails a job on a skip that says a module is missing. This one is a known
    gap in pgserver's wheels, so it says that instead; elsewhere ``importorskip`` still
    applies and a missing pgserver still fails the guard.
    """
    if sys.version_info[:2] >= PGSERVER_NO_WHEEL_FROM:
        pytest.skip(
            "pgserver ships no wheel for Python 3.13 or later (0.1.4 stops at cp312); "
            "this Postgres round trip runs on 3.10 to 3.12"
        )


def _free_port() -> int:
    with contextlib.closing(socket.socket()) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@contextlib.contextmanager
def running_postgres() -> Iterator[Dict[str, Any]]:
    """Yield ``{host, port, user, database}`` of a fresh server; stop it on exit."""
    from pgserver import _commands

    bin_dir = Path(_commands.POSTGRES_BIN_PATH)
    exe = ".exe" if os.name == "nt" else ""
    initdb, pg_ctl = str(bin_dir / f"initdb{exe}"), str(bin_dir / f"pg_ctl{exe}")
    data = Path(tempfile.mkdtemp(prefix="pgdata_"))
    sockets = None if os.name == "nt" else tempfile.mkdtemp(prefix="pgs_")
    port = _free_port()
    options = f"-h 127.0.0.1 -p {port}" + (f" -k {sockets}" if sockets else "")
    subprocess.run(
        [initdb, "-D", str(data), "-U", "postgres", "--auth=trust"],
        check=True, capture_output=True,
    )
    subprocess.run(
        [pg_ctl, "-D", str(data), "-w", "-l", str(data / "log"), "-o", options, "start"],
        # Not capture_output: the server inherits the pipes and would keep run() waiting.
        check=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        yield {"host": "127.0.0.1", "port": port, "user": "postgres", "database": "postgres"}
    finally:
        subprocess.run(
            [pg_ctl, "-D", str(data), "-m", "fast", "stop"], capture_output=True, check=False
        )
        shutil.rmtree(data, ignore_errors=True)
        if sockets:
            shutil.rmtree(sockets, ignore_errors=True)
