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
import tempfile
from pathlib import Path
from typing import Any, Dict, Iterator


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
