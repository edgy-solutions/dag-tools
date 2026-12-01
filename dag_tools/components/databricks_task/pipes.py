"""Dagster Pipes over files a Databricks run can reach: DBFS or a Unity Catalog volume.

The notebook reads them with ``PipesDbfsContextLoader`` / ``PipesDbfsMessageWriter``, or
with the ``PipesUnityCatalogVolumes...`` pair when the root is under ``/Volumes``.
"""
from __future__ import annotations

import io
import json
import posixpath
import uuid
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Dict, Iterator, List, Mapping, Optional

import dagster as dg

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient

PIPES_TASKS = ("notebook_task", "spark_python_task", "python_wheel_task")
"""Task types that take parameters Pipes can be started from."""

logger = dg.get_dagster_logger(__name__)


@contextmanager
def _remote_dir(client: "WorkspaceClient", root: str) -> Iterator[str]:
    # The SDK's `dbfs` API takes `/Volumes/...` paths too, and the notebook-side
    # classes expect DBFS paths without their scheme.
    path = posixpath.join(root.removeprefix("dbfs:"), f"dagster-pipes-{uuid.uuid4().hex}")
    client.dbfs.mkdirs(path)
    try:
        yield path
    finally:
        try:
            client.dbfs.delete(path, recursive=True)
        except Exception as error:  # a run that succeeded is not failed over its leftovers
            logger.warning("Could not delete %s: %s", path, error)


class DatabricksContextInjector(dg.PipesContextInjector):
    """Writes the Pipes context to a file."""

    def __init__(self, client: "WorkspaceClient", root: str) -> None:
        self._client = client
        self._root = root

    @contextmanager
    def inject_context(self, context: Any) -> Iterator[Dict[str, Any]]:
        with _remote_dir(self._client, self._root) as directory:
            path = posixpath.join(directory, "context.json")
            self._client.dbfs.upload(path, io.BytesIO(json.dumps(context).encode()), overwrite=True)
            yield {"path": path}

    def no_messages_debug_text(self) -> str:
        return f"Attempted to inject context through a file under {self._root}."


class DatabricksMessageReader(dg.PipesBlobStoreMessageReader):
    """Reads the numbered message files the run writes."""

    def __init__(
        self, client: "WorkspaceClient", root: str, *, interval: float, include_stdio: bool
    ) -> None:
        super().__init__(interval=interval)
        self._client = client
        self._root = root
        self._include_stdio = include_stdio

    @contextmanager
    def get_params(self) -> Iterator[Dict[str, Any]]:
        with _remote_dir(self._client, self._root) as directory:
            yield {"path": directory, "include_stdio_in_messages": self._include_stdio}

    def messages_are_readable(self, params: Mapping[str, Any]) -> bool:
        return True

    def download_messages_chunk(self, index: int, params: Mapping[str, Any]) -> Optional[str]:
        from databricks.sdk.errors import NotFound

        path = posixpath.join(params["path"], f"{index}.json")
        try:
            with self._client.dbfs.download(path) as handle:
                chunk = handle.read(-1).decode()  # a volume file has no default size
        except NotFound:
            return None
        except (OSError, ValueError) as error:  # OSError covers the SDK's own; raising ends the reader
            logger.warning("Could not read %s, will try again: %s", path, error)
            return None
        return chunk if _is_complete(chunk) else None

    def no_messages_debug_text(self) -> str:
        return (
            f"Attempted to read messages from files under {self._root}. The run has to call "
            "open_dagster_pipes with a message writer for that location."
        )


def _is_complete(chunk: str) -> bool:
    """Whether the file has been written out: each one is JSON documents, one a line."""
    try:
        json.loads(chunk.rstrip().rpartition("\n")[2])
    except ValueError:
        return False
    return True


def with_pipes_params(task: Mapping[str, Any], session: dg.PipesSession) -> Dict[str, Any]:
    """``task`` carrying what its code starts Pipes from."""
    body = dict(task)
    (kind,) = [k for k in PIPES_TASKS if k in body]
    settings = dict(body[kind])
    if kind == "notebook_task":
        settings["base_parameters"] = {
            **(settings.get("base_parameters") or {}),
            **session.get_bootstrap_env_vars(),
        }
    else:
        arguments: List[str] = [
            part for pair in session.get_bootstrap_cli_arguments().items() for part in pair
        ]
        settings["parameters"] = [*(settings.get("parameters") or []), *arguments]
    body[kind] = settings
    return body
