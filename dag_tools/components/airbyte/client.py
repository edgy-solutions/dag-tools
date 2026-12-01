"""A small client for the Airbyte configuration API (``/api/v1``), and the snapshot it yields.

Plain ``requests``, so ``dagster_airbyte`` is not a dependency. The snapshot is an
allow-list: it is stored with the code location, so a destination's secrets never
enter it.
"""
from __future__ import annotations

import logging
import time
from typing import Any, Dict, Iterable, List, Mapping, Optional

import requests
from pydantic import BaseModel, Field

from dag_tools.components.airbyte.schema import AirbyteSpec

logger = logging.getLogger(__name__)

_TERMINAL_FAILURES = frozenset({"failed", "cancelled", "error"})


class AirbyteApiError(RuntimeError):
    """The Airbyte API refused a request or could not be reached."""


class AirbyteSyncError(RuntimeError):
    """A sync ended in anything but success."""


class StreamSnapshot(BaseModel):
    name: str
    namespace: Optional[str] = None


class DestinationSnapshot(BaseModel):
    id: str
    type: str
    host: Optional[str] = None
    port: Optional[int] = None
    database: Optional[str] = None
    schema_name: Optional[str] = None
    username: Optional[str] = None
    extra: Dict[str, Any] = Field(default_factory=dict)


class ConnectionSnapshot(BaseModel):
    id: str
    name: str
    workspace: str
    prefix: str = ""
    active: bool = True
    namespace_definition: Optional[str] = None
    namespace_format: Optional[str] = None
    normalized: bool = False
    streams: List[StreamSnapshot] = Field(default_factory=list)
    destination: DestinationSnapshot


class AirbyteSnapshot(BaseModel):
    connections: List[ConnectionSnapshot] = Field(default_factory=list)


def _merge(base: Mapping[str, Any], extra: Mapping[str, Any]) -> Dict[str, Any]:
    out = dict(base)
    for key, value in extra.items():
        if isinstance(value, Mapping) and isinstance(out.get(key), Mapping):
            out[key] = _merge(out[key], value)
        else:
            out[key] = value
    return out


class AirbyteClient:
    """The handful of configuration API calls the component needs."""

    def __init__(self, spec: AirbyteSpec):
        self._spec = spec
        self._extra = dict(spec.request_additional_params)
        # YAML has no tuple, and requests accepts a pair only as one.
        if isinstance(self._extra.get("auth"), list):
            self._extra["auth"] = tuple(self._extra["auth"])
        if spec.username is not None:
            self._extra.setdefault("auth", (spec.username, spec.password or ""))

    def request(
        self, endpoint: str, data: Optional[Mapping[str, Any]] = None, *, retry: bool = True
    ) -> Dict[str, Any]:
        """POST ``data``. Connection errors, 429 and 5xx are retried; other 4xx are not."""
        url = self._spec.api_base_url + endpoint
        args: Dict[str, Any] = {
            "headers": {"accept": "application/json"},
            "timeout": self._spec.request_timeout,
        }
        if data:
            args["json"] = dict(data)
        args = _merge(args, self._extra)

        attempt = 0
        while True:
            attempt += 1
            try:
                response = requests.request("POST", url, **args)
                if response.status_code == 204:
                    return {}
                response.raise_for_status()
                return response.json()
            except requests.RequestException as exc:
                status = getattr(getattr(exc, "response", None), "status_code", None)
                permanent = status is not None and status < 500 and status != 429
                if permanent or not retry or attempt > self._spec.request_max_retries:
                    raise AirbyteApiError(
                        f"Airbyte API {endpoint} failed after {attempt} attempt(s): {exc}"
                    ) from exc
                logger.warning("Airbyte API %s failed (attempt %d): %s", endpoint, attempt, exc)
                time.sleep(self._spec.request_retry_delay)

    # -- discovery -----------------------------------------------------------

    def fetch_snapshot(self) -> AirbyteSnapshot:
        destinations: Dict[str, DestinationSnapshot] = {}
        operations: Dict[str, bool] = {}
        wanted = set(self._spec.workspaces)
        seen_workspaces = set()
        connections: List[ConnectionSnapshot] = []
        for workspace in self.request("/workspaces/list").get("workspaces", []):
            seen_workspaces.add(workspace["name"])
            if wanted and workspace["name"] not in wanted:
                continue
            listed = self.request("/connections/list", {"workspaceId": workspace["workspaceId"]})
            for raw in listed.get("connections", []):
                if raw.get("status") == "deprecated":  # Airbyte's word for deleted
                    continue
                destination_id = raw["destinationId"]
                if destination_id not in destinations:
                    destinations[destination_id] = self._destination(destination_id)
                connections.append(
                    ConnectionSnapshot(
                        id=raw["connectionId"],
                        name=raw["name"],
                        workspace=workspace["name"],
                        prefix=raw.get("prefix") or "",
                        active=raw.get("status", "active") == "active",
                        namespace_definition=raw.get("namespaceDefinition"),
                        namespace_format=raw.get("namespaceFormat"),
                        normalized=self._normalized(raw.get("operationIds") or [], operations),
                        streams=_streams((raw.get("syncCatalog") or {}).get("streams") or []),
                        destination=destinations[destination_id],
                    )
                )
        for name in sorted(wanted - seen_workspaces):
            logger.warning("workspace %r is configured but Airbyte has no workspace of that name", name)
        # The API promises no order, and a disambiguated resource key must not move between loads.
        connections.sort(key=lambda c: (c.name, c.id))
        return AirbyteSnapshot(connections=connections)

    def _destination(self, destination_id: str) -> DestinationSnapshot:
        raw = self.request("/destinations/get", {"destinationId": destination_id})
        kind = raw["destinationName"]
        block = self._spec.destinations.get(kind)
        if block is None:
            # Nothing of a type we do not read is worth storing.
            return DestinationSnapshot(id=destination_id, type=kind)
        config = raw.get("connectionConfiguration") or {}
        return DestinationSnapshot(
            id=destination_id,
            type=kind,
            host=config.get("host"),
            port=config.get("port"),
            database=config.get("database"),
            schema_name=config.get("schema"),
            username=config.get("username"),
            extra={f: config[f] for f in block.io_manager_fields if f in config},
        )

    def _normalized(self, operation_ids: Iterable[str], cache: Dict[str, bool]) -> bool:
        """True when ANY operation normalizes; the first is not special."""
        for operation_id in operation_ids:
            if operation_id not in cache:
                raw = self.request("/operations/get", {"operationId": operation_id})
                operator = raw.get("operatorConfiguration") or {}
                cache[operation_id] = operator.get("operatorType") == "normalization"
            if cache[operation_id]:
                return True
        return False

    # -- syncing -------------------------------------------------------------

    def sync_and_poll(self, connection_id: str) -> Dict[str, Any]:
        """Run one sync to its end. The job is cancelled if we stop waiting for it."""
        # Not retried: a lost response would otherwise start a second sync.
        started = self.request("/connections/sync", {"connectionId": connection_id}, retry=False)
        job_id = started["job"]["id"]
        timeout = self._spec.poll_timeout
        deadline = None if timeout is None else time.monotonic() + timeout
        finished = False
        try:
            while True:
                details = self.request("/jobs/get", {"id": job_id})
                status = details["job"]["status"]
                if status == "succeeded":
                    finished = True
                    return details
                if status in _TERMINAL_FAILURES:
                    finished = True
                    raise AirbyteSyncError(f"Airbyte job {job_id} ended as {status}")
                if deadline is not None and time.monotonic() > deadline:
                    raise AirbyteSyncError(f"Airbyte job {job_id} was still {status} after {timeout}s")
                time.sleep(self._spec.poll_interval)
        finally:
            if not finished:
                try:
                    self.request("/jobs/cancel", {"id": job_id})
                except Exception:
                    # The reason we stopped waiting is the error worth raising.
                    logger.exception("could not cancel Airbyte job %s", job_id)


def _streams(raw_streams: Iterable[Mapping[str, Any]]) -> List[StreamSnapshot]:
    """The catalog's streams, less any explicitly deselected."""
    out = []
    for item in raw_streams:
        if (item.get("config") or {}).get("selected") is False:
            continue
        stream = item["stream"]
        out.append(StreamSnapshot(name=stream["name"], namespace=stream.get("namespace") or None))
    return out


__all__ = [
    "AirbyteApiError",
    "AirbyteClient",
    "AirbyteSnapshot",
    "AirbyteSyncError",
    "ConnectionSnapshot",
    "DestinationSnapshot",
    "StreamSnapshot",
]
