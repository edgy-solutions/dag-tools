"""``AirbyteComponent``: an Airbyte instance's destination tables as Dagster assets.

Each stream is one asset, read through an IO manager registered under its
connection's resource key. With ``assets_as_sources`` (the default) the assets
are external, because Airbyte runs its own schedule; without it, one multi-asset
per connection runs the sync.

The API is asked once, when the code location loads. Run workers reuse what that
load recorded, so an Airbyte outage does not fail runs already launched.
"""
from __future__ import annotations

import importlib
import logging
import os
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Union

from dagster import AssetIn, AssetKey, AssetsDefinition, AssetSpec, Definitions, EnvVar, MaterializeResult, multi_asset
from dagster.components import Component, ComponentLoadContext
from dagster.components.resolved.base import Resolvable
from dagster.components.resolved.model import Model

from dag_tools.components.airbyte.catalog import Catalog, Connection, Table, resolve_source
from dag_tools.components.airbyte.client import AirbyteClient, AirbyteSnapshot
from dag_tools.components.airbyte.schema import AirbyteSpec, env_token
from dag_tools.io_managers.sql import ConfigurableSQLIOManager, SQLConfig, set_source_fn_for_asset_class
from dag_tools.utils.credentials import CredentialProvider, register_credential_provider

logger = logging.getLogger(__name__)

KeyLike = Union[AssetKey, Sequence[str]]


def load_snapshot(spec: AirbyteSpec) -> AirbyteSnapshot:
    """The instance's state: fetched when the location initializes, reused in its runs."""
    # The same (private) module dagster's own integrations load their state through.
    from dagster._core.definitions.definitions_load_context import DefinitionsLoadContext, DefinitionsLoadType

    context = DefinitionsLoadContext.get()
    if context.load_type == DefinitionsLoadType.RECONSTRUCTION:
        recorded = context.reconstruction_metadata.get(spec.state_key)
        if recorded is not None:
            context.add_to_pending_reconstruction_metadata(spec.state_key, recorded)
            return AirbyteSnapshot.model_validate_json(recorded)
    snapshot = AirbyteClient(spec).fetch_snapshot()
    context.add_to_pending_reconstruction_metadata(spec.state_key, snapshot.model_dump_json())
    return snapshot


@dataclass(frozen=True)
class Login:
    """Where a destination's login comes from: variable names, never values."""

    username: Optional[str]
    username_env: Optional[str]
    password_env: str
    found: bool

    @property
    def username_value(self) -> Optional[str]:
        return os.getenv(self.username_env) if self.username_env else self.username

    @property
    def password_value(self) -> Optional[str]:
        return os.getenv(self.password_env)


def find_login(spec: AirbyteSpec, connection: Connection) -> Login:
    """The first credentials entry whose variables are all set.

    With none set, the login still names a variable, so a run fails saying which
    one is missing. Definitions load either way: assets exist without credentials.
    """
    destination = connection.snapshot.destination
    names = {
        "database": env_token(destination.database),
        "username": env_token(destination.username),
        "host": env_token(destination.host),
        "connection": env_token(connection.snapshot.name),
    }
    tried: List[str] = []
    for entry in spec.credentials:
        password_env = entry.password_env.format(**names)
        username_env = entry.username_env.format(**names) if entry.username_env else None
        if os.getenv(password_env) and (username_env is None or os.getenv(username_env)):
            return Login(destination.username, username_env, password_env, found=True)
        tried.append(" + ".join(n for n in (username_env, password_env) if n))
    logger.warning(
        "no credentials in the environment for Airbyte connection %r; set one of: %s",
        connection.snapshot.name,
        ", ".join(tried),
    )
    return Login(destination.username, None, spec.credentials[0].password_env.format(**names), found=False)


def build_io_manager(spec: AirbyteSpec, connection: Connection) -> Optional[Any]:
    """The IO manager for a connection's destination; ``None`` when it cannot have one."""
    block, destination = connection.block, connection.snapshot.destination
    if block.io_manager:
        module, _, attribute = block.io_manager.partition(":")
        return getattr(importlib.import_module(module), attribute)(connection.snapshot)
    if not block.protocol:
        return None
    login = find_login(spec, connection)
    username = EnvVar(login.username_env) if login.username_env else login.username
    if not (destination.host and destination.database and username):
        logger.warning(
            "connection %r has no host, database or username in its %s destination; no IO manager",
            connection.snapshot.name,
            destination.type,
        )
        return None
    return ConfigurableSQLIOManager(
        config=SQLConfig(
            protocol=block.protocol,
            host=destination.host,
            port=destination.port,
            database=destination.database,
            schema=destination.schema_name or block.default_schema,
            username=username,
            password=EnvVar(login.password_env),
            get_source_fn=spec.source_resolver_names[0],
        )
    )


class AirbyteProject(CredentialProvider):
    """An instance's assets and resources, and the lookups other code makes on them."""

    def __init__(self, spec: AirbyteSpec, snapshot: AirbyteSnapshot):
        super().__init__(spec.key_prefix)
        self.spec = spec
        self.catalog = Catalog(spec, snapshot)
        self.catalog.register_sources()
        # Registered before any IO manager is built: one binds its resolver when
        # it is made, and an unknown name falls back to the default silently.
        for name in spec.source_resolver_names:
            set_source_fn_for_asset_class(name, resolve_source)
        register_credential_provider(self)
        self.resources: Dict[str, Any] = {}
        for key, connection in self.catalog.connections.items():
            manager = build_io_manager(spec, connection)
            if manager is not None:
                self.resources[key] = manager
        self.assets: List[Union[AssetSpec, AssetsDefinition]] = self._build_assets()

    # -- definitions ---------------------------------------------------------

    def definitions(self) -> Definitions:
        return Definitions(assets=self.assets, resources=self.resources)

    def _build_assets(self) -> List[Union[AssetSpec, AssetsDefinition]]:
        assets: List[Union[AssetSpec, AssetsDefinition]] = []
        for connection, tables in self.catalog.emitted():
            specs = [self._asset_spec(connection, table) for table in tables]
            # Airbyte refuses to sync an inactive connection; its tables are still there.
            if self.spec.assets_as_sources or not connection.snapshot.active:
                assets.extend(specs)
            else:
                assets.append(_sync_asset(self.spec, connection, specs))
        return assets

    def _asset_spec(self, connection: Connection, table: Table) -> AssetSpec:
        metadata: Dict[str, Any] = {
            "dagster/table_name": table.source,
            "airbyte/connection_id": connection.snapshot.id,
            "airbyte/connection_name": connection.snapshot.name,
        }
        # A key with no resource behind it fails the whole location once anything loads the asset.
        if connection.key in self.resources:
            metadata["dagster/io_manager_key"] = connection.key
        single = len(connection.tables) == 1
        return AssetSpec(
            AssetKey(list(table.path)),
            metadata=metadata,
            kinds={"airbyte", connection.block.kind} if connection.block.kind else {"airbyte"},
            group_name=self.spec.default_group if single else connection.key,
        )

    # -- lookups -------------------------------------------------------------

    def get_airbyte_resources(self, config: Optional[Mapping[str, Any]] = None) -> Dict[str, Any]:
        """``config`` plus one IO manager per connection, in a new dict."""
        return {**(config or {}), **self.resources}

    def get_dest_resources(self, destinations: Iterable[str], config: Optional[Mapping[str, Any]] = None,
                           key: Optional[KeyLike] = None) -> Dict[str, Any]:
        """``config`` plus the IO managers named, or the one behind ``key`` under the first name."""
        out = dict(config or {})
        for name in destinations:
            if key is not None:
                connection = self._connection_for(key)
                if connection is not None and connection.key in self.resources:
                    out[name] = self.resources[connection.key]
                break
            if name in self.resources:
                out[name] = self.resources[name]
        return out

    def get_asset_key(self, key: str, stream: str) -> Optional[AssetKey]:
        """A stream's asset key in connection ``key``, else the connection's first."""
        connection = self.catalog.connections.get(key)
        if connection is None or not connection.tables:
            return None
        match = next((t for t in connection.tables if t.stream.name == stream), connection.tables[0])
        return AssetKey(list(match.path))

    def get_ins(self, key: str) -> Dict[str, AssetIn]:
        """``ins`` for an asset that reads every table of connection ``key``."""
        # Without `key`, dagster would derive the upstream key from the argument name.
        return {
            t.table: AssetIn(key=AssetKey(list(t.path)), input_manager_key=key)
            for t in self.catalog.connections[key].tables
        }

    def get_config(self, key: AssetKey) -> Optional[Dict[str, Any]]:
        """``CredentialProvider``: the destination behind an asset, credentials resolved."""
        return self.get_dest_config(key)

    def get_dest_config(self, key: KeyLike) -> Optional[Dict[str, Any]]:
        connection = self._connection_for(key)
        if connection is None:
            return None
        destination = connection.snapshot.destination
        login = find_login(self.spec, connection)
        return {
            "resource": destination.type.lower(),
            "host": destination.host,
            "port": destination.port,
            "database": destination.database,
            "username": login.username_value,
            "password": login.password_value,
        }

    def _connection_for(self, key: KeyLike) -> Optional[Connection]:
        path = key.path if isinstance(key, AssetKey) else key
        return self.catalog.by_path.get(tuple(path))


def _sync_asset(spec: AirbyteSpec, connection: Connection, specs: List[AssetSpec]) -> AssetsDefinition:
    """One multi-asset that runs a connection's sync. A factory, so nothing here is read as an input."""
    connection_id = connection.snapshot.id

    @multi_asset(name=f"{spec.key_prefix}_sync_{connection.key}", specs=specs, can_subset=False)
    def _sync():
        details = AirbyteClient(spec).sync_and_poll(connection_id)
        job = details["job"]
        for asset_spec in specs:
            yield MaterializeResult(
                asset_key=asset_spec.key,
                metadata={"airbyte/job_id": job["id"], "airbyte/job_status": job["status"]},
            )

    return _sync


class AirbyteComponent(Component, Resolvable, Model):
    """Expose an Airbyte instance's destination tables as assets, or run its syncs."""

    host: str
    """Airbyte's host, without a scheme."""

    port: Optional[Union[int, str]] = None
    use_https: bool = False

    username: Optional[str] = None
    """Basic auth for the API."""

    password: Optional[str] = None
    request_additional_params: Dict[str, Any] = {}
    """Passed to every API request (`headers`, `auth`, `verify`, `cert`, `proxies`)."""

    request_timeout: float = 15
    request_max_retries: int = 3
    request_retry_delay: float = 0.25

    assets_as_sources: bool = True
    """True: external assets. False: one multi-asset per connection that runs the sync."""

    workspaces: List[str] = []
    """Workspace names to read; empty reads all."""

    inclusions: List[str] = []
    """Connection names that emit assets; when set, `exclusions` is not consulted."""

    exclusions: List[str] = []
    key_prefix: str = "airbyte"
    default_group: str = "airbyte"
    """Group for connections of one table; larger ones get a group of their own."""

    final_tables: bool = False
    """True when the server writes final tables without a normalization operation."""

    destinations: Dict[str, Any] = {}
    """Per destination type: `protocol`, `kind`, `default_schema`, `io_manager`,
    `io_manager_fields`, `emit_assets`. Extends the defaults; null drops one."""

    credentials: Optional[List[Dict[str, str]]] = None
    """Ordered `password_env` / `username_env` name templates; the first fully set wins."""

    source_resolver_names: List[str] = ["airbyte"]
    """Names the key-to-table resolver is registered under, for `SQLConfig.get_source_fn`."""

    poll_interval: float = 10
    poll_timeout: Optional[float] = None

    def build_defs(self, context: Optional[ComponentLoadContext]) -> Definitions:
        attrs = {name: getattr(self, name) for name in type(self).model_fields}
        return build_airbyte_defs(AirbyteSpec.from_attributes(**attrs))


def build_airbyte_project(spec: AirbyteSpec) -> AirbyteProject:
    """Assets, resources and lookups for one spec, for a hand-written ``Definitions``."""
    return AirbyteProject(spec, load_snapshot(spec))


def build_airbyte_defs(spec: AirbyteSpec) -> Definitions:
    """The definitions for one spec; the component's body, callable from Python."""
    return build_airbyte_project(spec).definitions()


__all__ = [
    "AirbyteComponent",
    "AirbyteProject",
    "build_airbyte_defs",
    "build_airbyte_project",
    "load_snapshot",
]
