"""SQL IO manager for Dagster assets backed by a SQL database.

This module ships a Dagster ``IOManager`` that lets ``@asset`` definitions
read and write pandas DataFrames against an arbitrary SQL database
(PostgreSQL, ClickHouse, MySQL, etc.). It is the SQL counterpart to the
S3-backed IO managers elsewhere in this package.

Data flow at a glance
---------------------
Reads use `connectorx <https://github.com/sfu-db/connector-x>`_ for its
parallel-bulk-read performance: connectorx pulls table data in chunks
across multiple connections and assembles the result as a pandas
DataFrame in one shot. Writes use ``pandas.DataFrame.to_sql`` (which goes
through SQLAlchemy under the hood) — connectorx itself is read-only.

Asset key to (schema, table) mapping
------------------------------------
Each Dagster asset has a key path like ``["sales", "customers"]``. The
SQL IO manager turns that path into a fully-qualified table identifier
through a small registry of "source resolver" functions:

  * The default resolver (``get_source_fn_default``) treats the first
    path segment as the schema name and joins remaining segments with
    underscores to form the table name.
  * Projects with non-standard naming conventions (CamelCase tables,
    different schema layouts, environment-prefixed table names, etc.)
    can register their own resolver via ``set_source_fn_for_asset_class``
    and reference it by name in ``SQLConfig.get_source_fn``.

The registry is module-level so a resolver registered at import time is
visible to every ``SQLIOManager`` instance in the process. This is
deliberate: a project typically has one naming convention shared
across many assets.

Mesh publishing
---------------
The IO manager implements the mesh-publishing protocol via
``SQLIOManager.physical_coordinates``: a remote domain broker (in the
mesh architecture) can ask the IO manager for the routing ticket needed
to read each asset, then expose the URN through the central gateway.
Only protocols the cortex data client knows how to read (PostgreSQL and
ClickHouse today) produce a ticket; other SQL dialects work fine for
Dagster's own IO but return ``None`` from ``physical_coordinates`` so
the broker skips them rather than silently advertising a backend the
client can't actually use.
"""

import json
import logging
from typing import Any, Callable, Dict, Mapping, Optional, Sequence, Tuple

import pandas as pd
import connectorx as cx
import dagster as dg
from dagster import (
    Config,
    ConfigurableIOManagerFactory,
    InputContext,
    IOManager,
    OutputContext,
)
from pydantic import Field

from dag_tools.io_managers.column_schema import add_column_schema
from dag_tools.io_managers.mesh_publishing import MeshPublishable
from dag_tools.utils.helper import ConfigureFromDict

logger = logging.getLogger(__name__)


# Module-level registry of asset-key-path resolvers, keyed by a short
# string name. Populated through ``set_source_fn_for_asset_class``.
# ``SQLConfig.get_source_fn`` references entries here by name; on IO
# manager construction the matching callable is looked up and replaces
# the default resolver for all assets bound to that IO manager.
_source_fns: Dict[str, Callable[[Sequence[str]], Optional[str]]] = {}


# Mapping from the URI scheme stored in ``SQLConfig.protocol`` to the
# ``source_type`` discriminator the cortex data client dispatches on.
# Two read paths are wired in the client today: PostgreSQL via ADBC,
# and ClickHouse via the clickhouse-connect Arrow path. When a new read
# path lands in the client, add the matching entry here so the IO
# manager will start publishing those assets through the broker; until
# then ``physical_coordinates`` returns ``None`` for unmapped protocols.
_DIALECT_TO_SOURCE_TYPE: Dict[str, str] = {
    "postgres": "postgres",
    "postgresql": "postgres",
    "clickhouse": "clickhouse",
}


class SchemaNotResolved(ValueError):
    """A Postgres target that names no schema."""


def _is_postgres(protocol: str) -> bool:
    # ``postgresql+psycopg2`` writes through SQLAlchemy to Postgres too.
    return protocol.split("+", 1)[0] in ("postgres", "postgresql")


def get_source_fn_default(path: Sequence[str]) -> str:
    """Default mapping from an asset key path to a ``schema.table`` string.

    The first path segment is treated as the schema name when the path
    has more than one segment; the remaining segments are joined with
    underscores to form the table name. A single-segment path is
    returned as the table name only — the SQL IO manager's configured
    ``schema_`` then fills in as the schema at write/read time.

    Examples::

        ["customers"]              -> "customers"
        ["sales", "customers"]     -> "sales.customers"
        ["sales", "raw", "events"] -> "sales.raw_events"
    """
    if len(path) > 1:
        schema = path[0]
        table = "_".join(path[1:])
        return f"{schema}.{table}"
    return path[0]


def get_source_fn_dlt(path: Sequence[str]) -> str:
    """Resolver for assets that dlt wrote: ``schema.table`` from the key's last two segments.

    dlt asset keys are ``["dlt", <dest database>, <dest schema>, <table>]``, with
    extra distinction segments after ``"dlt"`` when the key would otherwise equal
    its source's. The default resolver reads the first segment as the schema, which
    here is ``"dlt"``, so it would read a table dlt never wrote. This one takes the
    last two. A key with fewer than four segments (no database/schema) returns the
    table alone. Selected with ``get_source_fn: dlt``; a deployment can still
    replace it with ``set_source_fn_for_asset_class("dlt", ...)``.

    Examples::

        ["dlt", "warehouse", "landing", "orders"]         -> "landing.orders"
        ["dlt", "x", "warehouse", "landing", "orders"]    -> "landing.orders"
        ["orders"]                                        -> "orders"
    """
    if len(path) >= 4:
        return f"{path[-2]}.{path[-1]}"
    return path[-1]


_source_fns["dlt"] = get_source_fn_dlt


class SQLConfig(Config):
    """Connection configuration for ``SQLIOManager``.

    Attributes:
        protocol: SQL URI scheme — e.g. ``"postgres"``, ``"postgresql"``,
            ``"clickhouse"``, ``"mysql"``. Drives both the SQLAlchemy
            URI on the write path and the connectorx read path. Also
            determines whether the IO manager is mesh-publishable: only
            protocols in ``_DIALECT_TO_SOURCE_TYPE`` produce a routing
            ticket from ``physical_coordinates``.
        host: Database host or service name.
        port: Database port. ``None`` is allowed for cases where the
            URI shouldn't include an explicit port (some libpq configs).
        database: Target database / catalog name.
        schema_: Default schema for unqualified table references. The
            public field name is ``schema``; we use ``schema_`` because
            ``schema`` is reserved in Pydantic's own metadata. The
            ``Field(alias="schema")`` keeps the wire / config-file name
            as ``schema``.
        username: Database user.
        password: Database password. Redacted from log output by the
            IO manager's initializer.
        get_source_fn: Name of a resolver to look up in ``_source_fns``.
            ``None`` (the default) falls back to ``get_source_fn_default``.
        write_style: ``pandas.to_sql`` ``if_exists`` argument — one of
            ``"replace"``, ``"append"``, ``"fail"``.
    """

    protocol: str
    host: str
    port: Optional[int] = None
    database: str
    schema_: Optional[str] = Field(
        default=None, alias="schema", description="Default schema for unqualified tables."
    )
    username: str
    password: str
    get_source_fn: Optional[str] = None
    write_style: str = "replace"


class SQLIOManager(MeshPublishable, IOManager):
    """Dagster ``IOManager`` that materializes assets as rows in SQL tables.

    Each asset's key path maps to a (schema, table) pair through the
    resolver function selected by ``SQLConfig.get_source_fn``. On output,
    a pandas DataFrame is written via ``DataFrame.to_sql``; on input,
    the table is bulk-loaded via connectorx and returned as a new
    pandas DataFrame. Per-input metadata can drive column projection
    and row filtering at SELECT time — see ``load_input`` for the
    metadata keys.
    """

    def __init__(self, config: SQLConfig):
        self._config = config

        # Build the connection URI used by both connectorx (reads) and
        # SQLAlchemy under pandas.to_sql (writes). ``port`` is allowed
        # to be omitted; when it is, we leave it out of the URI rather
        # than emitting ``host:`` with an empty port.
        port = config.port if config.port is not None else ""
        host_port = f"{config.host}:{port}" if port != "" else config.host
        self._con = (
            f"{config.protocol}://{config.username}:{config.password}"
            f"@{host_port}/{config.database}"
        )

        self._default_schema = config.schema_

        # Resolve which source-name → ``schema.table`` function to use.
        # An empty / unknown key falls back to the default resolver so
        # mis-typed names degrade to a sensible default rather than
        # crashing at construction time.
        self._get_source_fn = _source_fns.get(
            config.get_source_fn or "", get_source_fn_default
        )
        self.write_style = config.write_style

        # Log the resolved connection with the password redacted so
        # operators can confirm host/db/user without leaking secrets to
        # log aggregators.
        logger.info(
            "SQLIOManager initialized with connection %s",
            self._con.replace(config.password, "*******"),
        )
        logger.info(
            "SQLIOManager source resolver: %s (%s)",
            config.get_source_fn or "default",
            self._get_source_fn.__module__,
        )

    def _split_source(self, source: str) -> Tuple[Optional[str], str]:
        """Split a resolver output (``"schema.table"``) into its parts.

        When the source contains no dot, the IO manager's configured
        default schema is used. Multi-dot identifiers (``db.schema.table``)
        keep the first segment as the schema and fold the rest back
        into the table name — this preserves the behavior expected by
        callers using fully-qualified three-part names.
        """
        cleaned = source.replace('"', "")
        parts = cleaned.split(".")
        if len(parts) == 1:
            return self._default_schema, parts[0]
        return parts[0], ".".join(parts[1:])

    def resolve_target(self, path: Sequence[str]) -> Tuple[Optional[str], str]:
        """The (schema, table) that ``path`` is read from, written to and advertised as.

        Postgres must resolve a schema: without one the server's ``search_path``
        would choose, so ``SchemaNotResolved`` is raised.
        """
        schema, table = self._split_source(self._get_source_fn(path))
        if _is_postgres(self._config.protocol) and not (schema or "").strip():
            raise SchemaNotResolved(
                f"SQL target for {json.dumps(list(path))} names no schema. "
                'Add "schema: <name>" under the io manager\'s config.'
            )
        return schema, table

    def handle_an_output(
        self, context: OutputContext, obj: pd.DataFrame, path: Sequence[str]
    ) -> None:
        """Write a single DataFrame to the table derived from ``path``.

        ``path`` is the asset key path (or, for partitioned assets, the
        partition key wrapped in a list — see ``handle_output``). It
        flows through ``resolve_target`` to produce the ``pandas.to_sql``
        ``schema`` / ``name`` arguments.
        """
        schema, table = self.resolve_target(path)
        obj.to_sql(
            name=table, schema=schema, con=self._con, if_exists=self.write_style
        )

    def handle_output(self, context: OutputContext, obj: Any) -> None:
        """Dagster output entry point.

        Dispatches by the output type:

          * ``None`` — assume the work has already been done out-of-band
            (e.g. a dbt model that wrote the table itself); nothing to
            do here.
          * ``pandas.DataFrame`` — single-table write. For partitioned
            assets, the partition key becomes the table name and the
            default schema applies; for unpartitioned assets, the asset
            key path flows through the source resolver.
          * ``Mapping`` — multi-table write. Each ``(path, DataFrame)``
            entry produces one table write, independently resolved.

        Any other object type is rejected — DataFrame-shaped data is the
        only contract this IO manager can write.
        """
        if obj is None:
            return
        if isinstance(obj, pd.DataFrame):
            if context.has_asset_partitions:
                path = [context.asset_partition_keys[0]]
            else:
                path = context.asset_key.path
            self.handle_an_output(context, obj, path)
            self._emit_output_metadata(context, obj)
            return
        if isinstance(obj, Mapping):
            for p, o in obj.items():
                self.handle_an_output(context, o, p)
            self._emit_output_metadata(context, obj)
            return
        raise ValueError(f"Unsupported object type {type(obj)} for SQLIOManager.")

    def _emit_output_metadata(self, context: OutputContext, obj: Any) -> None:
        """Publish the written table's platform and columns.

        This manager advertises its tables to the mesh through
        ``physical_coordinates``, so a consumer that finds one in the
        DataHub catalog should be able to see what it is and what shape it
        has. ``destination_name`` names the platform in THIS manager's
        vocabulary — the same source_type the mesh ticket carries — and
        the catalog sensor translates it into DataHub's naming. Without
        it, SQL assets registered under the ``unknown`` platform.

        Emitted once per output, after the writes: metadata can only be
        set once per output, so the multi-table case describes the first
        DataFrame rather than calling this per table.
        """
        metadata: Dict[str, Any] = {}

        source_type = _DIALECT_TO_SOURCE_TYPE.get(self._config.protocol)
        if source_type:
            # Only for dialects the mesh can actually route; claiming a
            # platform for one that has no client read path would put an
            # unreachable dataset in the catalog.
            metadata["destination_name"] = source_type

        add_column_schema(metadata, obj)
        if not metadata:
            return
        try:
            context.add_output_metadata(metadata)
        except Exception:
            # Never fail a write whose data already landed.
            pass

    def load_input(self, context: InputContext) -> pd.DataFrame:
        """Load a SQL table as a pandas DataFrame using connectorx.

        The asset key path flows through the configured source resolver
        to produce the ``FROM`` clause. Per-input metadata supports
        column projection and row filtering at SELECT time so the IO
        manager doesn't materialize unneeded data:

          * ``select`` — comma-separated column list (default ``"*"``).
          * ``where`` — SQL ``WHERE`` expression without the ``WHERE``
            keyword.

        Example asset usage::

            @asset(ins={"customers": AssetIn(metadata={
                "select": "id, name, region",
                "where": "region = 'US'",
            })})
            def us_customer_summary(customers: pd.DataFrame) -> pd.DataFrame:
                ...
        """
        metadata = context.definition_metadata or {}
        select = metadata.get("select", "*")
        where_clause = metadata.get("where")
        where = f"WHERE {where_clause}" if where_clause else ""
        path = context.asset_key.path
        schema, _ = self.resolve_target(path)
        source = self._get_source_fn(path)
        # An unqualified Postgres source would follow search_path. Quoted, as
        # to_sql quotes the schema it writes.
        if _is_postgres(self._config.protocol) and "." not in source:
            source = f'"{schema}".{source}'
        return cx.read_sql(
            query=f"SELECT {select} FROM {source} {where}", conn=self._con
        )

    def mesh_source_type(self, asset_key_path: Sequence[str]) -> str:
        """postgres or clickhouse, by dialect.

        A protocol absent from ``_DIALECT_TO_SOURCE_TYPE`` yields a value
        ``MeshPublishable`` does not recognise, so the asset is not advertised
        — the broker skips the URN rather than guessing a default backend. To
        publish a new protocol, add it to that table first.
        """
        return _DIALECT_TO_SOURCE_TYPE.get(self._config.protocol) or "unpublishable"

    def mesh_uri(self, asset_key_path: Sequence[str]) -> Optional[str]:
        """Mesh-publishing protocol (ADR-0001) — where this table lives."""
        source_type = _DIALECT_TO_SOURCE_TYPE.get(self._config.protocol)
        if not source_type:
            return None
        try:
            schema, table = self.resolve_target(asset_key_path)
        except SchemaNotResolved as exc:
            logger.warning(
                "not advertising %s: %s", json.dumps(list(asset_key_path)), exc
            )
            return None
        if source_type != "postgres":
            schema = schema or "public"

        # Mirror the connection-URI assembly used for the IO manager's
        # own read/write path so the broker advertises the same host
        # and port the IO manager would use internally.
        port = self._config.port if self._config.port is not None else ""
        # A host configured as ``user@host`` (or ``user:secret@host``) would
        # put userinfo in the advertised URI. The ticket names where the table
        # lives, never who wrote it (invincible-agent ADR-0044), so only the
        # part after the last ``@`` is advertised.
        host = self._config.host.rpartition("@")[2]
        host_port = f"{host}:{port}" if port != "" else host

        # The physical_uri layout below is what the cortex data client's
        # PostgreSQL / ClickHouse dispatchers parse — keep this format
        # in sync with those dispatchers if either side changes.
        return f"{source_type}://{host_port}/{schema}/{table}"

    def mesh_extra(self, asset_key_path: Sequence[str]) -> Dict[str, Any]:
        """Advertise ``mode`` and ``database``; never a credential.

        ``mint-role`` is the ADR-0044 matrix value for a backend the broker
        mints a per-request role for, which both SQL source types are. Like
        every ``mode`` it is the producer's claim, not the broker's decision.
        ``database`` is a coordinate: the Postgres minter reads it from the
        ticket's top level.
        """
        extra: Dict[str, Any] = {"mode": "mint-role"}
        if self._config.database:
            extra["database"] = self._config.database
        return extra


def set_source_fn_for_asset_class(
    asset_class: str,
    get_source_fn: Callable[[Sequence[str]], Optional[str]],
) -> None:
    """Register a source-path resolver under a name.

    Once registered, the resolver becomes selectable by setting
    ``SQLConfig.get_source_fn`` to the same ``asset_class`` string.
    Resolvers should be registered at module import time so they're
    available when Dagster builds the IO manager — registering after
    Dagster has already instantiated the IO manager has no effect on
    existing instances (each instance binds its resolver in ``__init__``).
    """
    logger.info(
        "SQLIOManager source resolver registered for %s: %s",
        asset_class,
        get_source_fn.__module__,
    )
    _source_fns[asset_class] = get_source_fn


class ConfigurableSQLIOManager(ConfigurableIOManagerFactory, ConfigureFromDict):
    """Dagster-native factory that constructs ``SQLIOManager`` from config.

    Used in ``Definitions(resources={...})`` to wire the IO manager
    against a ``SQLConfig`` populated from Dagster's run config or a
    plain dictionary (via ``ConfigureFromDict``).
    """

    config: SQLConfig

    @classmethod
    def configure(cls, config: Mapping[str, Any]) -> "ConfigurableSQLIOManager":
        """Construct from a plain dict — used by ``ConfigureFromDict`` callers."""
        return cls.model_validate(config)

    def create_io_manager(self, context) -> SQLIOManager:
        return SQLIOManager(self.config)

    def physical_coordinates(
        self, asset_key_path: Sequence[str]
    ) -> Optional[Dict[str, Any]]:
        """Mesh-publishing protocol — delegates to :class:`SQLIOManager`.

        This has to live on the FACTORY, not only on ``SQLIOManager``.
        The domain broker looks up the object registered in
        ``Definitions(resources=...)`` and checks it for
        ``physical_coordinates``; that object is this factory, so with the
        method only on the inner manager the check failed and every SQL
        asset silently fell through to the broker's placeholder ticket
        (host ``db.local``) — a routing entry that resolves to nothing.

        Delegating is cheap here: ``SQLIOManager.__init__`` only assembles
        a connection URI string and picks a resolver function; it opens no
        connection. Unlike the Delta factory, which computes its ticket
        from config because building that IO manager creates filesystems.
        """
        return self.create_io_manager(None).physical_coordinates(asset_key_path)


_CONNECTION_FIELDS = ("host", "database", "username", "password")

# The path a partitioned asset is written under is its partition key, a bare
# name; the walk resolves this stand-in through the same resolver.
_PARTITION_STAND_IN = "partition"


def _target_only_config(resource: Any) -> Optional[SQLConfig]:
    """The ``SQLConfig`` of a SQL io manager ``resource``, else None.

    ``resource`` is either the factory (``Definitions(resources=...)``) or the
    definition Dagster wraps it in (an asset's own ``resource_defs``), whose
    config is kept as its default config. Connection settings are replaced by
    placeholders: an ``EnvVar`` cannot be read at load, and no target depends
    on them. Raises if a SQL io manager's config cannot be read.
    """
    placeholders = {name: "unused" for name in _CONNECTION_FIELDS}
    if isinstance(resource, ConfigurableSQLIOManager):
        return resource.config.model_copy(update=placeholders)
    cls = getattr(resource, "_configurable_resource_cls", None)
    if not (isinstance(cls, type) and issubclass(cls, ConfigurableSQLIOManager)):
        return None
    raw = dict(resource.config_schema.default_value["config"])
    raw.update(placeholders)
    return SQLConfig.model_validate(raw)


def check_sql_targets(defs: dg.Definitions) -> None:
    """Refuse, at load, every asset whose Postgres target resolves no schema.

    Raises one ``SchemaNotResolved`` listing all of them. A partitioned asset
    is written under its partition key, a bare name, so it needs ``schema:``.

    ``project_defs`` and the grist ingest component call this. A deployment
    that builds its own ``Definitions`` and does not call it is refused at
    the first write instead, and nothing is written.

    Not walked: a source asset this io manager reads is refused at its first
    read, and an op output is refused at its write (asset outputs only).
    """
    resources = defs.resources or {}
    managers: Dict[int, SQLIOManager] = {}
    failures = []
    for assets_def in defs.assets or []:
        if not isinstance(assets_def, dg.AssetsDefinition):
            continue
        for key in sorted(assets_def.keys, key=lambda k: list(k.path)):
            name = json.dumps(list(key.path))
            try:
                io_key = assets_def.get_io_manager_key_for_asset_key(key)
            except Exception as exc:  # noqa: BLE001 - unmappable is a refusal
                failures.append(
                    # The type only, as below.
                    f"asset {name}: no io manager key could be found ({type(exc).__name__}).")
                continue
            resource = assets_def.resource_defs.get(io_key, resources.get(io_key))
            try:
                config = _target_only_config(resource)
            except Exception as exc:  # noqa: BLE001 - unreadable is a refusal
                failures.append(
                    f'asset {name}: the config of its SQL io manager "{io_key}" '
                    # The type only: a validation error quotes its input, a password included.
                    f"could not be read ({type(exc).__name__})."
                )
                continue
            if config is None or not _is_postgres(config.protocol):
                continue
            path = [_PARTITION_STAND_IN] if assets_def.partitions_def is not None else key.path
            try:
                if id(resource) not in managers:
                    managers[id(resource)] = SQLIOManager(config)
                managers[id(resource)].resolve_target(path)
                resolved = True
            except SchemaNotResolved:
                resolved = False
            if not resolved:
                failures.append(
                    f'asset {name}: its Postgres io manager "{io_key}" names no schema. '
                    'Add "schema: <name>" under that io manager\'s config.'
                )
    if failures:
        raise SchemaNotResolved("\n".join(failures))
