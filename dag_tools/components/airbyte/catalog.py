"""From a snapshot of an Airbyte instance to asset keys, tables and resource keys. No I/O."""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

from dag_tools.components.airbyte.client import AirbyteSnapshot, ConnectionSnapshot, StreamSnapshot
from dag_tools.components.airbyte.schema import AirbyteSpec, DestinationBlock
from dag_tools.utils.translation_registry import AssetNormalizationRegistry

logger = logging.getLogger(__name__)

RAW_SEGMENT = "raw"
RAW_TABLE_PREFIX = "_airbyte_raw_"

# Leading key segments that say who wrote the table, not where it is.
_SOURCE_PREFIXES = frozenset({"airbyte", "dbt", "dlt"})

Path = Tuple[str, ...]

# Every table this process has discovered, by asset key path. A path alone cannot
# say whether its parts are a database, a schema or a prefix, so the resolver
# looks the answer up and parses only what it has never seen.
_KNOWN_SOURCES: Dict[Path, str] = {}


def resource_key_for(connection_name: str) -> str:
    """The resource key a connection's IO manager is registered under."""
    return re.sub(r"[^a-z0-9]+", "_", connection_name.lower())


def resolve_source(path: Sequence[str]) -> Optional[str]:
    """``SQLConfig.get_source_fn``: an asset key path as ``schema.table``."""
    parts = list(path)
    known = _KNOWN_SOURCES.get(tuple(parts))
    if known is not None:
        return known
    raw = False
    if len(parts) > 1 and parts[0] in _SOURCE_PREFIXES:
        parts = parts[1:]
        if len(parts) > 1 and parts[0] == RAW_SEGMENT:
            raw, parts = True, parts[1:]
    if len(parts) > 2:  # a database, which the connection already names
        parts = parts[1:]
    schema, names = (parts[0], parts[1:]) if len(parts) > 1 else (None, parts)
    if not names:
        return None
    table = (RAW_TABLE_PREFIX if raw else "") + "_".join(names)
    return f"{schema}.{table}" if schema else table


@dataclass(frozen=True)
class Table:
    """One stream as it lands in the destination."""

    stream: StreamSnapshot
    path: Path
    """The asset key."""
    lookup_paths: Tuple[Path, ...]
    """Every path this table's credentials answer to (the final and the raw spelling)."""
    table: str
    sources: Dict[Path, str] = field(hash=False, default_factory=dict)
    relations: Tuple[Tuple[str, str, str], ...] = ()
    """The physical ``(database, schema, table)`` names the stream is written to."""

    @property
    def source(self) -> str:
        return self.sources[self.path]


@dataclass(frozen=True)
class Connection:
    """One connection, under the resource key it is registered by."""

    key: str
    snapshot: ConnectionSnapshot
    block: DestinationBlock
    tables: Tuple[Table, ...]
    selected: bool

    @property
    def emits_assets(self) -> bool:
        return self.selected and self.block.emit_assets


def destination_schema(connection: ConnectionSnapshot, stream: StreamSnapshot, block: DestinationBlock) -> Optional[str]:
    """The schema Airbyte writes a stream to; ``None`` when the destination has none."""
    default = connection.destination.schema_name or block.default_schema
    if connection.namespace_definition == "customformat":
        namespace = (connection.namespace_format or "").replace("${SOURCE_NAMESPACE}", stream.namespace or "")
        return namespace or default
    if connection.namespace_definition == "source":
        return stream.namespace or default
    return default


def _path(spec: AirbyteSpec, connection: ConnectionSnapshot, stream: StreamSnapshot, schema: Optional[str],
          normalized: bool) -> Path:
    parts = [
        spec.key_prefix,
        None if normalized else RAW_SEGMENT,
        connection.destination.database,
        schema,
        connection.prefix,
        stream.name,
    ]
    return tuple(p for p in parts if p)


def _table(spec: AirbyteSpec, connection: ConnectionSnapshot, stream: StreamSnapshot, block: DestinationBlock) -> Table:
    schema = destination_schema(connection, stream, block)
    # Airbyte concatenates the prefix verbatim, so its own underscore is the only one.
    final = f"{connection.prefix}{stream.name}"
    # Where there is no schema level, the database plays it.
    qualifier = schema or connection.destination.database
    dot = f"{qualifier}." if qualifier else ""
    normalized = connection.normalized or spec.final_tables

    raw_path = _path(spec, connection, stream, schema, normalized=False)
    sources = {raw_path: f"{dot}{RAW_TABLE_PREFIX}{final}"}
    path = raw_path
    if normalized:
        path = _path(spec, connection, stream, schema, normalized=True)
        sources[path] = f"{dot}{final}"
    database = (connection.destination.database or "") if schema else ""
    names = [f"{RAW_TABLE_PREFIX}{final}"] + ([final] if normalized else [])
    relations = tuple((database, qualifier or "", name) for name in names)
    return Table(stream=stream, path=path, lookup_paths=tuple(sources), table=final, sources=sources,
                 relations=relations)


class Catalog:
    """The connections an instance has, keyed and filtered the way a spec asks."""

    def __init__(self, spec: AirbyteSpec, snapshot: AirbyteSnapshot):
        self.spec = spec
        self.connections: Dict[str, Connection] = {}
        self.by_path: Dict[Path, Connection] = {}
        self._warn_unknown_selection(snapshot.connections)
        for raw in snapshot.connections:
            block = spec.destinations.get(raw.destination.type)
            if block is None:
                logger.warning("no destination entry for %r; connection %r is skipped", raw.destination.type, raw.name)
                continue
            connection = Connection(
                key=self._unique_key(raw),
                snapshot=raw,
                block=block,
                tables=tuple(_table(spec, raw, stream, block) for stream in raw.streams),
                selected=self._selected(raw.name),
            )
            self.connections[connection.key] = connection
            for table in connection.tables:
                for path in table.lookup_paths:
                    self.by_path.setdefault(path, connection)

    def _selected(self, name: str) -> bool:
        if self.spec.inclusions:
            return name in self.spec.inclusions
        return name not in self.spec.exclusions

    def _warn_unknown_selection(self, connections: Iterable[ConnectionSnapshot]) -> None:
        names = {c.name for c in connections}
        for name in self.spec.inclusions + self.spec.exclusions:
            if name not in names:
                logger.warning("connection %r is named in inclusions/exclusions but does not exist", name)

    def _unique_key(self, raw: ConnectionSnapshot) -> str:
        key = resource_key_for(raw.name)
        if key not in self.connections:
            return key
        # Two names can fold to one key; each connection keeps its own manager.
        unique = f"{key}_{resource_key_for(raw.id)}"
        logger.warning("connection %r shares resource key %r; registered as %r", raw.name, key, unique)
        return unique

    def register_sources(self) -> None:
        for connection in self.connections.values():
            for table in connection.tables:
                _KNOWN_SOURCES.update(table.sources)
        # The registry keeps the latest, so a connection that emits its assets goes last.
        for connection in sorted(self.connections.values(), key=lambda c: c.emits_assets):
            for table in connection.tables:
                for relation in table.relations:
                    AssetNormalizationRegistry.register_table(*relation, key=table.path)

    def emitted(self) -> List[Tuple[Connection, List[Table]]]:
        """Connections that emit assets, each asset key owned by exactly one."""
        seen: Set[Path] = set()
        out = []
        for connection in self.connections.values():
            if not connection.emits_assets:
                continue
            tables = []
            for table in connection.tables:
                if table.path in seen:
                    continue
                seen.add(table.path)
                tables.append(table)
            if tables:
                out.append((connection, tables))
        return out


__all__ = ["Catalog", "Connection", "Table", "destination_schema", "resolve_source", "resource_key_for"]
