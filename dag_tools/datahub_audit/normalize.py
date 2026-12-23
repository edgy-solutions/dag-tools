"""Per-platform name normalization: the behaviour contract of the audit.

Describes; judges nothing. Env is NOT part of the group key.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, List, Optional, Tuple

if TYPE_CHECKING:
    from dag_tools.datahub_audit.audit import DatasetRecord

# Three-part SQL platforms: ``database.schema.table``; the first segment is
# dropped when there are three or more segments.
DROP_DATABASE = frozenset(
    {"postgres", "mssql", "snowflake", "redshift", "dbt", "databricks", "oracle", "trino", "presto"}
)

# The contract says ClickHouse keeps its database: ``shop.orders`` and
# ``crm.orders`` are different tables.
KEEP_DATABASE = frozenset({"clickhouse"})

# Copied from dag_tools.components.datahub_lineage.platforms.FILESYSTEM_PLATFORMS
# (importing that module pulls in Dagster). Path layouts: all segments kept.
FILESYSTEM_PLATFORMS = (
    "s3", "gcs", "hdfs", "adlsGen2", "adlsGen1", "file", "abs", "filesystem",
)

# Any platform in neither set keeps every segment (conservative: fewer false groups).


def normalized_name(platform: str, name: str, instance: Optional[str]) -> str:
    if instance:
        low = name.lower()
        for sep in (".", "/"):
            prefix = instance.lower() + sep
            if low.startswith(prefix):
                name = name[len(prefix):]
                break
    name = name.lower()
    if platform.lower() in DROP_DATABASE:
        parts = name.split(".")
        if len(parts) >= 3:
            name = ".".join(parts[1:])
    return name


def group_key(platform: str, name: str, instance: Optional[str]) -> Tuple[str, str]:
    return (platform, normalized_name(platform, name, instance))


def _drop_db(platform: str, name: str) -> str:
    if platform.lower() in DROP_DATABASE:
        parts = name.split(".")
        if len(parts) >= 3:
            return ".".join(parts[1:])
    return name


def differences(urns: "List[DatasetRecord]") -> List[str]:
    found = set()
    for i, a in enumerate(urns):
        for b in urns[i + 1:]:
            if a.env != b.env:
                found.add("env")
            if a.instance != b.instance:
                found.add("instance")
            an, bn = _strip(a), _strip(b)
            if an == bn:
                continue
            ad, bd = _drop_db(a.platform, an), _drop_db(b.platform, bn)
            if ad.lower() != bd.lower():
                found.add("other")
                continue
            if an.lower() == bn.lower() or ad != bd:
                found.add("case")
            if an.lower() != bn.lower():
                found.add("database")
    return sorted(found)


def _strip(r: "DatasetRecord") -> str:
    """Name with only the instance prefix removed (case and database kept)."""
    name = r.name
    if r.instance:
        low = name.lower()
        for sep in (".", "/"):
            prefix = r.instance.lower() + sep
            if low.startswith(prefix):
                return name[len(prefix):]
    return name
