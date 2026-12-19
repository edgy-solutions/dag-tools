"""DataHub's own recipes, one row per setting variant, for each characterization job.

A row is a recipe setting someone might write. The job records which DataHub
URNs each row produces next to the ones dag-tools publishes. It does not say
which row is right: that is a later ruling, made from the recordings.

A setting a recipe cannot express is not invented: the row is left out and
the reason is written next to the platform.
"""
from __future__ import annotations

from typing import Any, Dict, List, Tuple

Row = Tuple[str, Dict[str, Any]]

# Settings every row of a platform shares: the connection and the scope.
POSTGRES_BASE: Dict[str, Any] = {
    "host_port": "127.0.0.1:55434",
    "database": "char_src",
    "username": "char",
    "password": "char",
    "schema_pattern": {"allow": ["^harbor$"]},
    "include_views": False,
    "profiling": {"enabled": False},
}

CLICKHOUSE_BASE: Dict[str, Any] = {
    "host_port": "127.0.0.1:58123",
    "username": "char",
    "password": "char",
    "database_pattern": {"allow": ["^char_wh$", "^char_marts$"]},
    "include_views": False,
    "profiling": {"enabled": False},
}

MSSQL_BASE: Dict[str, Any] = {
    "host_port": "127.0.0.1:51433",
    "database": "char_ms",
    "username": "sa",
    "password": "Char-pass-1",
    "schema_pattern": {"allow": ["^yard$"]},
    "include_views": False,
    "profiling": {"enabled": False},
}

# The variants. "defaults" writes nothing beyond the connection.
# Not expressible, so not here: leaving the database out of a Postgres URN
# (the source always names it).
COMMON_ROWS: List[Row] = [
    ("defaults", {}),
    ("env DEV", {"env": "DEV"}),
    ("platform instance", {"platform_instance": "char_inst"}),
    ("urns lowercased", {"convert_urns_to_lowercase": True}),
]

# job -> [(recipe source type, base settings, rows)]
JOBS: Dict[str, List[Tuple[str, Dict[str, Any], List[Row]]]] = {
    # The ClickHouse recipe runs in this job: the same containers and the same
    # chain, and ClickHouse is the destination side of every split.
    "postgres": [
        ("postgres", POSTGRES_BASE, COMMON_ROWS),
        ("clickhouse", CLICKHOUSE_BASE, COMMON_ROWS),
    ],
    # SQL Server -> dlt -> ClickHouse; dbt is covered by the postgres job.
    "mssql": [
        ("mssql", MSSQL_BASE, COMMON_ROWS),
        ("clickhouse", CLICKHOUSE_BASE, COMMON_ROWS),
    ],
}
