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

SUPERSET_BASE: Dict[str, Any] = {
    "connect_uri": "http://127.0.0.1:58088",
    "username": "char",
    "password": "char",
    "provider": "db",
    # Off by default, and then no Superset dataset (nor its upstream) is emitted at all.
    "ingest_datasets": True,
}

# The s3 recipe reads the bucket the dlt filesystem source reads. Checked against
# acryl-datahub 1.3.1.10 (the version uv.lock pins): every key below is a field of
# DataLakeSourceConfig or of its `aws_config` (AwsConnectionConfig). The endpoint is a host
# NAME, not an address: dag-tools reads the first label of an endpoint host in places.
# Profiling is off (no Spark), and the tag switches are off so no tag aspects are read.
S3_ENDPOINT = "http://localhost:58333"
S3_BASE: Dict[str, Any] = {
    "path_specs": [{"include": "s3://char-dock/char_src/harbor/{table}/*.parquet"}],
    "aws_config": {
        "aws_endpoint_url": S3_ENDPOINT,
        "aws_access_key_id": "char",
        "aws_secret_access_key": "char-secret-1",
        "aws_region": "us-east-1",
    },
    "profiling": {"enabled": False},
    "use_s3_bucket_tags": False,
    "use_s3_object_tags": False,
}

# The dbt recipe reads a project's artifacts; their paths exist only at runtime and are
# added by the test (RUNTIME_BASE). Checked against acryl-datahub 1.3.1.10 (the version
# uv.lock pins): every key below is a field of DBTCoreConfig.
DBT_BASE: Dict[str, Any] = {
    "target_platform": "clickhouse",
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

# Superset names a dataset's upstream "<Superset database name>.<schema>.<table>" on the
# warehouse's platform; `database_alias` renames that first part, and an empty alias
# leaves it out. Not here: `convert_urns_to_lowercase` (not a Superset setting, and the
# config accepts unknown keys silently, so the row would show nothing).
SUPERSET_ROWS: List[Row] = [
    ("defaults", {}),
    ("env DEV", {"env": "DEV"}),
    ("platform instance", {"platform_instance": "char_inst"}),
    ("database alias empty", {"database_alias": {"char_house": ""}}),
]

# `convert_urns_to_lowercase` is not a field of the dbt source's config (and the config
# accepts unknown keys silently), so there is no lowercase row. `sources_path` and
# `run_results_paths`, which dag-tools writes into its own recipe, are left out: this job
# produces neither file. "as dag-tools writes it" is the rest of what that recipe sets.
DBT_ROWS: List[Row] = [
    ("defaults", {}),
    ("as dag-tools writes it", {"include_column_lineage": True, "infer_dbt_schemas": True}),
    ("env DEV", {"env": "DEV"}),
    ("platform instance", {"platform_instance": "char_inst"}),
    ("target platform instance", {"target_platform_instance": "char_inst"}),
]

# `convert_urns_to_lowercase` is a field of the s3 source's config (its mixin), so the
# lowercase row is here: the folder `DockShifts` is mixed case on purpose.
S3_ROWS: List[Row] = [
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
    "mssql": [
        ("mssql", MSSQL_BASE, COMMON_ROWS),
        ("clickhouse", CLICKHOUSE_BASE, COMMON_ROWS),
    ],
    # The postgres chain, then Superset on the dbt models (datasets, charts, a
    # dashboard). dag-tools publishes nothing to Superset: only its recipe runs here.
    "superset": [
        ("superset", SUPERSET_BASE, SUPERSET_ROWS),
    ],
    # The dbt recipe only: ClickHouse is where the models live, and the ClickHouse recipe
    # is not run in this job. dag-tools' dbt component runs no ingest of its own here.
    "dbt": [
        ("dbt", DBT_BASE, DBT_ROWS),
    ],
    # The s3 recipe only: ClickHouse's recipe runs in the postgres and mssql jobs.
    "s3": [
        ("s3", S3_BASE, S3_ROWS),
    ],
    # ClickHouse is the only server; dag-tools writes it through its SQL IO manager.
    "clickhouse": [
        ("clickhouse", CLICKHOUSE_BASE, COMMON_ROWS),
    ],
}
