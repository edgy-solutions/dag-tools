"""A credentials object carries the fields its own class declares.

``config_to_credentials`` set the names a connection string has and put every
other key in ``creds.query``, which only a connection-string class reads. So on
``AwsCredentials`` the endpoint, on ``AzureCredentials`` the account and on
``DatabricksCredentials`` the workspace all stayed ``None`` -- and the asset keys
are prefixed from exactly those fields. A MinIO staging key lost its server while
the next pipeline, whose upstream key is written out in configuration, kept it:
two names for one table, and a lineage edge that joined nothing.

It also wrote the raw ``drivername`` back over the one the dispatch had chosen,
so a databricks destination over Azure storage was built as a databricks
destination and its keys carried no server, container or path.

Every server, database, schema, table and account here is invented.
"""
import pytest

pytest.importorskip("dlt")
pytest.importorskip("dagster_dlt")

import dlt  # noqa: E402
from dagster import AssetKey  # noqa: E402
from dagster_dlt.translator import DltResourceTranslatorData  # noqa: E402
from dlt.common.configuration.specs import (  # noqa: E402
    AwsCredentials,
    AzureCredentials,
    ConnectionStringCredentials,
)

from dag_tools.asset_wrappers import dlt_assets_parsing as parsing  # noqa: E402
from dag_tools.asset_wrappers.dlt_assets_factory import (  # noqa: E402
    CustomDagsterDltTranslator,
    DltAssetGroupConfig,
    config_to_credentials,
)

SRC_DB, SRC_SCHEMA, TABLE = "orchard_mes", "dbo", "crate_weights"

MSSQL_SOURCE = {
    "drivername": "mssql+pyodbc",
    "host": "pressroom01.example.net",
    "username": "u", "password": "p",
    "database": SRC_DB, "schema": SRC_SCHEMA,
    "driver": "ODBC Driver 18 for SQL Server",
}
DB2_SOURCE = {
    "drivername": "ibm_db_sa", "host": "ledger01.example.net", "port": 50000,
    "username": "u", "password": "p",
    "database": "LEDGERDB", "schema": "STOCKLIB",
}


def _minio():
    # A fresh dict per call: `get_destination` appends to its `bucket_url`.
    return {
        "drivername": "filesystem",
        "aws_access_key_id": "AK", "aws_secret_access_key": "SK",
        "endpoint_url": "http://minio-svc.storage.example.net:9000",
        "destination": {"bucket_url": "s3://landing"},
    }


def _azure(drivername):
    return {
        "drivername": drivername,
        "azure_storage_account_name": "orchardlake01",
        "azure_storage_account_key": "a2V5",
        "destination": {"bucket_url": "abfss://raw@orchardlake01/inbox"},
    }


def _clickhouse():
    return {
        "drivername": "clickhouse", "host": "columns01.example.net",
        "username": "u", "password": "p", "database": SRC_DB,
        "destination": {},
    }


def _snowflake():
    return {
        "drivername": "snowflake", "host": "orchard-acct",
        "username": "u", "password": "p",
        "database": "GROVE_ANALYTICS_DEV", "schema": "HARVEST_CURATED",
        "warehouse": "PICKING_WH", "role": "PICKER",
        "destination": {},
    }


def _postgres():
    return {
        "drivername": "postgres", "host": "registry01.example.net",
        "username": "u", "password": "p", "database": SRC_DB,
    }


def _key(source, dest, *, table=TABLE, table_name=None):
    """The asset key the factory itself would give this table.

    Built from what ``_prepare_units`` resolves, which is what both the deployed
    asset and the dev loop read -- never from a destination this test assembled.
    """
    specs, units = parsing._prepare_units(
        [table], source, dest, DltAssetGroupConfig()
    )
    (unit,) = units
    translator = CustomDagsterDltTranslator(
        source_keys=unit["base"].get("source", {}),
        dest_database=unit["dest_database"],
        dest_schema=unit["dest_schema"],
        src_database=unit["database"],
        src_schema=unit["schema"],
        table_name=table_name,
        src_platform=unit["base"]["creds"].drivername,
        dest_driver=unit["dest_driver"],
        kinds=[],
        destination=unit["pipeline"].destination,
        source_creds=unit["base"]["creds"],
    )

    @dlt.resource(name=table)
    def _rows():
        yield {"id": 1}

    spec = translator.get_asset_spec(
        DltResourceTranslatorData(resource=_rows(), pipeline=unit["pipeline"])
    )
    return spec.key.path


# --- the keys --------------------------------------------------------------


def test_a_minio_staging_key_names_the_server():
    assert _key(MSSQL_SOURCE, _minio()) == [
        "dlt", "minio-svc", "landing", SRC_DB, SRC_SCHEMA, TABLE,
    ]


def test_a_minio_key_from_the_other_source_names_the_server_too():
    assert _key(DB2_SOURCE, _minio(), table="pallet_moves") == [
        "dlt", "minio-svc", "landing", "LEDGERDB", "STOCKLIB", "pallet_moves",
    ]


def test_the_staging_key_is_the_key_the_next_pipeline_depends_on():
    """The next hop names the staging table by its full key; the two are one."""
    upstream = AssetKey(["dlt", "minio-svc", "landing", SRC_DB, SRC_SCHEMA, TABLE])
    assert AssetKey(_key(MSSQL_SOURCE, _minio())) == upstream


@pytest.mark.parametrize("drivername", ["filesystem", "databricks"])
def test_an_azure_key_names_the_account_the_container_and_the_path(drivername):
    """``databricks`` over Azure storage is a FILESYSTEM destination."""
    assert _key(MSSQL_SOURCE, _azure(drivername)) == [
        "dlt", "orchardlake01", "raw", "inbox", SRC_DB, SRC_SCHEMA, TABLE,
    ]


def test_the_clickhouse_key_does_not_move():
    assert _key(MSSQL_SOURCE, _clickhouse()) == [
        "dlt", SRC_DB, f"{SRC_SCHEMA}___{TABLE}",
    ]


def test_the_snowflake_key_does_not_move():
    name = f"{SRC_DB}__{SRC_SCHEMA}__{TABLE}"
    assert _key(MSSQL_SOURCE, _snowflake(), table_name=name) == [
        "dlt", "GROVE_ANALYTICS_DEV", "HARVEST_CURATED", name,
    ]


# --- control: the loop these keys were lost to ------------------------------

OLD_ATTRS = {"host", "port", "username", "password", "database", "drivername", "schema"}


def _old_config_to_credentials(config, kinds=None):
    """The defect, replayed on the class the current dispatch picks."""
    current = config_to_credentials(config, kinds)
    creds = type(current)()
    creds.drivername = current.drivername
    creds.query = {}
    for key, item in config.items():
        if key in OLD_ATTRS:
            setattr(creds, key, item)
        elif key not in ("destination", "type", "credentials"):
            creds.query[key] = item
    return creds


def test_control_the_old_loop_loses_the_server(monkeypatch):
    """Without this the key tests would pass on any loop that kept the server."""
    monkeypatch.setattr(parsing, "config_to_credentials", _old_config_to_credentials)
    assert "minio-svc" not in _key(MSSQL_SOURCE, _minio())

    creds = _old_config_to_credentials(_azure("databricks"))
    assert creds.drivername == "databricks"
    assert creds.azure_storage_account_name is None


# --- the fields -------------------------------------------------------------


def test_declared_fields_are_set_on_the_object_store_classes():
    s3 = config_to_credentials({**_minio(), "region_name": "orchard-1"})
    assert isinstance(s3, AwsCredentials)
    assert (s3.aws_access_key_id, s3.aws_secret_access_key) == ("AK", "SK")
    assert s3.endpoint_url == _minio()["endpoint_url"]
    assert s3.region_name == "orchard-1"

    azure = config_to_credentials(_azure("filesystem"))
    assert isinstance(azure, AzureCredentials)
    assert azure.azure_storage_account_name == "orchardlake01"
    assert azure.azure_storage_account_key == "a2V5"


def test_declared_fields_are_set_on_databricks():
    creds = config_to_credentials({
        "drivername": "databricks", "server_hostname": "bench01.example.net",
        "http_path": "/sql/1", "access_token": "t", "catalog": "grove",
    })
    assert creds.server_hostname == "bench01.example.net"
    assert (creds.http_path, creds.access_token, creds.catalog) == (
        "/sql/1", "t", "grove",
    )


def test_a_connection_string_class_keeps_a_declared_key_in_query_too():
    """Its URL is built from ``query``; taking the key out would drop it there."""
    creds = config_to_credentials({**_clickhouse(), "http_port": 8124, "secure": 0})
    assert isinstance(creds, ConnectionStringCredentials)
    assert (creds.http_port, creds.secure) == (8124, 0)
    assert (creds.query["http_port"], creds.query["secure"]) == (8124, 0)


def test_an_undeclared_key_still_rides_in_query():
    creds = config_to_credentials(MSSQL_SOURCE)
    assert creds.query["driver"] == "ODBC Driver 18 for SQL Server"


def test_an_unset_key_does_not_overwrite_the_classs_own_default():
    default = config_to_credentials(_clickhouse()).http_port
    assert default is not None
    creds = config_to_credentials({**_clickhouse(), "http_port": None})
    assert creds.http_port == default


# --- the drivername ---------------------------------------------------------


def test_the_resolved_drivername_is_kept():
    assert config_to_credentials(_postgres()).drivername == "postgresql"
    assert config_to_credentials(_azure("databricks")).drivername == "filesystem"
    # A qualified drivername is not a mapped one and stays as written.
    assert config_to_credentials(MSSQL_SOURCE).drivername == "mssql+pyodbc"


def test_a_postgres_destination_is_built_as_one():
    destination = parsing.get_destination(
        config_to_credentials(_postgres()), {}, {}, SRC_DB
    )
    assert type(destination).__name__ == "postgres"
