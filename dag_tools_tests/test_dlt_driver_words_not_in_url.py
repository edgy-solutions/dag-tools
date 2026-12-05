"""``protocol``, ``resource`` and ``get_source_fn`` stay out of the connection URL.

``config_to_credentials`` put every key it did not recognise in ``creds.query``,
and a connection-string class builds its URL from ``query``, which SQLAlchemy
and dlt hand to the DB driver. So a postgres login written as
``{protocol: postgresql, ..., get_source_fn: dbt}`` got the URL
``postgresql://u:p@h:5432/d?get_source_fn=dbt&protocol=postgresql`` and libpq
refused it before connecting (``invalid dsn`` on a destination, ``invalid
connection option`` on a source). Those three are dag-tools words, not options.

Every host, database and name here is invented.
"""
import pytest

pytest.importorskip("dlt")

import dlt  # noqa: E402
import dlt.destinations.impl.postgres.configuration as pg_conf  # noqa: E402

from dag_tools.asset_wrappers.dlt_assets_factory import config_to_credentials  # noqa: E402

WORDS = ["protocol", "resource", "get_source_fn"]

PG = {
    "host": "127.0.0.1",
    "port": 5432,
    "database": "orchard",
    "username": "picker",
    "password": "crate",
    "schema": "dbo",
}


def pg_config(**extra):
    return {**PG, **extra}


@pytest.mark.parametrize("word", WORDS)
def test_word_is_kept_out_of_the_url(word):
    value = "dbt" if word == "get_source_fn" else "postgresql"
    creds = config_to_credentials(pg_config(drivername="postgresql", **{word: value}))
    assert word not in creds.query
    assert creds.to_url().query == {}


@pytest.mark.parametrize("word", ["protocol", "resource"])
def test_driver_spelling_still_names_the_driver(word):
    creds = config_to_credentials(pg_config(**{word: "postgresql"}))
    assert creds.drivername == "postgresql"
    assert creds.query == {}


def test_postgres_destination_dsn_is_accepted_by_libpq():
    psycopg2 = pytest.importorskip("psycopg2")
    creds = config_to_credentials(
        pg_config(protocol="postgresql", get_source_fn="dbt")
    )
    pc = pg_conf.PostgresCredentials()
    pc.parse_native_representation(creds.to_native_representation())
    psycopg2.extensions.make_dsn(pc.to_native_representation())


def test_postgres_source_connect_args_carry_no_dag_tools_word():
    sqlalchemy = pytest.importorskip("sqlalchemy")
    creds = config_to_credentials(
        pg_config(protocol="postgresql", resource="postgresql", get_source_fn="dbt")
    )
    e = sqlalchemy.create_engine(creds.to_url())
    _args, kw = e.dialect.create_connect_args(e.url)
    for word in WORDS:
        assert word not in kw


def test_control_old_failure_is_refused_by_libpq():
    psycopg2 = pytest.importorskip("psycopg2")
    creds = config_to_credentials(pg_config(protocol="postgresql"))
    creds.query["protocol"] = "postgresql"
    creds.query["get_source_fn"] = "dbt"
    pc = pg_conf.PostgresCredentials()
    pc.parse_native_representation(creds.to_native_representation())
    with pytest.raises(psycopg2.ProgrammingError):
        psycopg2.extensions.make_dsn(pc.to_native_representation())


def test_real_option_still_reaches_the_url():
    creds = config_to_credentials(pg_config(protocol="postgresql", sslmode="require"))
    assert creds.query["sslmode"] == "require"
    assert creds.to_url().query == {"sslmode": "require"}


def test_odbc_driver_option_stays_in_query():
    creds = config_to_credentials(
        {
            **PG,
            "protocol": "mssql+pyodbc",
            "port": 1433,
            "driver": "ODBC Driver 18 for SQL Server",
        }
    )
    assert creds.query["driver"] == "ODBC Driver 18 for SQL Server"
