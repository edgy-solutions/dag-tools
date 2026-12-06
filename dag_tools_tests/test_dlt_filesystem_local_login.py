"""A local ``filesystem`` login must build, with no credentials.

``config_to_credentials`` ran ``FileSystemCredentials()`` for a filesystem
login with neither AWS nor Azure keys. In dlt that name is a
``typing.Union`` (Aws, Gcp, Azure, SFTP, Hf), not a class, so the call raised
``TypeError: Cannot instantiate typing.Union``. A local path (file:// or plain)
needs no login at all: the login is a private drivername-only configspec and
dlt is handed ``credentials=None``.
"""
from pathlib import Path

import pytest

pytest.importorskip("dlt")
pytest.importorskip("dagster")

from dag_tools.asset_wrappers import dlt_assets_parsing
from dag_tools.asset_wrappers.dlt_assets_factory import (
    _LocalFilesystemCredentials,
    config_to_credentials,
)
from dlt.common.configuration.specs.azure_credentials import AzureCredentials
from dlt.common.storages.configuration import AwsCredentials


def _local(tmp_path: Path) -> str:
    return tmp_path.as_uri()


@pytest.mark.parametrize(
    "extra", [{}, {"protocol": "filesystem"}, {"resource": "filesystem"}]
)
def test_local_login_builds(extra):
    cfg = {"drivername": "filesystem", "bucket_url": "file:///x", **extra}
    creds = config_to_credentials(cfg)
    assert isinstance(creds, _LocalFilesystemCredentials)
    assert creds.drivername == "filesystem"
    assert creds.query["bucket_url"] == "file:///x"
    assert "protocol" not in creds.query
    assert "resource" not in creds.query
    assert "get_source_fn" not in creds.query


def test_protocol_alone_names_the_driver():
    creds = config_to_credentials({"protocol": "filesystem", "bucket_url": "file:///x"})
    assert isinstance(creds, _LocalFilesystemCredentials)


def test_local_destination_has_no_credentials_and_no_destination_name(tmp_path):
    creds = config_to_credentials({"drivername": "filesystem"})
    dest = dlt_assets_parsing.get_destination(creds, {"bucket_url": _local(tmp_path)})
    assert not isinstance(dest, str)
    assert dest.destination_name not in ("s3", "abs")
    assert dest.config_params.get("destination_name") is None


def test_aws_still_aws_and_s3():
    cfg = {"drivername": "filesystem", "aws_access_key_id": "a",
           "aws_secret_access_key": "b"}
    creds = config_to_credentials(cfg)
    assert isinstance(creds, AwsCredentials)
    dest = dlt_assets_parsing.get_destination(creds, {"bucket_url": "s3://b"})
    assert dest.config_params["destination_name"] == "s3"


def test_azure_still_azure_and_abs():
    cfg = {"drivername": "filesystem", "azure_storage_account_name": "n",
           "azure_storage_account_key": "k"}
    creds = config_to_credentials(cfg)
    assert isinstance(creds, AzureCredentials)
    dest = dlt_assets_parsing.get_destination(creds, {"bucket_url": "az://b"})
    assert dest.config_params["destination_name"] == "abs"


def test_destination_passes_none(monkeypatch, tmp_path):
    seen = {}
    monkeypatch.setattr(
        dlt_assets_parsing.dlt.destinations, "filesystem",
        lambda **kw: seen.update(kw) or "dest",
    )
    creds = config_to_credentials({"drivername": "filesystem"})
    dlt_assets_parsing.get_destination(creds, {"bucket_url": _local(tmp_path)})
    assert seen["credentials"] is None
    assert "destination_name" not in seen
