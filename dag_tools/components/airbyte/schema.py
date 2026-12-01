"""What an Airbyte component instance may say, validated.

``AirbyteSpec.from_config`` validates the same fields from a config-file block,
flat or as ``airbyte: {config: {...}}``.
"""
from __future__ import annotations

import os
import re
import string
from typing import Any, Dict, List, Mapping, Optional

from dagster import EnvVar
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_PLACEHOLDERS = frozenset({"database", "username", "host", "connection"})
_ENV_REF_KEYS = frozenset({"env", "prefix", "postfix"})
_UNSET = object()


def env_token(value: Any) -> str:
    """``value`` as it appears inside an environment variable name."""
    return re.sub(r"[^A-Z0-9_]", "_", str(value or "").upper())


def _resolve_env(value: Any) -> Any:
    """Replace ``EnvVar`` and ``{env: NAME}`` by their value; ``_UNSET`` when absent.

    An unset variable removes the key, so the field's own default (or its
    "field required" error) applies. Reading it as ``False`` would silently turn
    ``assets_as_sources: {env: X}`` off.
    """
    if isinstance(value, EnvVar):
        resolved = value.get_value()
        return _UNSET if resolved is None else resolved
    if isinstance(value, Mapping):
        if "env" in value and set(value) <= _ENV_REF_KEYS:
            raw = os.getenv(str(value["env"]))
            if raw is None:
                return _UNSET
            return f"{value.get('prefix', '')}{raw}{value.get('postfix', '')}"
        items = {k: _resolve_env(v) for k, v in value.items()}
        return {k: v for k, v in items.items() if v is not _UNSET}
    if isinstance(value, (list, tuple)):
        return [v for v in (_resolve_env(item) for item in value) if v is not _UNSET]
    return value


class DestinationBlock(BaseModel):
    """How one Airbyte destination type is read back."""

    model_config = ConfigDict(extra="forbid")

    protocol: Optional[str] = Field(
        default=None, description="SQL URI scheme for the IO manager; none means no SQL IO manager."
    )
    kind: Optional[str] = Field(default=None, description="Dagster kind tag.")
    default_schema: Optional[str] = Field(
        default=None,
        description="Schema when the destination names none. Leave unset where a database is the schema.",
    )
    io_manager: Optional[str] = Field(
        default=None,
        description="`package.module:callable` building the IO manager from the connection snapshot.",
    )
    io_manager_fields: List[str] = Field(
        default_factory=list,
        description="Extra fields of the destination's configuration handed to `io_manager`. "
        "They are stored with the code location, so name no secret.",
    )
    emit_assets: bool = Field(
        default=True, description="False registers the IO manager without emitting assets."
    )

    @model_validator(mode="after")
    def _one_manager(self) -> "DestinationBlock":
        if self.protocol and self.io_manager:
            raise ValueError("give `protocol` or `io_manager`, not both")
        if self.io_manager and ":" not in self.io_manager:
            raise ValueError("io_manager must be `package.module:callable`")
        return self


class CredentialBlock(BaseModel):
    """Environment variable names for one way of finding a destination's login.

    Placeholders: {database}, {username}, {host}, {connection}; each is
    upper-cased, with each character a variable name cannot hold replaced by ``_``.
    """

    model_config = ConfigDict(extra="forbid")

    password_env: str
    username_env: Optional[str] = None

    @field_validator("password_env", "username_env")
    @classmethod
    def _template(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        names = {field for _, field, _, _ in string.Formatter().parse(v) if field is not None}
        unknown = names - _PLACEHOLDERS
        if unknown:
            raise ValueError(f"unknown placeholder(s) {sorted(unknown)}; use {sorted(_PLACEHOLDERS)}")
        return v


DEFAULT_DESTINATIONS: Dict[str, Dict[str, Any]] = {
    "Postgres": {"protocol": "postgresql", "kind": "postgres", "default_schema": "public"},
    "MySQL": {"protocol": "mysql", "kind": "mysql"},
}

DEFAULT_CREDENTIALS: List[Dict[str, str]] = [
    {"username_env": "AIRBYTE_USERNAME_{database}", "password_env": "AIRBYTE_PASSWORD_{database}"},
    {"password_env": "AIRBYTE_PASSWORD_{database}"},
    {"password_env": "AIRBYTE_PASSWORD_{username}"},
]


class AirbyteSpec(BaseModel):
    """Everything the component's attributes say, validated."""

    model_config = ConfigDict(extra="forbid")

    host: str
    port: Optional[int] = None
    use_https: bool = False
    username: Optional[str] = None
    password: Optional[str] = Field(default=None, repr=False)
    request_additional_params: Dict[str, Any] = Field(default_factory=dict, repr=False)
    request_timeout: float = Field(default=15, gt=0)
    request_max_retries: int = Field(default=3, ge=0)
    request_retry_delay: float = Field(default=0.25, ge=0)

    assets_as_sources: bool = True
    workspaces: List[str] = Field(default_factory=list)
    inclusions: List[str] = Field(default_factory=list)
    exclusions: List[str] = Field(default_factory=list)

    key_prefix: str = Field(default="airbyte", min_length=1)
    default_group: str = "airbyte"
    final_tables: bool = Field(
        default=False,
        description="True when the server writes final tables without a normalization operation.",
    )
    destinations: Dict[str, DestinationBlock] = Field(default_factory=dict, validate_default=True)
    credentials: List[CredentialBlock] = Field(
        default_factory=lambda: [CredentialBlock(**c) for c in DEFAULT_CREDENTIALS], min_length=1
    )
    source_resolver_names: List[str] = Field(default_factory=lambda: ["airbyte"], min_length=1)

    poll_interval: float = Field(default=10, gt=0)
    poll_timeout: Optional[float] = Field(default=None, gt=0)

    @model_validator(mode="before")
    @classmethod
    def _env(cls, data: Any) -> Any:
        return _resolve_env(data) if isinstance(data, Mapping) else data

    @field_validator("port", mode="before")
    @classmethod
    def _port(cls, v: Any) -> Any:
        return None if v == "" else v

    @field_validator("host")
    @classmethod
    def _host(cls, v: str) -> str:
        if not v.strip() or "://" in v:
            raise ValueError("host must be a bare host name; use_https selects the scheme")
        return v.strip()

    @field_validator("destinations", mode="before")
    @classmethod
    def _destinations(cls, v: Any) -> Any:
        """Entries extend the defaults; ``Name: null`` drops one."""
        merged: Dict[str, Any] = {**DEFAULT_DESTINATIONS, **(v or {})}
        return {name: block for name, block in merged.items() if block is not None}

    @model_validator(mode="after")
    def _selection(self) -> "AirbyteSpec":
        both = set(self.inclusions) & set(self.exclusions)
        if both:
            raise ValueError(f"named in both inclusions and exclusions: {sorted(both)}")
        return self

    @property
    def api_base_url(self) -> str:
        scheme = "https" if self.use_https else "http"
        netloc = f"{self.host}:{self.port}" if self.port else self.host
        return f"{scheme}://{netloc}/api/v1"

    @property
    def state_key(self) -> str:
        workspaces = ",".join(sorted(self.workspaces))
        return f"dag_tools/airbyte/{self.key_prefix}/{self.api_base_url}/{workspaces}"

    @classmethod
    def from_attributes(cls, **attrs: Any) -> "AirbyteSpec":
        """Validate the component's attributes, naming every problem at once."""
        return cls.model_validate({k: v for k, v in attrs.items() if v is not None})

    @classmethod
    def from_config(cls, block: Mapping[str, Any], **defaults: Any) -> "AirbyteSpec":
        """Validate a config-file block, flat or under a ``config`` key.

        ``defaults`` apply only to fields the block does not set.
        """
        inner = block["config"] if "config" in block else block
        return cls.from_attributes(**{**defaults, **dict(inner)})


__all__ = [
    "AirbyteSpec",
    "CredentialBlock",
    "DEFAULT_CREDENTIALS",
    "DEFAULT_DESTINATIONS",
    "DestinationBlock",
    "env_token",
]
