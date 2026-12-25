"""dlt's ClickHouse destination with a LowCardinality column hint.

Returned by ``get_destination`` only when some table in the pipeline carries a
``clickhouse`` block. A column with ``x-clickhouse-low-cardinality: true`` renders as
``LowCardinality(String)``, or ``LowCardinality(Nullable(String))`` when nullable (dlt's own
nullable wrapping would give ``Nullable(LowCardinality(String))``, which ClickHouse rejects).
A column without the hint renders exactly as stock dlt renders it.
"""
from __future__ import annotations

import re
from typing import Any, Optional, Type

from dlt.common.destination.typing import PreparedTableSchema
from dlt.common.schema import TColumnSchema
from dlt.common.schema.typing import TColumnType
from dlt.common.schema.utils import is_nullable_column
from dlt.destinations.impl.clickhouse.clickhouse import ClickHouseClient
from dlt.destinations.impl.clickhouse.factory import ClickHouseTypeMapper, clickhouse

from dag_tools.asset_wrappers.clickhouse_options import LOW_CARDINALITY_HINT

_WRAPPER = re.compile(r"^(?:Nullable|LowCardinality)\((?P<type>.+)\)$")


class LowCardinalityTypeMapper(ClickHouseTypeMapper):
    def from_destination_type(
        self, db_type: str, precision: Optional[int] = None, scale: Optional[int] = None
    ) -> TColumnType:
        # Strip LowCardinality(...) the way Nullable(...) is stripped, in either nesting order.
        while (m := _WRAPPER.match(db_type)):
            db_type = m["type"]
        return super().from_destination_type(db_type, precision, scale)


class LowCardinalityClient(ClickHouseClient):
    def _get_column_def_sql(self, c: TColumnSchema, table: PreparedTableSchema = None) -> str:
        base = super()._get_column_def_sql(c, table)
        if not c.get(LOW_CARDINALITY_HINT):
            return base
        if c.get("data_type") != "text":
            raise ValueError(
                f"column '{c['name']}' is {c.get('data_type')!r}; "
                f"only text columns can be LowCardinality"
            )
        name = self.sql_client.escape_column_name(c["name"])
        plain = self.type_mapper.to_destination_type(c, table)
        inner = f"Nullable({plain})" if is_nullable_column(c) else plain
        prefix = f"{name} {inner}"
        assert base.startswith(prefix), base
        return f"{name} LowCardinality({inner}){base[len(prefix):]}"


class ClickHouseWithLowCardinality(clickhouse):  # type: ignore[misc]
    """Not registered: it is built directly, and reports itself as dlt's ``clickhouse``."""

    @property
    def destination_type(self) -> str:
        return "dlt.destinations.clickhouse"

    def _raw_capabilities(self) -> Any:
        caps = super()._raw_capabilities()
        caps.type_mapper = LowCardinalityTypeMapper
        return caps

    @property
    def client_class(self) -> Type[LowCardinalityClient]:
        return LowCardinalityClient
