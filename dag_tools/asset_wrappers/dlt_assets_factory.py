import logging
import os
import re
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Literal, Mapping, Optional, Union

import dlt
from dlt.common.configuration.specs.azure_credentials import AzureCredentials
from dlt.common.configuration import configspec
from dlt.common.configuration.specs import CredentialsConfiguration
from dlt.common.storages.configuration import AwsCredentials
from dlt.destinations.impl.clickhouse.configuration import ClickHouseCredentials
from dlt.destinations.impl.databricks.configuration import DatabricksCredentials
from dlt.destinations.impl.snowflake.configuration import SnowflakeCredentials
from dlt.sources.credentials import ConnectionStringCredentials
from pydantic import ConfigDict, Field as PydanticField, BaseModel, model_validator

from dagster import (
    AssetKey,
    AssetSpec,
    AssetsDefinition,
    AutoMaterializePolicy,
    BackfillPolicy,
    Config,
    ScheduleDefinition,
    define_asset_job,
)
from dagster_dlt.translator import DagsterDltTranslator, DltResourceTranslatorData
from dag_tools.asset_wrappers.dlt_heal import HealSettings
from dag_tools.components.datahub_lineage import get_datahub_metadata
from dag_tools.asset_wrappers.clickhouse_options import ClickHouseTableOptions


# dlt's `FileSystemCredentials` is a typing.Union, not a class, so it cannot be
# instantiated. A local path (file:// or plain) has no login, so this carries only
# the drivername and the destination/source are built with credentials=None.
@configspec
class _LocalFilesystemCredentials(CredentialsConfiguration):
    drivername: str = "filesystem"

logger = logging.getLogger("dlt_manager")

ENV_VARS: Dict[str, Any] = {}
KIND_MAPPING: Dict[str, str] = {"mssql": "sqlserver"}
TYPE_MAPPINGS: Dict[str, str] = {"postgres": "postgresql"}


class DLTAssetSchedule(BaseModel):
    """Defines a schedule for a specific set of DLT assets."""
    name: str
    keys: List[AssetKey]
    schedule: str
    timezone: str = "America/New_York"


class TableSpec(BaseModel):
    """Per-table extraction settings.

    A source that is loaded once in full and then followed incrementally
    needs both halves per table: a ``primary_key`` to merge on and a
    ``cursor`` to advance. Declaring them per table -- rather than one
    key for the whole pipeline, which is all this factory used to accept
    -- is what makes a set of heterogeneous tables expressible in one
    pipeline, since the key and the cursor are rarely the same column
    twice.

    Lives here rather than beside any one component because two of them
    now read it, and a second copy would be two models that drift.
    """
    model_config = ConfigDict(extra="forbid")

    primary_key: Union[str, List[str]] = PydanticField(
        description="Merge/index key. A list for a composite key.",
    )
    cursor: Optional[str] = PydanticField(
        default=None,
        description=(
            "Incremental cursor column. Omit ONLY for a table that is "
            "always fully reloaded -- without it every run re-extracts "
            "the whole table, which is correct but not incremental."
        ),
    )
    initial_value: Optional[Any] = PydanticField(
        default=None,
        description=(
            "Starting cursor value. Left unset the first run is unbounded, "
            "which is the full initial load a follow-on incremental source "
            "wants anyway."
        ),
    )
    heal: Optional[bool] = PydanticField(
        default=None,
        description=(
            "Per-table opt-out from the pipeline's `heal:` block. `false` leaves this table's "
            "resource out of the destination check and out of any drop. Unset follows the "
            "pipeline block. `false` on a pipeline with no `heal:` block is refused at load, "
            "because it would do nothing."
        ),
    )
    history: Optional[Literal["scd2"]] = PydanticField(
        default=None,
        description=(
            "Keep the history of a changing row instead of its latest value. "
            "``scd2`` closes the old version and opens a new one when a row "
            "changes. The ``primary_key`` is then the natural key the retirement "
            "is scoped by. Cannot be combined with ``cursor``. Absent means "
            "today's behaviour exactly."
        ),
    )
    lookback_days: Optional[float] = PydanticField(
        default=None,
        gt=0,
        description=(
            "Re-read this many days before the stored cursor. Date and datetime "
            "cursors only; checked against the reflected column at run time. "
            "A date cursor needs whole days; a datetime cursor accepts a "
            "fraction (it is counted in seconds). "
            "Needs ``cursor``, and a table that merges or sets ``load: window``: "
            "on a table that appends the re-read rows would be loaded twice."
        ),
    )
    cursor_cap: Optional[Literal["none", "now"]] = PydanticField(
        default=None,
        description=(
            "``now`` moves the stored cursor back to the current time before "
            "each run when it is ahead of it, so a future-dated row cannot hide "
            "later rows. Needs ``cursor``, and a table that merges or sets "
            "``load: window``. Unset or ``none`` changes nothing."
        ),
    )
    load: Optional[Literal["window"]] = PydanticField(
        default=None,
        description=(
            "``window`` appends, and deletes the destination rows at or after "
            "the window start (stored cursor minus ``lookback_days``) between "
            "normalize and load. Needs ``cursor``; not with ``history``. Unset "
            "keeps today's write disposition."
        ),
    )
    window_delete: Optional[Literal["mutation", "lightweight"]] = PydanticField(
        default=None,
        description=(
            "ClickHouse only, with ``load: window``: how the window is deleted. "
            "``mutation`` (the default there) works on older servers; "
            "``lightweight`` needs ClickHouse 23.3 or newer and is refused on an "
            "older server rather than replaced by a mutation."
        ),
    )
    transport: Optional[Literal["arrow", "unload"]] = PydanticField(
        default=None,
        description=(
            "``snowflake_bulk`` sources only: how a table is read. ``arrow`` (the default) "
            "streams Arrow batches from the cursor; ``unload`` has the warehouse write each "
            "window as Parquet to a temporary stage and hands the files to dlt. Refused on every other source kind."
        ),
    )
    window_days: Optional[int] = PydanticField(
        default=None,
        ge=1,
        description=(
            "``snowflake_bulk`` sources only: the size, in days, of each read. Needs a "
            "date or datetime ``cursor``. Unset reads from the start in one open window."
        ),
    )
    horizon_days: Optional[int] = PydanticField(
        default=None,
        ge=0,
        description=(
            "``snowflake_bulk`` sources only, with ``window_days``: rows past today plus "
            "this many days are read in one final open-ended window instead of many empty ones."
        ),
    )

    clickhouse: Optional[ClickHouseTableOptions] = PydanticField(
        default=None,
        description=(
            "ClickHouse table options (engine, sort, partition, low_cardinality, codecs, "
            "settings), applied when dlt creates the table. Absent means today's behaviour "
            "exactly. Refused on a destination that is not ClickHouse."
        ),
    )


def _refuse_incremental_settings(table: str, spec: "TableSpec") -> None:
    """The load-time refusals for the incremental settings; each names table and key."""
    if spec.load == "window" and spec.history:
        raise ValueError(
            f"table_config for '{table}': load: window cannot be combined with "
            f"history: {spec.history}. A window deletes rows by cursor, and history "
            f"keeps every version."
        )
    for key in ("lookback_days", "cursor_cap", "load"):
        value = getattr(spec, key)
        if value not in (None, "none") and not spec.cursor:
            raise ValueError(
                f"table_config for '{table}': {key} needs a cursor, because it "
                f"acts on the stored cursor value. Set cursor, or drop {key}."
            )
    if spec.window_delete and spec.load != "window":
        raise ValueError(
            f"table_config for '{table}': window_delete: {spec.window_delete} "
            f"does nothing without load: window. Set load: window or drop it."
        )


def _disposition_name(value: Any) -> Optional[str]:
    """The disposition name from dlt's shorthand string or its dict form."""
    if isinstance(value, dict):
        value = value.get("disposition")
    return value if isinstance(value, str) else None


def build_incremental_settings(
    table_config: Dict[str, "TableSpec"],
    hints: Optional[Dict[str, Any]] = None,
    write_disposition: Any = None,
) -> Dict[str, "TableSpec"]:
    """The tables that carry a cap, a look-back or a window, for the run-time half.

    Empty for a pipeline that sets none of them, which leaves the run untouched.
    ``hints`` (the merged per-table hints) and the pipeline-level
    ``write_disposition`` give a table's effective disposition. ``cursor_cap`` or
    ``lookback_days`` on a table that appends without a window is refused: the cap
    re-reads the rows at the clamped value, the look-back re-reads the rows before
    the stored cursor, and a plain append would load them twice.
    """
    settings = {
        table: spec for table, spec in table_config.items()
        if spec.cursor and (
            spec.lookback_days or spec.cursor_cap == "now" or spec.load == "window"
        )
    }
    for table, spec in settings.items():
        if spec.load == "window":
            continue
        effective = (
            _disposition_name((hints or {}).get(table, {}).get("write_disposition"))
            or _disposition_name(write_disposition)
            or "append"
        )
        if effective != "append":
            continue
        if spec.cursor_cap == "now":
            reread = "cursor_cap re-reads the rows at the clamped value"
        else:
            reread = "lookback_days re-reads the rows before the stored cursor"
        raise ValueError(
            f"table_config for '{table}': {reread}, and this table appends, so they "
            f"would be loaded twice. Either merge (write_disposition: merge with a "
            f"primary_key) or set load: window."
        )
    return settings


def heal_exclusions(
    pipeline_key: str, table_config: Dict[str, TableSpec], heal: Any
) -> List[str]:
    """The tables opted out of healing, refusing an opt-out the pipeline has nothing to opt out of."""
    off = sorted(t for t, spec in table_config.items() if spec.heal is False)
    if off and heal is None:
        raise ValueError(
            f"pipeline '{pipeline_key}': table_config sets heal: false for {off}, but the "
            f"pipeline has no `heal:` block, so the setting would do nothing. Remove it, "
            f"or add the pipeline's `heal:` block."
        )
    return off


BULK_KEYS = ("transport", "window_days", "horizon_days")


def refuse_bulk_keys(pipeline_key: str, table_config: Dict[str, TableSpec], kind: Any) -> None:
    """Refuse the ``snowflake_bulk`` table keys on a source kind that does not read them."""
    if getattr(kind, "accepts_bulk_keys", False):
        return
    for table, spec in table_config.items():
        for key in BULK_KEYS:
            if getattr(spec, key) is not None:
                raise ValueError(
                    f"pipeline '{pipeline_key}': table_config for '{table}' sets {key}, which only "
                    f"a snowflake_bulk source reads; an ignored field is a trap. Remove it."
                )


def build_table_hints(
    table_config: Dict[str, TableSpec],
    explicit_hints: Dict[str, Any],
) -> Dict[str, Any]:
    """Turn per-table index/cursor settings into dlt resource hints.

    ``table_config`` is the declarative front door; ``hints`` remains as
    the escape hatch for anything dlt supports that has no dedicated
    field. Explicit hints win on conflict, so an operator can always
    reach past this function without editing it.

    The generated ``incremental`` is a plain dict, which is what dlt's
    ``apply_hints`` takes for its ``IncrementalArgs`` overload -- verified
    against dlt 1.26 rather than assumed, since a silently-ignored cursor
    would turn every delta load back into a full one.
    """
    hints: Dict[str, Any] = {t: dict(h) for t, h in (explicit_hints or {}).items()}

    for table, spec in table_config.items():
        _refuse_incremental_settings(table, spec)
        if spec.history and spec.cursor:
            raise ValueError(
                f"table_config for '{table}' declares both history: {spec.history} "
                f"and cursor: {spec.cursor!r}. A cursor loads only the rows past "
                f"the watermark, and history reads a load as the whole source, so "
                f"records the slice did not carry would be closed though nothing "
                f"changed. Drop the cursor (history tables are loaded in full) or "
                f"drop history."
            )
        if spec.history:
            # The key becomes a merge_key, never a primary_key: with no merge_key
            # dlt retires EVERY active row absent from the load, and with one it
            # retires only those whose key is present in it. Validity columns and
            # timestamps are left unset so dlt's own defaults apply.
            scd: Dict[str, Any] = {
                "write_disposition": {"disposition": "merge", "strategy": spec.history},
                "merge_key": spec.primary_key,
            }
            hints[table] = {**scd, **hints.get(table, {})}
            continue
        generated: Dict[str, Any] = {"primary_key": spec.primary_key}
        if spec.cursor:
            incremental: Dict[str, Any] = {"cursor_path": spec.cursor}
            if spec.initial_value is not None:
                incremental["initial_value"] = spec.initial_value
            generated["incremental"] = incremental
            if spec.load == "window":
                # Append. The incremental's own dedup is switched off at run
                # time, once the table is reflected (``window_adapter``).
                generated["write_disposition"] = "append"
                # A table-level key is copied onto the incremental and turns its
                # dedup on, so the key is kept as column hints only (the
                # destination schema keeps it, e.g. for ClickHouse's PRIMARY KEY).
                key = generated.pop("primary_key")
                names = [key] if isinstance(key, str) else list(key or [])
                if names:
                    generated["columns"] = {n: {"name": n, "primary_key": True} for n in names}
        hints[table] = {**generated, **hints.get(table, {})}

    return hints


def _names(value: Any) -> List[str]:
    """A key given as a string or a list, as a list of names."""
    if isinstance(value, str):
        return [value]
    if isinstance(value, (list, tuple, set)):
        return [v for v in value if isinstance(v, str)]
    return []


def _cursor_column(hint: Mapping[str, Any]) -> Optional[str]:
    """The top-level column of a table's incremental cursor, if it has one.

    ``incremental`` is a dict or a ``dlt.sources.incremental``; its cursor path
    may be dotted or a JSON path, whose first segment is the row's column.
    """
    inc = hint.get("incremental")
    path = inc.get("cursor_path") if isinstance(inc, Mapping) else getattr(inc, "cursor_path", None)
    if not isinstance(path, str) or not path:
        return None
    path = path[2:] if path.startswith("$.") else path.lstrip("$")
    column = re.split(r"[.\[]", path, maxsplit=1)[0].strip("'\"")
    return column or None


def _refuse_select_columns_without_keys(
    config: "DltAssetGroupConfig", *, lister_cursor_is_a_row_column: bool
) -> None:
    """Raise if a table's ``select_columns`` leaves out its key, merge key or cursor.

    A ``modification_date`` cursor on a file source is read by the file lister,
    not from the rows the column map sees, so it is only a column to keep when
    ``lister_cursor_is_a_row_column`` is true (every other source kind).
    """
    problems: List[str] = []
    for table, selected in config.select_columns.items():
        if not selected:
            continue
        hint = config.hints.get(table) or {}
        needed: Dict[str, str] = {}
        for column in _names(hint.get("primary_key")):
            needed.setdefault(column, "primary key")
        for column in _names(hint.get("merge_key")):
            needed.setdefault(column, "merge key")
        cursor = _cursor_column(hint)
        if cursor and (lister_cursor_is_a_row_column or cursor != "modification_date"):
            needed.setdefault(cursor, "incremental cursor")
        missing = [(c, role) for c, role in needed.items() if c not in selected]
        if missing:
            problems.append(
                f"table '{table}': add {[c for c, _ in missing]} to its select_columns "
                f"({', '.join(f'{c} is its {role}' for c, role in missing)})"
            )
    if problems:
        raise ValueError(
            f"pipeline '{config.name or '<unnamed>'}': select_columns leaves out "
            f"columns the load needs. The column map runs before the incremental "
            f"step and the merge, so without them the run fails or merges every "
            f"row on a null key. " + "; ".join(problems) + "."
        )


class DltAssetGroupConfig(BaseModel):
    """Configuration class for generating a DLT Asset group pipeline cleanly.

    This replaces the massive kwargs dictionary/arguments historically passed
    to create_dlt_assets, natively aligning with Dagster's new custom/declarative
    component structures.

    **An unknown key is refused, because being ignored is worse than failing.**
    This model is built from an operator's YAML with ``**pipeline_attrs``, so
    before ``extra="forbid"`` a misspelt setting was dropped on the floor and
    the pipeline loaded with that setting simply absent -- no error, no warning,
    and a load that reads as a success. The failures that shape takes are not
    cosmetic: a mistyped ``cursor`` is a full reload every run, a mistyped
    ``row_filters`` extracts every row of every table while the YAML reads as
    filtered, and a mistyped ``primary_key`` changes what a merge writes. Each
    one looks exactly like a correct extraction until someone reads the
    destination. Refusing at the load is the only place the operator still has
    the YAML in front of them.

    The three components that build this model from YAML
    (:class:`~dag_tools.components.dlt_pipeline.component.DltPipelineComponent`,
    ``RestateDltSyncComponent``, ``RestateApiSyncComponent``) each pop their
    own component-only keys first; ``dag_tools.dlt_dev.loader`` filters by
    :attr:`model_fields`. Those pops were defensive before and are
    **load-bearing** now, so a component that grows a new YAML key must pop it
    in the same commit -- which is the point: the omission fails a test instead
    of silently disabling a feature.
    """

    model_config = ConfigDict(extra="forbid")

    name: Optional[str] = PydanticField(
        default=None, description="The custom name for the DLT pipeline/asset group."
    )
    dest_schema: Optional[str] = PydanticField(
        default=None, description="Override the target destination schema."
    )
    backend: str = PydanticField(
        default="sqlalchemy", description="The backend processing engine (e.g., sqlalchemy, pyarrow)."
    )
    backend_kwargs: Dict[str, Any] = PydanticField(
        default_factory=dict, description="Arguments to pass to the backend processor."
    )
    pipeline_kwargs: Dict[str, Any] = PydanticField(
        default_factory=dict, description="Pipeline-level arguments (e.g., write_disposition, table_name)."
    )
    hints: Dict[str, Any] = PydanticField(
        default_factory=dict, description="Source table hints (e.g., incremental cursors, primary keys)."
    )
    clickhouse_options: Dict[str, ClickHouseTableOptions] = PydanticField(
        default_factory=dict,
        description=(
            "Per-table ClickHouse options, filled by the components from "
            "``table_config.<table>.clickhouse``. Not a YAML key of its own."
        ),
    )
    incremental_settings: Dict[str, TableSpec] = PydanticField(
        default_factory=dict,
        description=(
            "Tables with a cursor cap, look-back or window (``build_incremental_settings``). "
            "Applied at run time; empty leaves the run exactly as it was."
        ),
    )
    table_specs: Dict[str, TableSpec] = PydanticField(
        default_factory=dict,
        description=(
            "Every table's ``table_config`` entry, for a source kind that reads more than the "
            "hints carry (``snowflake_bulk``). Set from ``table_config``, not written in YAML."
        ),
    )
    select_columns: Dict[str, List[str]] = PydanticField(
        default_factory=dict, description="Map of table names to columns to retain."
    )
    limit: int = PydanticField(
        default=0, description="Row limit for non-production runs."
    )
    add_timestamp: bool = PydanticField(
        default=False, description="Whether to append _updated_at columns to extracted rows."
    )
    io_manager_key: str = PydanticField(
        default="io_manager", description="The Dagster IO manager key to assign to the multi_asset."
    )
    op_tags: Dict[str, Any] = PydanticField(
        default_factory=dict,
        description=(
            "Tags forwarded verbatim to the generated `@multi_asset`'s `op_tags`. "
            "The primary use is per-pipeline k8s resource requests / limits / "
            "node selectors / tolerations via the `dagster-k8s/config` key that "
            "the k8s executor + run launcher read. Build the dict manually or "
            "via `dag_tools.utils.k8s.resolve_k8s_resource_tags(<PREFIX>)` which "
            "returns the correct shape from env vars. Example:\n"
            "  op_tags:\n"
            "    dagster-k8s/config:\n"
            "      container_config:\n"
            "        resources:\n"
            "          requests: {cpu: '2000m', memory: '8Gi'}\n"
            "          limits:   {cpu: '4000m', memory: '16Gi'}"
        ),
    )
    heal_excluded: List[str] = PydanticField(
        default_factory=list,
        description="Tables whose `table_config.<table>.heal` is false: left out of healing. Set from `table_config`, not written in YAML.",
    )
    heal: Optional[HealSettings] = PydanticField(
        default=None,
        description=(
            "Pipeline-level `heal:` block. With `missing_tables` a resource whose destination table "
            "was dropped outside dlt is dropped the dlt way before the run and reloaded in full; "
            "with `empty_tables` the same for an emptied table that holds a stored cursor. "
            "Unset (the default) checks nothing and queries nothing."
        ),
    )
    ingest_runs: bool = PydanticField(
        default=False,
        description=(
            "Record one row per run, failed or not, in this pipeline's own dataset "
            "(status, root error type, a digest of the message, row counts). Off by "
            "default: a deployment that upgrades lands no table it did not ask for. "
            "Read at RUN time by the source kind, so it is a field here, not popped. "
            "A kind that records its own runs ignores it."
        ),
    )
    table_prefix: Optional[str] = PydanticField(
        default=None,
        description=(
            "Prefix for the raw table names a source kind writes. Only a kind that "
            "reads it accepts it: a legacy source with this set fails the load, "
            "because an ignored field is a trap."
        ),
    )
    include_blobs: Dict[str, List[str]] = PydanticField(
        default_factory=dict,
        description=(
            "Lance sources only: per table, the blob columns to read. A blob column "
            "not named here is left out of the read. Any other source kind refuses "
            "this key at load rather than ignoring it."
        ),
    )
    pool: Optional[str] = PydanticField(
        default=None,
        description=(
            "Optional Dagster concurrency pool name for the generated "
            "`@multi_asset`. Runs sharing a pool respect the pool's slot "
            "limit configured on the instance."
        ),
    )
    k8s_resource_env_prefix: Optional[str] = PydanticField(
        default=None,
        description=(
            "Env-prefix convention for per-pipeline k8s resources, matching "
            "the deployment pattern used elsewhere (e.g. doc-tools' "
            "`resolve_k8s_resource_tags(prefix=...)` on `@asset`). When set, "
            "the component resolves `<PREFIX>_CPU_REQUEST`, `<PREFIX>_MEM_REQUEST`, "
            "`<PREFIX>_CPU_LIMIT`, `<PREFIX>_MEM_LIMIT` from the code-location's "
            "environment into the `dagster-k8s/config` op_tag at defs-load time. "
            "The deployment sets those four env vars (Helm `env:`), and the YAML "
            "just names the prefix — no need to template four values into "
            "`op_tags`. Any explicit `op_tags` are deep-merged ON TOP (so you "
            "can add node selectors / tolerations, or override an individual "
            "resource value). Limits default to requests when unset."
        ),
    )
    k8s_default_cpu: str = PydanticField(
        default="500m",
        description="Fallback CPU request when k8s_resource_env_prefix is set but "
                    "<PREFIX>_CPU_REQUEST is unset in the environment.",
    )
    k8s_default_mem: str = PydanticField(
        default="1Gi",
        description="Fallback memory request when k8s_resource_env_prefix is set but "
                    "<PREFIX>_MEM_REQUEST is unset in the environment.",
    )

    @model_validator(mode="after")
    def _select_columns_keep_the_keys(self) -> "DltAssetGroupConfig":
        """Refuse a ``select_columns`` that drops a column the load depends on.

        The column map runs after extraction and before the incremental step
        and the merge, so a table whose list leaves out its primary key, merge
        key or incremental cursor either fails at its first run (cursor) or
        loads every row with a null key and merges them into duplicates. Every
        component, the dev loader and the runners build this model from a
        config that already carries ``table_config`` as hints, so this is the
        one place all of them meet and the run never starts.

        The model cannot see the source kind, so a ``modification_date``
        cursor, which a file source's lister owns, is left to
        :func:`dag_tools.asset_wrappers.dlt_assets_parsing._refuse_lister_cursor_outside_select_columns`, which every load
        path calls once the kind is known.
        """
        _refuse_select_columns_without_keys(self, lister_cursor_is_a_row_column=False)
        return self

    def effective_op_tags(self) -> Dict[str, Any]:
        """Op-tags actually applied to the generated ``@multi_asset``.

        Resolves ``k8s_resource_env_prefix`` (if set) into the
        ``dagster-k8s/config`` resource shape via
        :func:`dag_tools.utils.k8s.resolve_k8s_resource_tags`, then
        deep-merges any explicit :attr:`op_tags` on top — explicit values
        win on leaf conflicts, so an operator can override a single
        resource value or add unrelated tags (node selectors, tolerations)
        alongside the env-driven resources.
        """
        from dag_tools.utils.k8s import resolve_op_tags_with_env_prefix

        return resolve_op_tags_with_env_prefix(
            env_prefix=self.k8s_resource_env_prefix,
            explicit_tags=self.op_tags,
            default_cpu=self.k8s_default_cpu,
            default_mem=self.k8s_default_mem,
        )


def include_actual_dlt_assets(
    asset_keys: List[AssetKey], dlt_assets: List[Union[AssetSpec, AssetsDefinition]]
) -> List[AssetKey]:
    """Filters a list of asset keys to only include those present in the provided DLT assets."""
    valid_keys = {
        key
        for dlt_asset in dlt_assets
        if not isinstance(dlt_asset, AssetSpec)
        for key in dlt_asset.keys
    }
    return [
        asset for asset in asset_keys if asset.path[0] != "dlt" or asset in valid_keys
    ]


def add_dlt_schedule(
    dlt_assets: List[Union[AssetSpec, AssetsDefinition]],
    schedules: List[ScheduleDefinition],
    schedule: DLTAssetSchedule,
) -> None:
    selection = include_actual_dlt_assets(schedule.keys, dlt_assets)
    if selection:
        job = define_asset_job(schedule.name, selection=selection)
        schedules.append(
            ScheduleDefinition(
                job=job,
                cron_schedule=schedule.schedule,
                execution_timezone=schedule.timezone,
            )
        )


def add_dlt_schedules(
    dlt_assets: List[Union[AssetSpec, AssetsDefinition]],
    schedules: List[ScheduleDefinition],
    dlt_schedule_list: List[DLTAssetSchedule],
) -> None:
    for schedule in dlt_schedule_list:
        add_dlt_schedule(dlt_assets, schedules, schedule)


def driver_name(config: Mapping[str, Any]) -> str:
    """The driver a source or destination config names.

    ``drivername``, or its spellings ``protocol`` (an IO manager entry's word)
    and ``resource``; empty when none is written.
    """
    return config.get("drivername") or config.get("protocol") or config.get("resource", "")


# dag-tools words, not connection options: `protocol` and `resource` spell the
# driver (read by `driver_name`), `get_source_fn` is an IO manager's resolver
# name. The URL query goes to the DB driver, and libpq refuses an unknown key.
_NOT_CONNECTION_OPTIONS = frozenset({"protocol", "resource", "get_source_fn"})


def config_to_credentials(
    config: Dict[str, Any], kinds: Optional[List[str]] = None
) -> Any:
    """Converts a standardized configuration dictionary into a DLT Credential object."""
    if kinds is None:
        kinds = []

    drivername = driver_name(config)

    # If not explicitly set, try to infer drivername from a 'credentials' string
    if not drivername and config.get("credentials") and isinstance(config.get("credentials"), str):
        try:
            drivername = config["credentials"].split("://")[0]
        except Exception:
            pass

    kind = drivername.split("+")[0]

    if drivername == "snowflake":
        creds = SnowflakeCredentials()
    elif drivername == "filesystem":
        if "aws_access_key_id" in config:
            kind = "minio"
            creds = AwsCredentials()
        elif "azure_storage_account_name" in config:
            kind = "azure"
            creds = AzureCredentials()
        else:
            creds = _LocalFilesystemCredentials()
    elif drivername == "clickhouse":
        creds = ClickHouseCredentials()
    elif drivername == "databricks":
        if "azure_storage_account_name" in config:
            drivername = "filesystem"
            kinds.append("azure")
            creds = AzureCredentials()
        else:
            creds = DatabricksCredentials()
    else:
        creds = ConnectionStringCredentials()

    creds.drivername = TYPE_MAPPINGS.get(drivername, drivername)
    kinds.append(KIND_MAPPING.get(kind, kind))

    # If we have a raw connection string provided, parse it into the credentials object
    parsed_dsn = False
    if isinstance(creds, ConnectionStringCredentials) and config.get("credentials") and isinstance(config.get("credentials"), str):
        try:
            creds.parse_native_representation(config["credentials"])
            parsed_dsn = True
        except Exception:
            pass

    STANDARD_ATTRS = {"host", "port", "username", "password", "database", "schema"}
    if not hasattr(creds, "query") or creds.query is None:
        creds.query = {}

    # The fields THIS credentials class declares, e.g. `endpoint_url` on
    # AwsCredentials and `server_hostname` on DatabricksCredentials. Only
    # STANDARD_ATTRS used to be set as attributes, and those are the parts a
    # connection string has -- so on every class that is not a connection string
    # the real fields stayed None and their values sat in a `query` dict nothing
    # reads.
    declared = {
        name
        for name in creds.get_resolvable_fields()
        if name not in ("query", "drivername") and not name.startswith("_")
    }

    for key, item in config.items():
        if key == "credentials":
            continue

        if key == "drivername":
            # The name resolved above, never the raw one: writing the raw one
            # back undid TYPE_MAPPINGS, and undid the databricks-on-azure
            # dispatch, which chose a FILESYSTEM destination.
            if item:
                creds.drivername = TYPE_MAPPINGS.get(drivername, drivername)
        elif key in STANDARD_ATTRS:
            # A parsed DSN already names the database it connects to; a
            # config `database` beside it must not retarget the connection.
            # `schema` is not part of a DSN, so it always applies -- skipping
            # it silently landed data in the SOURCE schema. The skip used to
            # key off the credentials class, so a config with no DSN at all
            # lost `database` too and the asset key got a None segment.
            if parsed_dsn and key == "database":
                continue
            setattr(creds, key, item)
        elif key in _NOT_CONNECTION_OPTIONS:
            continue
        elif key not in ["destination", "type"]:
            # An unset (None) key must not overwrite the class's own default.
            if key in declared and item is not None:
                setattr(creds, key, item)
            # A connection-string class builds its URL from `query`, so a
            # declared key stays there as well. On any other class `query` is
            # only where an undeclared key is kept.
            if key not in declared or isinstance(creds, ConnectionStringCredentials):
                creds.query[key] = item

    return creds


_pa: Any = None  # the pyarrow module, or False once we know it is unavailable


def _arrow_item(item: Any) -> bool:
    """True for the chunk types the arrow-shaped backends yield.

    `add_map` fires once per item a resource yields, and the item's shape
    depends on the backend: `sqlalchemy` yields dicts (one row), `pyarrow` /
    `connectorx` and the filesystem + `read_parquet` path yield a whole chunk
    as a table or a record batch. Import lazily and remember the answer —
    this is on the per-item path of every extract.
    """
    global _pa
    if _pa is None:
        try:
            import pyarrow  # noqa: PLC0415

            _pa = pyarrow
        except ImportError:
            _pa = False
    return _pa is not False and isinstance(item, (_pa.Table, _pa.RecordBatch))


def select_columns_f(doc: Any, *, select_columns: Optional[List[str]] = None) -> Any:
    """Keep only ``select_columns``. NOT an ``add_map`` argument -- see
    :func:`make_select_columns`, and the note there on why the second
    parameter is keyword-only."""
    if not select_columns:
        return doc
    if _arrow_item(doc):
        return doc.select([c for c in select_columns if c in doc.schema.names])
    if isinstance(doc, list):
        return [select_columns_f(row, select_columns=select_columns) for row in doc]
    return {k: doc[k] for k in select_columns if k in doc}


def add_timestamp_f(item: Any, *, column: str = "_updated_at") -> Any:
    """Stamp a load timestamp onto a dlt item, whatever shape the backend yields.

    DO NOT hand this to ``add_map`` -- use :func:`make_add_timestamp`.
    ``column`` is keyword-only so that mistake RAISES instead of silently
    writing a column named ``null``; see make_add_timestamp for why.

    Always UTC-aware and, on the arrow path, explicitly typed — a naive
    datetime infers a different destination column type than an aware one, so
    loading one table through two backends would otherwise drift the schema.
    Note the arrow branch stamps one timestamp per chunk rather than per row.
    """
    ts = datetime.now(timezone.utc)

    if _arrow_item(item):
        stamp = _pa.array([ts] * item.num_rows, type=_pa.timestamp("us", tz="UTC"))
        existing = item.schema.get_field_index(column)
        if existing >= 0:
            # Overwrite, matching the dict path — append_column would leave the
            # chunk with two same-named columns and fail in normalization.
            return item.set_column(existing, column, stamp)
        return item.append_column(column, stamp)

    if isinstance(item, dict):
        return {**item, column: ts}
    if isinstance(item, list):
        return [{**row, column: ts} for row in item]

    raise TypeError(
        f"add_timestamp cannot stamp a {type(item).__name__} item; "
        "supported shapes are dict, list of dicts, pyarrow.Table and pyarrow.RecordBatch"
    )


def make_add_timestamp(column: str = "_updated_at") -> Callable[[Any], Any]:
    """A ONE-ARGUMENT stamper, which is what ``add_map`` requires.

    dlt decides how to invoke a map function by COUNTING its parameters,
    not by reading their names::

        # dlt/extract/items_transform.py
        if len(sig.parameters) == 1:
            self._f = transform_f
        else:                       # TODO: do better check
            self._f_meta = transform_f

    Anything with two or more parameters is called as ``f(item, meta)``.
    So passing ``add_timestamp_f`` -- whose second parameter is ``column``
    -- straight to ``add_map`` binds ``column = meta``, and meta is
    normally None. Three different failures came out of that one line:

      * arrow items died on ``get_field_index(None)`` with
        ``TypeError: expected bytes, NoneType found``;
      * dict items silently grew a column literally named ``None``;
      * the same trap on ``select_columns`` made it a quiet no-op.

    The error dlt raises claims the second argument must be *named*
    ``meta``. It does not check that -- only the count -- so a
    plausible-looking signature passes inspection and misbehaves.

    Both raw transforms now take their second parameter KEYWORD-ONLY.
    That does not change dlt's count -- it still sees two and still calls
    ``f(item, meta)`` -- but the call now raises TypeError immediately
    instead of binding meta to the column name. The mistake became loud.
    A silently wrong column name is unrecoverable in the destination: it
    persists in dlt's stored schema, so a later fix does not remove it.
    """
    def _add_timestamp(item: Any) -> Any:
        return add_timestamp_f(item, column=column)

    return _add_timestamp


def make_select_columns(columns: Optional[List[str]]) -> Callable[[Any], Any]:
    """A ONE-ARGUMENT column filter. See :func:`make_add_timestamp`.

    The previous call site used ``lambda doc, cols=columns: ...``, whose
    default argument reads as safe binding but is a second parameter, so
    dlt overwrote it with meta. ``cols`` became None, ``select_columns_f``
    hit its ``if not select_columns: return doc`` guard, and every
    configured column selection silently did nothing.
    """
    def _select_columns(item: Any) -> Any:
        return select_columns_f(item, select_columns=columns)

    return _select_columns


def db_supports_schema(platform: str) -> bool:
    return platform != "clickhouse"


def written_table_name(resource_table_name: str, override: Optional[str] = None) -> str:
    """The table name a dlt resource lands under: the pipeline's ``table_name`` or the lowered name.

    Shared by the translator and by a dlt stage that reads what another stage wrote,
    so the two cannot name one table differently.
    """
    return override or resource_table_name.lower()


def destination_asset_key(
    dest_database: str, dest_schema: str, dest_driver: Optional[str], table: str
) -> List[str]:
    """The asset key segments of a table dlt wrote (before any ``base_distinction``)."""
    key = ["dlt", dest_database]
    if db_supports_schema(dest_driver):
        key.extend([dest_schema, table])
    else:
        key.append(f"{dest_schema}___{table}")
    return key


def destination_table_name(
    dest_driver: Optional[str], database: str, schema: str, table: str
) -> str:
    """The table a source table ``(database, schema, table)`` is written to on ``dest_driver``.

    The one naming rule every source kind applies, so two sources with one table name
    never land on one destination table:

    - **snowflake**: ``<database>__<schema>__<table>`` (dots in the database become
      ``_``), or ``<schema>__<table>`` when the schema already carries the database
      (it contains ``__``).
    - **clickhouse**: the table keeps its name here; dlt itself writes
      ``<dataset>___<table>``, and :func:`destination_asset_key` names the key that way.
    - **every other destination**: the table keeps its name, under the pipeline's dataset.

    ``database`` and ``schema`` are the SOURCE's, i.e. the two segments before the table
    in its upstream asset key.
    """
    if dest_driver == "snowflake":
        if "__" in schema:
            return f"{schema}__{table}"
        return f"{database.replace('.', '_')}__{schema}__{table}"
    return table


def apply_destination_naming(
    source: Any, dest_driver: Optional[str], database: str, schema: str
) -> None:
    """Hint each resource of ``source`` onto :func:`destination_table_name`.

    The resource keeps its name (hints, cursors and dlt state are keyed by it); only the
    table it is written to changes, and only on a destination whose rule renames it.
    """
    for resource in source.resources.values():
        table = destination_table_name(dest_driver, database, schema, resource.name)
        if table != resource.name:
            resource.apply_hints(table_name=table)


def _distinction_part(value: Any, field: str) -> str:
    """Refuse by NAME rather than by ``AttributeError``.

    What comes back from ``get_destination_distinctions`` is spliced into asset
    keys (``base_distinction``), so there is no value to invent for an absent
    field: ``AssetKey`` refuses a ``None`` element with a ``CheckError`` raised
    far from the field that was empty (measured), and a stand-in would name
    something the destination does not have.

    Every field read there is ``Optional[str]`` with a ``None`` default on dlt's
    own credential classes (measured on dlt 1.30.0: ``endpoint_url``,
    ``azure_account_host``, ``server_hostname``, ``host``), so an absent one is
    reachable from configuration that is entirely legal. The caller swallows
    whatever is raised here into a ``print``, and that print is the only thing an
    operator sees -- so what it says has to name the field.
    """
    if not value:
        raise ValueError(
            f"destination credential field {field!r} is empty, and this "
            f"destination's asset keys are prefixed with it. Set it, or use a "
            f"destination that does not need it."
        )
    return value


class CustomDagsterDltTranslator(DagsterDltTranslator):
    """Custom translator for mapping DLT resources to normalized Dagster AssetKeys."""
    REMAP = {"postgresql": "postgres"}

    def __init__(
        self,
        source_keys: Dict[str, List[str]],
        dest_database: str,
        dest_schema: str,
        src_database: str,
        src_schema: str,
        materialize_policy: AutoMaterializePolicy = AutoMaterializePolicy.eager(),
        table_name: Optional[str] = None,
        src_platform: Optional[str] = None,
        dest_driver: Optional[str] = None,
        kinds: Optional[List[str]] = None,
        destination: Any = None,
        source_creds: Any = None,
        automation: bool = True,
    ) -> None:
        self.automation = automation
        self.source_keys = source_keys
        self.dest_database = dest_database
        self.dest_schema = dest_schema
        self.src_database = src_database
        self.src_schema = src_schema
        self.policy = materialize_policy
        self.table_name = table_name
        self.kinds = kinds or []
        self.dest_driver = dest_driver

        if src_platform:
            base_platform = src_platform.split("+")[0]
            if base_platform == "filesystem":
                self.src_platform = self.get_platform_from_entity(source_creds)
            else:
                self.src_platform = self.REMAP.get(base_platform, base_platform)
        else:
            self.src_platform = None

        self.base_distinction = self.get_destination_distinctions(destination)

    @staticmethod
    def get_destination_distinctions(destination: Any) -> List[str]:
        if not destination or not hasattr(destination, "config_params"):
            return ["filesystem"]

        params = destination.config_params
        creds = params.get("credentials")

        if isinstance(creds, AwsCredentials) and "bucket_url" in params:
            bucket_url = _distinction_part(params.get("bucket_url"), "bucket_url")
            bucket = bucket_url.split(":")[1].split("/")[2]
            # ``endpoint_url`` is Optional on AwsCredentials and is None for plain
            # AWS S3 -- the ORDINARY case; it is set only for an S3-compatible
            # store. Reading it unguarded raised
            #     TypeError: expected string or bytes-like object, got 'NoneType'
            # and the caller's ``except`` swallowed that into a print, so a whole
            # asset group disappeared from the code location for a destination
            # that was configured correctly. An absent endpoint means no endpoint
            # component, which is exactly the ``[bucket]`` this arm already
            # returns when the pattern does not match -- so nothing new is
            # invented here and no asset key that resolves today moves.
            match = (
                re.search(r"[^:]*://([^\.]*)\..*", creds.endpoint_url)
                if creds.endpoint_url
                else None
            )
            return [match.group(1), bucket] if match else [bucket]

        elif isinstance(creds, AzureCredentials) and "bucket_url" in params:
            # A bucket_url that is absent carries no more information than one
            # that does not match, so it takes the same path: the arm's own
            # account-host fallback, which is refused by name when IT is absent
            # too (it is Optional, and ``[None]`` reaches AssetKey as a CheckError).
            bucket_url = params.get("bucket_url")
            match = (
                re.search(r"[^:]*://([^@]*)@([^/]*)/([^/]*)/.*", bucket_url)
                if bucket_url
                else None
            )
            if match:
                return [match.group(2), match.group(1), match.group(3)]
            return [_distinction_part(creds.azure_account_host, "azure_account_host")]

        elif isinstance(creds, DatabricksCredentials):
            return [_distinction_part(creds.server_hostname, "server_hostname").split(".")[0]]

        elif isinstance(creds, ConnectionStringCredentials):
            return [_distinction_part(creds.host, "host").split(".")[0]]

        return ["filesystem"]

    @staticmethod
    def get_platform_from_entity(credentials: Any) -> str:
        if isinstance(credentials, AwsCredentials):
            return "s3"
        elif isinstance(credentials, AzureCredentials):
            return "abs"
        return "filesystem"

    def get_asset_spec(self, data: DltResourceTranslatorData) -> AssetSpec:
        default_spec = super().get_asset_spec(data)
        resource_name = data.resource.name
        
        deps = self.source_keys.get(resource_name) or [
            self.src_database.replace(".", "_"),
            self.src_schema.replace(".", "_"),
            resource_name,
        ]

        key = destination_asset_key(
            self.dest_database, self.dest_schema, self.dest_driver,
            written_table_name(data.resource.table_name, self.table_name),
        )

        if key == deps or self.dest_driver == "filesystem":
            key = [key[0]] + self.base_distinction + key[1:]

        self.kinds.append("dlt")

        return default_spec.replace_attributes(
            key=AssetKey(key),
            deps=[AssetKey(deps)],
            kinds=self.kinds,
            metadata=get_datahub_metadata([deps], platform=self.src_platform) if self.src_platform else {},
            automation_condition=(
                self.policy.to_automation_condition() if self.automation else None
            ),
        )


def using_dagster_dev() -> bool:
    return bool(os.getenv("DAGSTER_IS_DEV_CLI"))

DLT_ENV_DUMP = ".env.dlt"
DLT_ENV_FILE_VAR = "DAGTOOLS_DLT_ENV_FILE"


def write_env_vars() -> None:
    """Record the dlt destination variables this build derived, REDACTED.

    ``ENV_VARS`` holds resolved destination credentials -- entries like
    ``DESTINATION__SNOWFLAKE__CREDENTIALS__PASSWORD`` -- because that is
    dlt's own configuration convention. This used to write their VALUES
    to ``.env.dlt`` in the working directory on every local
    ``dagster dev``.

    That directory is the consumer's repository root. ``.dockerignore``
    carried ``**/.env.dlt`` -- someone knew the file was sensitive enough
    to keep out of an image -- but ``.gitignore`` did not, and ``.env``
    does not match ``.env.dlt``. So the file sat untracked and unignored,
    one ``git add -A`` from being committed.

    Names only by default. The file stays useful for "which destination
    variables did this config actually produce", which is what anyone
    reading it wanted, without the values being the answer.

    Real values require naming a destination path outright via
    ``DAGTOOLS_DLT_ENV_FILE`` -- deliberately a path and not a boolean,
    so opting in cannot put the secrets back in the repository root by
    accident.
    """
    if not using_dagster_dev():
        return

    target = os.getenv(DLT_ENV_FILE_VAR)
    if target:
        with open(target, "w") as f:
            for key, item in ENV_VARS.items():
                f.write(f"{key}={item}\n")
        return

    with open(DLT_ENV_DUMP, "w") as f:
        f.write(
            "# Destination variables derived from this pipeline's config.\n"
            "# VALUES REDACTED -- these are credentials.\n"
            f"# Set {DLT_ENV_FILE_VAR}=<path outside the repo> to write\n"
            "# real values, if you genuinely need them.\n"
        )
        for key in sorted(ENV_VARS):
            f.write(f"{key}=<redacted>\n")


class DltAssetConfig(Config):
    """Execution-time configuration parameters passed to the IO manager."""
    pipeline_kwargs: Optional[Dict[str, str]] = PydanticField(default_factory=dict)
