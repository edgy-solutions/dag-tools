import copy
import logging
import os
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple, Union

import dlt
from dlt.common.utils import is_typeerror_due_to_wrong_call
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    AssetSpec,
    AssetsDefinition,
    BackfillPolicy,
    EnvVar,
    MaterializeResult,
    PartitionsDefinition,
    TimeWindowPartitionsDefinition,
    multi_asset,
)
from dagster._check import inst_param
from dagster_dlt import DagsterDltResource, build_dlt_asset_specs
from dagster_dlt.translator import DltResourceTranslatorData

from dag_tools.asset_wrappers.dlt_assets_factory import (
    CustomDagsterDltTranslator,
    DltAssetGroupConfig,
    _refuse_select_columns_without_keys,
    apply_destination_naming,
    ENV_VARS,
    config_to_credentials,
    make_add_timestamp,
    make_select_columns,
    using_dagster_dev,
    write_env_vars,
    DltAssetConfig,
    _LocalFilesystemCredentials,
)
from dag_tools.asset_wrappers.clickhouse_options import (
    apply_clickhouse_options,
    prepare_clickhouse_run,
    reflect_sql_columns,
    refuse_unless_clickhouse,
)
from dag_tools.asset_wrappers.dlt_heal_run import heal_before_run
from dag_tools.asset_wrappers.source_kinds import LEGACY, resolve_source_kind
from dag_tools.asset_wrappers.window_load import (
    window_adapter,
    refuse_window_delete_elsewhere,
    window_run,
)
from dag_tools.asset_wrappers.sources.sql_ct_database import sql_ct_database
from dlt.sources.sql_database import sql_database
from dlt.sources.filesystem import filesystem, read_parquet
from dag_tools.utils.credentials import get_credentials
from dag_tools.utils.env import update_from_env

logger = logging.getLogger(__name__)


def add_element(
    mapping: Dict[str, Any],
    database: str,
    schema: str,
    source_path: list | str,
    table: str,
    creds: Any,
    source_config: Dict[str, Any],
) -> None:
    base = mapping.setdefault(database, {}).setdefault(schema, {})
    base.setdefault("source", {})[table] = source_path
    base.setdefault("tables", []).append(table)
    base.setdefault("creds", creds)
    base.setdefault("source_config", source_config)


def explode_orig_naming(database: str, schema: str, table: str) -> tuple[str, str, str]:
    split = "___" if "___" in table or "___" in schema else "__"

    if split in table:
        parts = table.split(split)
        database = parts[-3] if len(parts) > 2 else schema
        schema, table = parts[-2], parts[-1]
    elif split in schema:
        parts = schema.split(split)
        database, schema = parts[-2], parts[-1]

    return database, schema, table


def process_sources(
    sources: List[AssetKey], mapping: Dict[str, Any], source_config: Dict[str, Any]
) -> None:
    for source in sources:
        if len(source.path) < 3:
            print(f"Key {source} is not properly formatted with a database, schema and table")
            continue

        database, schema, table = source.path[-3].lower(), source.path[-2].lower(), source.path[-1].lower()
        creds = config_to_credentials(source_config or get_credentials(source))
        add_element(mapping, database, schema, source.path, table, creds, source_config)


STAGING_KEY = "staging"
"""The ``dest_config`` key that names dlt's staging dataset (merge loads)."""

STAGING_LAYOUT = "staging_dataset_name_layout"
"""The dlt destination parameter ``STAGING_KEY`` sets."""


def staging_dataset_layout(
    credentials: Any, config: Optional[Dict[str, Any]], config_name: str = "dest_config"
) -> Tuple[Any, Dict[str, Any], Optional[str]]:
    """Take ``<config_name>.staging`` out of the connection parameters.

    Returns ``(credentials, config, staging)``: ``credentials`` (a shallow copy
    when its ``query`` carried ``staging``, without it), a copy of ``config``
    (the ``destination`` block) with ``staging_dataset_name_layout`` set from
    the key, and the key's value (``None`` when it was not written).
    Neither argument is mutated, so a caller that builds one credentials object
    and calls ``get_destination`` twice sees the key both times.

    ``config_to_credentials`` routes every key a credentials class does not
    declare into ``query``, which a connection-string class turns into URL
    parameters for the driver; no class declares ``staging``, so that is where
    the key arrives. An attribute ``credentials.staging`` set by a caller of
    this function is read as the same key.

    An explicit ``destination.staging_dataset_name_layout`` is the operator's
    own spelling of the same setting: equal values load, different values are
    refused with both keys named, because either choice would silently drop
    one of the two documents' intent.
    """
    config = dict(config or {})
    query = getattr(credentials, "query", None)
    from_query = query.get(STAGING_KEY) if isinstance(query, Mapping) else None
    from_attribute = getattr(credentials, STAGING_KEY, None)
    if from_query is not None and from_attribute is not None and from_query != from_attribute:
        raise ValueError(
            f"{config_name}.{STAGING_KEY} is {from_query!r} but the credentials "
            f"object's own `staging` attribute is {from_attribute!r}; they name the "
            "same staging dataset, so they must agree."
        )
    staging = from_query if from_query is not None else from_attribute
    if isinstance(query, Mapping) and STAGING_KEY in query:
        credentials = copy.copy(credentials)
        credentials.query = {k: v for k, v in query.items() if k != STAGING_KEY}
    if staging is None:
        return credentials, config, None

    explicit = config.get(STAGING_LAYOUT)
    if explicit is not None and explicit != staging:
        raise ValueError(
            f"{config_name}.{STAGING_KEY} is {staging!r} and "
            f"{config_name}.destination.{STAGING_LAYOUT} is {explicit!r}. Both name "
            "dlt's staging dataset for merge loads; write one of them, or make "
            "them equal."
        )
    config[STAGING_LAYOUT] = staging
    return credentials, config, staging


def get_destination(
    credentials: Any,
    config: Dict[str, Any] = None,
    vars: Dict[str, Any] = None,
    database: str = None,
    config_name: str = "dest_config",
    clickhouse_options: bool = False,
) -> Any:
    """Build the dlt destination ``credentials.drivername`` names.

    ``config`` is the ``destination`` block of ``config_name`` (``dest_config``
    or ``staging_config``), passed to dlt as destination parameters.
    ``<config_name>.staging`` names dlt's staging dataset on every destination
    built here; see ``staging_dataset_layout``.
    """
    credentials, config, staging = staging_dataset_layout(credentials, config, config_name)
    vars = vars or {}

    if using_dagster_dev():
        for key, value in config.items():
            vars[f"DESTINATION__{credentials.drivername.upper()}__{key.upper()}"] = value
        for key, value in credentials.__dict__.items():
            vars[f"DESTINATION__{credentials.drivername.upper()}__CREDENTIALS__{key.upper()}"] = value

    config.setdefault("enable_dataset_name_normalization", False)
    # `staging_use_https` is a field of dlt's ClickHouse client configuration and
    # of no other destination built below (measured at dlt 1.30.0), so this
    # library's default for it is set in the clickhouse arm alone. It used to be
    # set here for every destination, where dlt dropped it -- with a WARNING on
    # filesystem and databricks that names a setting the operator never wrote.
    # An operator who writes the key on another destination still has it passed
    # through: that is their spelling, and dlt's answer to it is dlt's.

    if database and "normalize" in config and database in config["normalize"]:
        for section, cfg in config["normalize"][database].items():
            for key, value in cfg.items():
                os.environ[f"{database.upper()}_PIPELINE__NORMALIZE__{section.upper()}__{key.upper()}"] = value
        del config["normalize"]

    # `<config_name>.staging` names dlt's staging dataset -- the schema a merge
    # load writes its rows to before merging them into the dataset. That has
    # been its meaning since the dlt code arrived in this library, when
    # `config_to_credentials` set every key as an attribute and the snowflake
    # arm passed `credentials.staging` to dlt as `staging_dataset_name_layout`.
    # A later change routed undeclared keys into `credentials.query` instead,
    # so the key became a driver connection parameter, the layout stayed at
    # dlt's default `<dataset>_staging`, and a merge load issued CREATE SCHEMA
    # for a schema the operator never named. `staging_dataset_layout` (above)
    # restores the meaning for every destination below: each one's dlt client
    # keeps a staging dataset (measured at dlt 1.30.0).

    try:
        if credentials.drivername == "postgresql":
            return dlt.destinations.postgres(credentials=credentials, **config)
        elif credentials.drivername == "snowflake":
            return dlt.destinations.snowflake(credentials=credentials, **config)
        elif credentials.drivername == "filesystem":
            if database and "bucket_url" in config:
                config["bucket_url"] = f"{config['bucket_url']}/{database}"

            if isinstance(credentials, _LocalFilesystemCredentials):
                return dlt.destinations.filesystem(credentials=None, **config)
            config["destination_name"] = "s3" if credentials.__class__.__name__ == "AwsCredentials" else "abs"
            return dlt.destinations.filesystem(credentials=credentials, **config)
            
        elif credentials.drivername == "clickhouse":
            config.setdefault("staging_use_https", False)
            if clickhouse_options:
                # Only a pipeline with a `clickhouse` block gets the subclass; every
                # other one gets stock dlt, so nothing changes until someone opts in.
                from dag_tools.asset_wrappers.clickhouse_destination import (
                    ClickHouseWithLowCardinality,
                )
                return ClickHouseWithLowCardinality(credentials=credentials, **config)
            return dlt.destinations.clickhouse(credentials=credentials, **config)
        elif credentials.drivername == "databricks":
            return dlt.destinations.databricks(credentials=credentials, **config)
            
    except Exception as e:
        # RAISE. This used to print the error and fall through to the
        # `return "filesystem"` below, so a destination that failed to construct
        # BECAME a filesystem destination: the pipeline ran, wrote somewhere
        # nobody had configured, and reported success. dlt mentions the swap in
        # passing and carries on --
        #   "The destination dlt.destinations.snowflake:None in state differs
        #    from destination dlt.destinations.filesystem:filesystem in pipeline
        #    and will be ignored"
        # -- which is one line in a log of thousands, and it says "will be
        # ignored" about the destination the operator actually asked for. A
        # recognised destination that cannot be built is the one thing in a load
        # that must not be guessed at.
        raise RuntimeError(
            f"could not instantiate the {credentials.drivername!r} destination: {e}"
        ) from e

    if staging is not None:
        # A bare "filesystem" string carries no parameters, so the staging
        # dataset the operator named would be dropped without a word.
        raise ValueError(
            f"{config_name}.{STAGING_KEY} is {staging!r}, but drivername "
            f"{credentials.drivername!r} is not a destination this library builds "
            "(postgresql, snowflake, filesystem, clickhouse, databricks), so there "
            "is no staging dataset to name. Remove the key."
        )

    # An UNRECOGNISED drivername still returns the bare string "filesystem", as
    # it always has: AGENTS.md 4q records the behaviour, and the SystemLink and
    # pipeline tests monkeypatch this function precisely because duckdb is not in
    # the list above. Widening the recognised set is a separate change.
    #
    # What changes here is that it is no longer SILENT. The fallback sends a load
    # somewhere the configuration never named, and until now the only clue was
    # the data's absence from the destination the operator had written down.
    logger.warning(
        "drivername %r is not one of the destinations this function builds "
        "(postgresql, snowflake, filesystem, clickhouse, databricks), so the "
        "bare 'filesystem' destination is being used instead -- which is almost "
        "certainly not where this load is meant to land.",
        credentials.drivername,
    )
    return "filesystem"


def dlt_assets_with_io_managers(
    *,
    dlt_source: DltSource,
    dlt_pipeline: Pipeline,
    io_manager_key: str,
    name: Optional[str] = None,
    group_name: Optional[str] = None,
    dagster_dlt_translator: Optional[CustomDagsterDltTranslator] = None,
    partitions_def: Optional[PartitionsDefinition] = None,
    backfill_policy: Optional[BackfillPolicy] = None,
    op_tags: Optional[Mapping[str, Any]] = None,
    pool: Optional[str] = None,
    ins: Optional[Mapping[str, AssetIn]] = None,
    extra_deps: Optional[List[AssetKey]] = None,
) -> Callable[[Callable[..., Any]], AssetsDefinition]:
    dagster_dlt_translator = inst_param(
        dagster_dlt_translator or CustomDagsterDltTranslator({}, "", "", "", ""),
        "dagster_dlt_translator", CustomDagsterDltTranslator
    )

    if partitions_def and isinstance(partitions_def, TimeWindowPartitionsDefinition) and not backfill_policy:
        backfill_policy = BackfillPolicy.single_run()

    specs = build_dlt_asset_specs(
        dlt_source=dlt_source,
        dlt_pipeline=dlt_pipeline,
        dagster_dlt_translator=dagster_dlt_translator,
    )

    # Extra deps are applied HERE, before multi_asset builds the op.
    #
    # Adding them afterwards with AssetsDefinition.map_asset_specs looks
    # equivalent and is not: it rewrites the declared deps -- so the asset
    # graph and the UI show the edge -- while leaving keys_by_input_name
    # EMPTY, so Dagster has nothing to order on and the op starts
    # immediately. Measured: a gate asset sleeping 0.4s, and the dependent
    # op starting 0.41s BEFORE it finished, with lineage looking correct
    # the whole time.
    if extra_deps:
        specs = [
            spec.replace_attributes(deps=[*spec.deps, *extra_deps])
            for spec in specs
        ]

    return multi_asset(
        name=name,
        group_name=group_name,
        can_subset=True,
        partitions_def=partitions_def,
        backfill_policy=backfill_policy,
        op_tags=op_tags,
        specs=[spec.with_io_manager_key(io_manager_key) for spec in specs],
        pool=pool,
        ins=ins,
    )



def _has_cursor(resource: Any) -> bool:
    """True when the resource carries a dlt incremental with a cursor column.

    On a resource whose function takes an ``incremental`` argument, as the SQL
    table resource does, ``resource.incremental`` is dlt's wrapper and the cursor
    is on the incremental it wraps; on any other resource it is the incremental.
    """
    found = getattr(resource, "incremental", None)
    inner = getattr(found, "incremental", found)
    return bool(getattr(inner, "cursor_path", None))


def _make_select_pushdown_adapter(
    config: DltAssetGroupConfig,
    inner: Optional[Callable],
) -> Callable:
    """A dlt ``query_adapter_callback`` that narrows the SELECT list.

    The statement then names exactly the columns in ``select_columns``. The table is left whole, so the schema dlt builds from it is unchanged;
    and the map applied after extraction stays, so the loaded rows are what
    that map alone would give. Row filters may therefore still name a column
    that is not selected, since a WHERE does not need it in the SELECT list.

    ``inner`` (the row-filter / user query callback) runs on the narrowed
    query, called as dlt calls a query callback: with four arguments, and
    again with two when that raises a ``TypeError`` that names the callback's
    own call. A name in ``select_columns`` that the table lacks is ignored, as
    the map ignores it; if none of the selected names exist the query is left
    whole.
    """

    def adapter(query: Any, table: Any, incremental: Any, engine: Any) -> Any:
        selected = config.select_columns.get(table.name)
        if selected:
            columns = [c for c in table.columns if c.name in set(selected)]
            if columns:
                query = query.with_only_columns(*columns)
        if inner is None:
            return query
        try:
            return inner(query, table, incremental, engine)
        except TypeError as error:
            if not is_typeerror_due_to_wrong_call(error, inner):
                raise
            return inner(query, table)

    return adapter


def _refuse_lister_cursor_outside_select_columns(
    units: List[Dict[str, Any]], config: DltAssetGroupConfig
) -> None:
    """Refuse, at load, a ``modification_date`` cursor the column map would strip.

    The config's own check leaves that cursor alone because only a file source
    reads it in the lister, outside the rows. Any unit that is not a file source
    (the condition ``build_dlt_source`` uses) reads it from the rows like any
    other cursor.
    """
    if any(
        getattr(unit["base"].get("creds"), "drivername", None) != "filesystem"
        for unit in units
    ):
        _refuse_select_columns_without_keys(config, lister_cursor_is_a_row_column=True)


def build_dlt_source(
    base: Dict[str, Any],
    database: str,
    schema: str,
    query_callback: Optional[Callable],
    config: DltAssetGroupConfig,
    dest_driver: str,
    defer_table_reflect: bool = True,
):
    """Build the dlt source for one (database, schema), WITHOUT Dagster.

    Lifted verbatim out of ``instantiate_assets``, which used to construct
    the source and wrap it in a ``@multi_asset`` in one breath. Nothing
    outside Dagster could therefore build a source, which is why iterating
    on hints, cursors or column selection meant a full definitions load --
    90-180 seconds for a location carrying Dagster, dbt, dlt and datahub --
    and required every OTHER component in that location to import cleanly
    first.

    Everything here is pure dlt: reflection, hints, maps, limits and the
    write-disposition normalisation. The Dagster translator and decorator
    stay in ``instantiate_assets``, which now calls this.
    """
    lister_cursors: Dict[str, Any] = {}
    if base["creds"].drivername == "filesystem":
        if query_callback is not None:
            # The filesystem branch reads parquet files and never builds a
            # query, so a callback would be dropped without a word.
            raise ValueError(
                "row_filters cannot apply to a filesystem source: it builds "
                "no SQL query to filter. Remove them."
            )
        # A `modification_date` cursor belongs to the file lister, not the parquet rows,
        # which have no such column. YAML (`table_config` cursors, `hints:`) gives it as a
        # dict and Python as a `dlt.sources.incremental`; read both. Decided here without
        # editing `config.hints`: every unit of this config, and every later build of it,
        # reads the same hints, so each must still find its cursor.
        for table in base["tables"]:
            inc_hint = (config.hints.get(table) or {}).get("incremental")
            from_yaml = isinstance(inc_hint, Mapping)
            cursor = inc_hint.get("cursor_path") if from_yaml else getattr(inc_hint, "cursor_path", None)
            if cursor == "modification_date":
                lister_cursors[table] = (
                    dlt.sources.incremental(**inc_hint) if from_yaml else inc_hint.copy()
                )

        @dlt.source
        def filesystem_source():
            for table in base["tables"]:
                bucket_path = f"{base['source_config']['destination']['bucket_url']}/{database.replace('.','_')}/{schema}/{table}"

                fs_kwargs = {}
                if table in lister_cursors:
                    fs_kwargs["incremental"] = lister_cursors[table]

                res = (
                    filesystem(
                        credentials=(
                            None
                            if isinstance(base["creds"], _LocalFilesystemCredentials)
                            else base["creds"]
                        ),
                        bucket_url=bucket_path,
                        file_glob="*.parquet",
                        **fs_kwargs,
                    ) | read_parquet()
                )
                yield res.with_name(table)

        source = filesystem_source()
    else:
        func = sql_ct_database if "mssql" in base["creds"].drivername else sql_database
        # Push select_columns down to the SELECT list; the map below still
        # runs, so only the read narrows.
        if config.select_columns:
            query_callback = _make_select_pushdown_adapter(config, query_callback)
        extra_kwargs: Dict[str, Any] = {}
        if config.incremental_settings:
            refuse_window_delete_elsewhere(config.incremental_settings, dest_driver)
            if any(
                spec.lookback_days or spec.load == "window"
                for spec in config.incremental_settings.values()
            ):
                extra_kwargs["table_adapter_callback"] = window_adapter(
                    config.incremental_settings,
                    config.pipeline_kwargs.get("table_adapter_callback"),
                )
        source = func(
            defer_table_reflect=defer_table_reflect,
            credentials=base["creds"],
            table_names=base["tables"],
            schema=schema,
            backend=config.backend,
            detect_precision_hints=True,
            backend_kwargs=config.backend_kwargs,
            query_adapter_callback=query_callback,
            # write_disposition / table_name are not valid kwargs for the dlt
            # source constructor (dlt >= 1.23 dropped write_disposition from
            # sql_database()); they are applied via apply_hints / the translator.
            **{k: v for k, v in config.pipeline_kwargs.items()
               if k not in ("write_disposition", "table_name", *extra_kwargs)},
            **extra_kwargs,
        ).parallelize()

        write_disposition = config.pipeline_kwargs.get("write_disposition")
        if write_disposition:
            for resource in source.resources.values():
                resource.apply_hints(write_disposition=write_disposition)

    for table, columns in config.select_columns.items():
        if table in source.resources:
            source.resources[table].add_map(make_select_columns(columns))

    if config.add_timestamp:
        for table in source.resources:
            source.resources[table].add_map(make_add_timestamp())

    apply_clickhouse_options(source, config.clickhouse_options)

    for table, hint in config.hints.items():
        if table in lister_cursors:
            # The file lister holds this cursor; the rows take the rest of the hint.
            hint = {k: v for k, v in hint.items() if k != "incremental"}
        if table in source.resources:
            source.resources[table].apply_hints(**hint)

    if config.limit:
        # count_rows=True, because the field is documented as a ROW limit
        # and dlt's default is not one. From dlt's own docstring: "dlt
        # counts number of 'yields/batches/pages' not the number of rows
        # inside" and "Empty pages/yields are also counted."
        #
        # With the sqlalchemy backend a resource yields PAGES, and the
        # first yield is not data, so the default made `limit: 1` extract
        # NOTHING -- no rows, no table -- while `limit: 2` extracted an
        # entire ten-row table. A knob whose "1" means zero and whose "2"
        # means everything is worse than no knob: it reads as working.
        source = source.add_limit(config.limit, count_rows=True)

    # The destination's naming rule, shared with every other source kind.
    apply_destination_naming(source, dest_driver, database, schema)

    # A table that appends and has no cursor reads the whole source every run,
    # so it is replaced and not appended twice. A primary key does not change
    # that, because dlt's append does not deduplicate on it. A table with a
    # cursor keeps its disposition and with it its stored cursor, because dlt
    # resets the state of a replaced resource before it extracts.
    if base["creds"].drivername != "filesystem":
        for resource in source.resources.values():
            if resource.write_disposition == "append" and not _has_cursor(resource):
                resource.apply_hints(write_disposition="replace")

    return source


def instantiate_assets(
    base: Dict[str, Any],
    database: str,
    schema: str,
    query_callback: Optional[Callable],
    dlt_pipeline: Pipeline,
    dest_database: str,
    dest_schema: str,
    dest_driver: str,
    kinds: List[str],
    config: DltAssetGroupConfig,
    default_pipeline_kwargs: Dict[str, Any],
    defer_table_reflect: bool = True,
    extra_deps: Optional[List[AssetKey]] = None,
    kind: Optional[Any] = None,
) -> AssetsDefinition:
    """Dynamically builds DLT generator source and returns a mapped Dagster `@multi_asset` using GroupConfig."""

    builder = kind.build_source if kind is not None else build_dlt_source
    source = builder(
        base, database, schema, query_callback, config, dest_driver,
        defer_table_reflect,
    )

    source_keys = base.get("source", {})
    group_config = config
    run_kind = kind if kind is not None else LEGACY

    translator = CustomDagsterDltTranslator(
        source_keys=source_keys,
        dest_database=dest_database,
        dest_schema=dest_schema,
        src_database=database,
        src_schema=schema,
        table_name=config.pipeline_kwargs.get("table_name"),
        src_platform=base["creds"].drivername,
        dest_driver=dest_driver,
        kinds=kinds,
        destination=dlt_pipeline.destination,
        source_creds=base["creds"],
        automation=run_kind.eager_automation,
    )

    # The op name is DERIVED, not copied. ``DltAssetGroupConfig.name`` is
    # Optional with a None default, so a caller that leaves it unset is inside
    # the contract -- and interpolating it raw rendered the literal text "None"
    # into the name. Two pipelines over one schema then built the SAME op name
    # and Dagster failed the WHOLE code location with
    # DagsterInvalidDefinitionError: conflicting node definitions with the same
    # name "dlt_None_<schema>_asset". A legal default must not be able to do
    # that.
    #
    # The fallback is the SOURCE database, because (database, schema) is
    # ``mapping``'s own key and is therefore unique per unit by construction.
    # ``_prepare_units``' ``effective_name`` was the tempting choice and is the
    # wrong one: it is derived from the DESTINATION, so two sources landing in
    # one dest schema share it and the collision survives. Dots are normalised
    # the way every other name this module builds normalises them.
    #
    # When ``config.name`` is set this expression is exactly what it was, which
    # is what confines the change to the None case (AGENTS.md §6).
    op_name = config.name or database.replace(".", "_")
    build_time_schema = source.schema.clone()

    @dlt_assets_with_io_managers(
        dlt_source=source.parallelize(),
        dlt_pipeline=dlt_pipeline,
        name=f"dlt_{op_name}_{schema}_asset",
        io_manager_key=config.io_manager_key,
        dagster_dlt_translator=translator,
        op_tags=config.effective_op_tags() or None,
        pool=config.pool,
        extra_deps=extra_deps,
    )
    def dlt_asset(context: AssetExecutionContext, dlt: DagsterDltResource, config: DltAssetConfig):
        restore_source_schema(source, build_time_schema)
        prepare_clickhouse_run(
            group_config.name or database, dlt_pipeline,
            lambda: _source_columns(base, schema, group_config.clickhouse_options),
            group_config.clickhouse_options,
        )
        healed = _heal_selected(context, translator, source, dlt_pipeline, group_config)
        events = run_kind.execute(
            context, dlt,
            base=base, pipeline=dlt_pipeline, config=group_config,
            run_kwargs={**default_pipeline_kwargs, **config.pipeline_kwargs},
        )
        yield from _with_healed(events, healed)

    return dlt_asset


def _heal_selected(
    context: Any, translator: Any, source: Any, pipeline: Any, config: Any
) -> Dict[str, str]:
    """Heal the selected resources' tables before ANY kind's ``execute`` runs.

    Done here, around ``execute``, so a kind that overrides it is healed too. Returns
    ``{table: "missing"|"empty"}``. With no ``heal:`` block it returns at once.
    """
    settings = getattr(config, "heal", None)
    if settings is None or not settings.enabled:
        return {}
    selected = set(getattr(context, "selected_asset_keys", None) or [])
    names: List[str] = []
    for resource in source.selected_resources.values():
        key = translator.get_asset_spec(
            DltResourceTranslatorData(resource=resource, pipeline=pipeline)
        ).key
        if not selected or key in selected:
            names.append(resource.name)
    return heal_before_run(
        pipeline, source.schema.name, names, settings, getattr(config, "heal_excluded", ()),
    )


def _with_healed(events: Any, healed: Dict[str, str]) -> Any:
    """Add ``healed: {table: reason}`` to each materialization's metadata when something was healed."""
    for event in events:
        if healed and isinstance(event, MaterializeResult):
            # _replace keeps every other field (data_version, check_results, tags).
            yield event._replace(metadata={**(event.metadata or {}), "healed": dict(healed)})
        else:
            yield event


def restore_source_schema(source: DltSource, build_time_schema: Any) -> None:
    """Give the shared source a fresh copy of its build-time schema before a run.

    The source is built once, when definitions load, and every run in the process
    reuses it. dlt's extract step replaces ``source.schema`` with a clone of the
    pipeline's schema and leaves it there. dagster-dlt 0.29 drops the pipeline's
    local state before each run, so on the second run dlt merged the first run's
    leftover schema into a fresh one and failed with ``KeyError: 'name'``. A subset
    run clones the shared source, so it copied the leftover schema too.
    Restoring the build-time schema makes every run start as the first one did.
    """
    source.schema = build_time_schema.clone()


@dataclass
class DltRunnable:
    """One (source, pipeline) pair, ready to run outside Dagster.

    The dbt asymmetry this closes: a dbt project directory IS the artifact
    and dbt ships its own runner, so Dagster only ever wraps something
    already runnable. A dlt pipeline here is YAML that only this factory
    knows how to interpret, so nothing outside Dagster could construct one
    -- and iterating on a cursor or a hint meant a full definitions load.
    """

    source: Any
    pipeline: Any
    database: str
    schema: str
    tables: List[str]
    dest_schema: str
    kind: Any = None
    config: Any = None
    base: Any = None

    def run(self, refresh: bool = False, **kwargs):
        """Extract, normalize and load. Same call the Dagster asset makes.

        The kind's run-time checks come first (``SourceKind.local_run_kwargs``):
        a lance unit refuses a cursor that would carry over to a renamed table,
        and ``refresh=True`` drops and reloads its tables instead, as the run tag
        does for the asset. Explicit ``kwargs`` win over what the kind adds.
        """
        if self.kind is not None:
            kwargs = {
                **self.kind.local_run_kwargs(
                    pipeline=self.pipeline, source=self.source, tables=list(self.tables),
                    config=self.config, refresh=refresh,
                ),
                **kwargs,
            }
        elif refresh:
            raise ValueError("refresh needs the unit's source kind, and this runnable has none")
        options = getattr(self.config, "clickhouse_options", None) or {}
        prepare_clickhouse_run(
            getattr(self.config, "name", None) or self.database, self.pipeline,
            lambda: _source_columns(self.base, self.schema, options), options,
        )
        healed = heal_before_run(
            self.pipeline, self.source.schema.name,
            list(self.source.selected_resources), getattr(self.config, "heal", None),
            getattr(self.config, "heal_excluded", ()),
        )
        if healed:
            logger.warning("pipeline %r: healed %s", self.pipeline.pipeline_name, healed)
        settings = getattr(self.config, "incremental_settings", None)
        if settings:
            with window_run(self.pipeline, self.source, settings):
                return self.pipeline.run(self.source.parallelize(), **kwargs)
        return self.pipeline.run(self.source.parallelize(), **kwargs)

    def extract(self, **kwargs):
        """Extract ONLY -- no normalize, no load.

        Validates reflection, hints, cursors and the query adapter against
        the real source without writing anywhere, which is most of what a
        mapping change needs to prove.
        """
        return self.pipeline.extract(self.source.parallelize(), **kwargs)


def _prepare_units(
    sources,
    source_config: Dict[str, Any],
    dest_config: Dict[str, Any],
    config: DltAssetGroupConfig,
    staging: Optional[Any] = None,
    staging_config: Optional[Dict[str, Any]] = None,
    destination_override: Optional[Any] = None,
):
    """Resolve config into everything needed to build a source or an asset.

    Shared by ``create_dlt_assets`` and ``build_dlt_runnables`` so the two
    cannot drift: a local run that resolved credentials or named the
    pipeline differently from the deployed asset would be a dev loop that
    tests something other than what ships.

    ``destination_override`` replaces the configured destination -- the
    lever for pointing a real source at a local DuckDB file. It changes
    only where data LANDS; reflection, hints and cursors stay exactly as
    configured, which is what makes the local run meaningful.
    """
    dest_config = update_from_env(dest_config, True)
    source_config = update_from_env(source_config, True)
    staging_config = update_from_env(staging_config, True) or {}

    mapping: Dict[str, Any] = {}
    specs: List[Any] = []

    default_pipeline_kwargs = (
        {"loader_file_format": "parquet"}
        if dest_config.get("drivername") in ["filesystem", "databricks"]
        else {}
    )
    default_pipeline_kwargs.update(config.pipeline_kwargs)

    if sources and isinstance(sources[0], AssetKey):
        process_sources(sources, mapping, source_config)
    else:
        src_kinds: List[str] = []
        creds = config_to_credentials(source_config, src_kinds)
        for table in sources:
            specs.append(AssetSpec(
                key=AssetKey([
                    source_config["database"].replace(".", "_"),
                    source_config["schema"].replace(".", "_"),
                    table,
                ]),
                kinds=src_kinds,
            ))
        mapping[source_config["database"]] = {
            source_config["schema"]: {
                "tables": sources, "creds": creds, "source_config": source_config,
            }
        }

    return specs, _units_from_mapping(
        mapping, dest_config, config, default_pipeline_kwargs,
        staging=staging, staging_config=staging_config,
        destination_override=destination_override,
    )


def _units_from_mapping(
    mapping: Dict[str, Any],
    dest_config: Dict[str, Any],
    config: DltAssetGroupConfig,
    default_pipeline_kwargs: Dict[str, Any],
    staging: Optional[Any] = None,
    staging_config: Optional[Dict[str, Any]] = None,
    destination_override: Optional[Any] = None,
) -> List[Dict[str, Any]]:
    """One unit per ``mapping[database][schema]``: its destination, pipeline and names.

    The tail of ``_prepare_units``, lifted out unchanged so a source kind that builds
    its own ``mapping`` (``lance``) resolves the destination, the destination schema
    and the pipeline name exactly as the legacy path does. ``dest_config`` and
    ``staging_config`` arrive with their env references already resolved.
    """
    kinds: List[str] = []
    config_to_credentials(dest_config, kinds)

    if staging and staging_config:
        staging = get_destination(
            config_to_credentials(staging_config),
            staging_config.get("destination", {}), vars=ENV_VARS,
            config_name="staging_config",
        )

    units = []
    for database, schema_tables in mapping.items():
        for schema, base in schema_tables.items():
            # A FRESH credentials object per unit. It used to be built once,
            # above the loop, and the line below then MUTATED it: the first
            # unit filled an empty `database` with its own, the second found it
            # already filled and kept it -- so every later unit landed in the
            # first unit's database, named its pipeline after it and reported
            # it as `dest_database`, with no error. `config_to_credentials` is
            # pure, so building one per unit costs nothing; `kinds` is computed
            # once above because it describes the destination, not a unit.
            credentials = config_to_credentials(dest_config)
            if hasattr(credentials, "database") and (
                not credentials.database or credentials.database == "default"
            ):
                credentials.database = getattr(base["creds"], "database", database)

            if not destination_override:
                refuse_unless_clickhouse(
                    config.name or database, config.clickhouse_options,
                    getattr(credentials, "drivername", None),
                )
            # The flag is passed only when set, so a pipeline with no block calls
            # `get_destination` exactly as before.
            extra = {"clickhouse_options": True} if config.clickhouse_options else {}
            destination = destination_override or get_destination(
                credentials, dest_config.get("destination", {}),
                vars=ENV_VARS, database=database, **extra,
            )
            effective_dest_schema = (
                config.dest_schema
                or getattr(credentials, "schema", None)
                or getattr(base["creds"], "schema", None)
                or schema
            )
            effective_name = config.name or (
                f"{credentials.database.replace('.', '_')}_{effective_dest_schema}"
                if getattr(credentials, "database", None) else database
            )

            dlt_pipeline = dlt.pipeline(
                pipeline_name=f"{effective_name}_pipeline",
                dataset_name=effective_dest_schema,
                destination=destination,
                staging=staging,
                progress="log",
                export_schema_path="schemas/export",
            )

            units.append({
                "base": base,
                "database": database,
                "schema": schema,
                "pipeline": dlt_pipeline,
                "dest_database": getattr(credentials, "database", database),
                "dest_schema": effective_dest_schema,
                "dest_driver": credentials.drivername,
                "kinds": kinds,
                "default_pipeline_kwargs": default_pipeline_kwargs,
            })

    return units


def _refuse_blobs_for_other_kinds(kind: Any, config: DltAssetGroupConfig) -> None:
    """``include_blobs`` means something only to a kind that reads blob columns.

    On any other kind it would be a silent no-op, and the YAML would read as if a
    blob column were being loaded.
    """
    if getattr(config, "include_blobs", None) and not kind.accepts_include_blobs:
        raise ValueError(
            f"pipeline {config.name!r}: include_blobs names {sorted(config.include_blobs)}, "
            "but only a lance source reads blob columns; an ignored field is a trap. "
            "Remove it."
        )


def _source_columns(base: Dict[str, Any], schema: str, options: Mapping[str, Any]) -> Dict[str, Dict[str, str]]:
    """The columns of each table a ``clickhouse`` block names, read from the SQL source.

    A file source has no reflection to ask, so it returns nothing and the columns are not checked
    before the run (the destination client still refuses a LowCardinality column that is not text).
    """
    if base["creds"].drivername == "filesystem":
        return {}
    return reflect_sql_columns(base["creds"], schema, list(options))


def _refuse_clickhouse_for_other_kinds(kind: Any, config: DltAssetGroupConfig) -> None:
    """Only the SQL and file sources apply ``clickhouse`` options; any other kind refuses them."""
    if config.clickhouse_options and kind is not LEGACY:
        tables = ", ".join(f"table_config.{t}.clickhouse" for t in sorted(config.clickhouse_options))
        raise ValueError(
            f"pipeline '{config.name}': {tables} is set, but this source kind does not "
            f"apply ClickHouse table options; an ignored block is a trap. Remove it."
        )


def build_dlt_runnables(
    sources,
    source_config: Dict[str, Any],
    dest_config: Dict[str, Any],
    config: DltAssetGroupConfig,
    query_callback: Optional[Callable] = None,
    staging: Optional[Any] = None,
    staging_config: Optional[Dict[str, Any]] = None,
    destination_override: Optional[Any] = None,
    defer_table_reflect: bool = True,
) -> List[DltRunnable]:
    """The same pipelines the Dagster assets wrap, without Dagster.

    Built from the SAME resolution the asset path uses, so a local run
    exercises the configuration that ships rather than a parallel reading
    of it.
    """
    kind = resolve_source_kind(source_config)
    kind.validate(source_config)
    _refuse_blobs_for_other_kinds(kind, config)
    _refuse_clickhouse_for_other_kinds(kind, config)
    _specs, units = kind.prepare_units(
        sources, source_config, dest_config, config,
        staging=staging, staging_config=staging_config,
        destination_override=destination_override,
    )
    _refuse_lister_cursor_outside_select_columns(units, config)
    runnables = []
    for unit in units:
        unit.setdefault("kind", kind)
        source = unit["kind"].build_source(
            unit["base"], unit["database"], unit["schema"], query_callback,
            config, unit["dest_driver"], defer_table_reflect,
        )
        runnables.append(DltRunnable(
            source=source,
            pipeline=unit["pipeline"],
            database=unit["database"],
            schema=unit["schema"],
            tables=list(unit["base"]["tables"]),
            dest_schema=unit["dest_schema"],
            kind=unit["kind"],
            config=config,
            base=unit["base"],
        ))
    write_env_vars()
    return runnables


def create_dlt_assets(
    sources: List[Union[AssetKey, str]],
    source_config: Dict[str, Any],
    dest_config: Dict[str, Any],
    config: DltAssetGroupConfig,
    query_callback: Optional[Callable] = None,
    staging: Optional[Any] = None,
    staging_config: Optional[Dict[str, Any]] = None,
    extra_deps: Optional[List[AssetKey]] = None,
) -> List[Union[AssetsDefinition, AssetSpec]]:
    """Builds Dagster DLT multi-assets from the unified DltAssetGroupConfig.

    Shares its config resolution with ``build_dlt_runnables`` via
    ``_prepare_units``, so the local dev loop and the deployed asset
    cannot resolve credentials, pipeline names or destinations differently.
    """
    # Resolved and validated OUTSIDE the try below: a refused source kind
    # must fail the load, not print and produce zero assets.
    kind = resolve_source_kind(source_config)
    kind.validate(source_config)
    if kind is LEGACY and getattr(config, "table_prefix", None):
        raise ValueError(
            "table_prefix is set, but this source's kind does not read it "
            f"(type {source_config.get('type')!r}); an ignored field is a trap. Remove it."
        )
    _refuse_blobs_for_other_kinds(kind, config)
    _refuse_clickhouse_for_other_kinds(kind, config)
    kind.validate_group(config)
    specs, units = kind.prepare_units(
        sources, source_config, dest_config, config,
        staging=staging, staging_config=staging_config,
    )
    _refuse_lister_cursor_outside_select_columns(units, config)
    _assets: List[Union[AssetsDefinition, AssetSpec]] = list(specs)

    for unit in units:
        unit.setdefault("kind", kind)
        try:
            asset = instantiate_assets(
                unit["base"], unit["database"], unit["schema"], query_callback,
                unit["pipeline"], unit["dest_database"], unit["dest_schema"],
                unit["dest_driver"], unit["kinds"], config,
                unit["default_pipeline_kwargs"], extra_deps=extra_deps,
                kind=unit["kind"],
            )
            _assets.append(asset)
        except Exception as e:
            print(
                f"DLT {config.name} assets could not be instantiated for "
                f"{unit['database']}.{unit['schema']}: {e}"
            )

    write_env_vars()
    return _assets
