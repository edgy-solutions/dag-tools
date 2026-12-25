from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from dagster import AssetsDefinition, Definitions
from dagster.components import Component, ComponentLoadContext
from dagster.components.resolved.base import Resolvable
from dagster.components.resolved.model import Model

from dagster_dlt import DagsterDltResource  # noqa: F401  (re-exported by consumers)
from ..dlt_resource import dlt_resources
from dag_tools.asset_wrappers.dlt_heal import HealSettings
from dag_tools.asset_wrappers.dlt_assets_parsing import create_dlt_assets
from dag_tools.asset_wrappers.dlt_assets_factory import (
    DltAssetGroupConfig,
    TableSpec,
    build_incremental_settings,
    refuse_bulk_keys,
    heal_exclusions,
    build_table_hints,
)
from dag_tools.asset_wrappers.clickhouse_options import (
    check_clickhouse_blocks,
    collect_clickhouse_options,
    refuse_replacing_merge_tree_loads,
)
from dag_tools.asset_wrappers.row_filters import callback_for
from dag_tools.asset_wrappers.source_kinds import LEGACY, resolve_source_kind
from dag_tools.utils.settings import Settings
from .source_keys import pipeline_sources
from .upstream import PIPELINE_METADATA, resolve_references
from .row_count_check import build_row_count_checks
from .schedule import build_pipeline_schedule


def _claim_names(
    claimed: Dict[Tuple[str, str], Tuple[str, str]],
    pipeline_key: str,
    pipeline_name: str,
    definitions: Iterable[Tuple[str, str]],
) -> None:
    """Refuse a definition name that an earlier pipeline of this component built.

    Dagster refuses these too, but it names only the generated definition
    (``dlt_p_main_asset``, ``p_schedule``) and never the YAML entries behind it.
    Only names that were built are compared, so a component that loads today
    still loads.
    """
    for kind, name in definitions:
        owner, owner_name = claimed.setdefault(
            (kind, name), (pipeline_key, pipeline_name)
        )
        if owner != pipeline_key:
            named = (
                f"both are named {pipeline_name!r}" if owner_name == pipeline_name
                else f"they are named {owner_name!r} and {pipeline_name!r}"
            )
            raise ValueError(
                f"pipelines {owner!r} and {pipeline_key!r} both build the {kind} "
                f"{name!r}: {named}. A pipeline's name is its `name:`, or its key "
                f"when `name:` is unset. Give one of them a different `name:`."
            )


def pipeline_name(pipeline_key: str, attributes: Mapping[str, Any]) -> Any:
    """What a pipeline is called: its `name:`, or its key when `name:` is unset.

    `dlt.pipeline` gets this plus ``_pipeline``, so two pipelines with one name share dlt state.
    """
    return attributes.get("name", pipeline_key)


class DltPipelineComponent(Component, Resolvable, Model):
    """A declarative Dagster Component for generating DLT Asset pipelines from YAML.
    
    This component parses a `dlt_pipeline` YAML definition and automatically
    instantiates all necessary DLT wrapped `@multi_asset` resources natively.
    """

    source_config: Settings
    """The source database/credential configuration. Quoted strings stay strings
    (``"5432"`` is not 5432); templates (``{{ env('PORT') }}``) still render."""

    dest_config: Settings
    """The destination system credential configuration. Read as written, like source_config."""

    staging_config: Optional[Settings] = None
    """Optional object detailing the staging bucket/filesystem. Read as written."""

    pipelines: Dict[str, Any] = {}
    """A map of distinct pipeline configurations (e.g. fast_refresh, slow_refresh).

    A pipeline reads tables by name (``sources``), or by the asset keys an earlier
    stage wrote (``source_keys``: strings such as ``"dlt/staging/stage_one/orders"``,
    each at least database/schema/table). Use ``source_keys`` when
    ``source_config.upstream`` cannot derive the upstream; one pipeline sets one of
    ``sources``, ``source_keys`` or ``upstream``.
    """

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Dynamically generates all `@multi_asset` DLT pipelines defined in the component."""
        
        generated_assets = []
        extra: Dict[str, List[Any]] = {
            "jobs": [], "schedules": [], "sensors": [], "asset_checks": [],
        }
        claimed: Dict[Tuple[str, str], Tuple[str, str]] = {}
        # Refused before any reference is read, so the message names the pipeline.
        for key_, attrs_ in self.pipelines.items():
            pipeline_sources(key_, dict(attrs_), self.source_config)
        # Every reference reads another file, so they are resolved here, before
        # anything downstream looks at source_config or dest_config.
        resolved_source, dest_config, pipelines, upstream_keys = resolve_references(
            self.source_config, self.dest_config, self.pipelines, context
        )
        kind = resolve_source_kind(resolved_source)
        source_config = kind.localize(resolved_source, context.path)

        for pipeline_key, pipeline_attrs in pipelines.items():
            
            pipeline_attrs = dict(pipeline_attrs)
            # Table names for table_config and row_filters, and what create_dlt_assets
            # reads: names, or AssetKeys when source_keys is set.
            read_from, sources = pipeline_sources(
                pipeline_key, pipeline_attrs, self.source_config
            )
            pipeline_attrs.pop("sources", None)
            pipeline_attrs.pop("source_keys", None)
            # These five are component-only keys and MUST be popped before
            # DltAssetGroupConfig, which now refuses unknown keys: an unpopped
            # one fails the load rather than silently disabling its feature.
            # That is the trade this pop exists for -- before extra="forbid" a
            # schedule left in here vanished without an error, a table_config
            # left in loaded the pipeline with no cursor at all (a full reload
            # every run, reported as success), and a row_filters left in
            # extracted every row of every table while the YAML read as
            # filtered. A new YAML key gets its pop in the same commit.
            schedule = pipeline_attrs.pop("schedule", None)
            raw_table_config = pipeline_attrs.pop("table_config", None) or {}
            raw_row_filters = pipeline_attrs.pop("row_filters", None) or {}
            callback_reference = pipeline_attrs.pop("query_callback", None)
            raw_heal = pipeline_attrs.pop("heal", None)
            heal = HealSettings.model_validate(raw_heal) if raw_heal is not None else None

            check_clickhouse_blocks(pipeline_key, raw_table_config)
            table_config: Dict[str, TableSpec] = {
                name: TableSpec.model_validate(spec)
                for name, spec in raw_table_config.items()
            }
            refuse_bulk_keys(pipeline_key, table_config, kind)
            unknown_tables = sorted(set(table_config) - set(sources))
            if unknown_tables:
                raise ValueError(
                    f"pipeline '{pipeline_key}': table_config names tables that "
                    f"are not in sources: {unknown_tables}. Either add them to "
                    f"sources or drop the config -- a silently-unused index and "
                    f"cursor reads as configured when it is not."
                )
            clickhouse_options = collect_clickhouse_options(
                pipeline_key, table_config, pipeline_attrs.get("select_columns")
            )
            if clickhouse_options:
                pipeline_attrs["clickhouse_options"] = clickhouse_options
            if table_config:
                pipeline_attrs["hints"] = build_table_hints(
                    table_config, pipeline_attrs.pop("hints", None) or {}
                )
                incremental_settings = build_incremental_settings(
                    table_config, pipeline_attrs["hints"],
                    (pipeline_attrs.get("pipeline_kwargs") or {}).get("write_disposition"),
                )
                if incremental_settings:
                    pipeline_attrs["incremental_settings"] = incremental_settings
                refuse_replacing_merge_tree_loads(
                    pipeline_key, clickhouse_options, pipeline_attrs["hints"],
                    (pipeline_attrs.get("pipeline_kwargs") or {}).get("write_disposition"),
                    kind is LEGACY and resolved_source.get("drivername") != "filesystem",
                )
            query_callback = callback_for(
                pipeline_key, raw_row_filters, sources,
                builds_sql_query=(
                    kind is LEGACY
                    and resolved_source.get("drivername") != "filesystem"
                ),
                source_description=(
                    f"type {resolved_source.get('type')!r}, "
                    f"driver {resolved_source.get('drivername')!r}"
                ),
                reference=callback_reference,
                kind_label=kind.sql_refusal_label,
                kind_note=kind.sql_refusal_note,
            )

            name = pipeline_name(pipeline_key, pipeline_attrs)
            pipeline_attrs.pop("name", None)
            pydantic_config = DltAssetGroupConfig(
                name=name, heal=heal, table_specs=table_config,
                heal_excluded=heal_exclusions(pipeline_key, table_config, heal),
                **pipeline_attrs,
            )

            assets = create_dlt_assets(
                # Asset keys, when an upstream wrote the tables: that is the
                # per-table dependency, and it reaches the multi_asset's specs
                # before the asset is built.
                sources=upstream_keys.get(pipeline_key) or read_from,
                source_config=source_config,
                dest_config=dest_config,
                config=pydantic_config,
                staging_config=self.staging_config,
                query_callback=query_callback,
            )
            # Which pipeline built each asset, so a stage that reads these tables
            # (``source_config.upstream``) finds them in the built assets.
            assets = [
                a.map_asset_specs(
                    lambda spec, key_=pipeline_key: spec.merge_attributes(
                        metadata={PIPELINE_METADATA: key_}
                    )
                )
                if isinstance(a, AssetsDefinition) else a
                for a in assets
            ]
            _claim_names(
                claimed, pipeline_key, pydantic_config.name,
                [("op", a.op.name) for a in assets if isinstance(a, AssetsDefinition)],
            )
            generated_assets.extend(assets)

            asset_keys = [
                key for a in assets if isinstance(a, AssetsDefinition) for key in a.keys
            ]
            contributions = [
                kind.extra_defs(
                    pydantic_config.name, asset_keys, source_config, pydantic_config
                )
            ]
            if schedule is not None:
                contributions.append(
                    build_pipeline_schedule(
                        pydantic_config.name, asset_keys, schedule,
                        job_name=kind.schedule_job_name(pydantic_config.name),
                    )
                )
            cursorless = [t for t, spec in table_config.items() if not spec.cursor]
            if cursorless:
                contributions.append({
                    "asset_checks": build_row_count_checks(
                        pydantic_config.name, cursorless, asset_keys
                    )
                })
            for contribution in contributions:
                _claim_names(
                    claimed, pipeline_key, pydantic_config.name,
                    [
                        (kind_, item.name)
                        for field_, kind_ in (
                            ("jobs", "job"), ("schedules", "schedule"), ("sensors", "sensor"),
                        )
                        for item in (contribution or {}).get(field_, [])
                    ],
                )
                for field, items in (contribution or {}).items():
                    extra[field].extend(items)

        return Definitions(
            assets=generated_assets,
            resources=dlt_resources(),
            jobs=extra["jobs"],
            schedules=extra["schedules"],
            sensors=extra["sensors"],
            asset_checks=extra["asset_checks"],
        )
