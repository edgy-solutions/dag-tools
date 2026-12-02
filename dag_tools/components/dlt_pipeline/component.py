from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from dagster import AssetsDefinition, Definitions
from dagster.components import Component, ComponentLoadContext
from dagster.components.resolved.base import Resolvable
from dagster.components.resolved.model import Model

from dagster_dlt import DagsterDltResource  # noqa: F401  (re-exported by consumers)
from ..dlt_resource import dlt_resources
from dag_tools.asset_wrappers.dlt_assets_parsing import create_dlt_assets
from dag_tools.asset_wrappers.dlt_assets_factory import (
    DltAssetGroupConfig,
    TableSpec,
    build_table_hints,
)
from dag_tools.asset_wrappers.row_filters import callback_for
from dag_tools.asset_wrappers.source_kinds import LEGACY, resolve_source_kind
from .connections import resolve_destination_io_manager, resolve_source_connection
from .upstream import resolve_upstream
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

    source_config: Dict[str, Any]
    """The source database/credential configuration."""

    dest_config: Dict[str, Any]
    """The destination system credential configuration."""

    staging_config: Optional[Dict[str, Any]] = None
    """Optional object detailing the staging bucket/filesystem."""

    pipelines: Dict[str, Any] = {}
    """A map of distinct pipeline configurations (e.g. fast_refresh, slow_refresh)."""

    def build_defs(self, context: ComponentLoadContext) -> Definitions:
        """Dynamically generates all `@multi_asset` DLT pipelines defined in the component."""
        
        generated_assets = []
        extra: Dict[str, List[Any]] = {
            "jobs": [], "schedules": [], "sensors": [], "asset_checks": [],
        }
        claimed: Dict[Tuple[str, str], Tuple[str, str]] = {}
        # Both references read another file, so they are resolved here, before
        # anything downstream looks at source_config or dest_config.
        dest_config, pipelines = resolve_destination_io_manager(
            self.dest_config, self.pipelines, context
        )
        # An upstream stage decides the login, the schema and each table's asset
        # key; it is read before ``connection``, which it refuses to sit beside.
        upstream_source, upstream_keys = resolve_upstream(self.source_config, pipelines, context)
        resolved_source = resolve_source_connection(upstream_source, context)
        kind = resolve_source_kind(resolved_source)
        source_config = kind.localize(resolved_source, context.path)

        for pipeline_key, pipeline_attrs in pipelines.items():
            
            pipeline_attrs = dict(pipeline_attrs)
            sources = pipeline_attrs.pop("sources", [])
            # These four are component-only keys and MUST be popped before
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

            table_config: Dict[str, TableSpec] = {
                name: TableSpec.model_validate(spec)
                for name, spec in raw_table_config.items()
            }
            unknown_tables = sorted(set(table_config) - set(sources))
            if unknown_tables:
                raise ValueError(
                    f"pipeline '{pipeline_key}': table_config names tables that "
                    f"are not in sources: {unknown_tables}. Either add them to "
                    f"sources or drop the config -- a silently-unused index and "
                    f"cursor reads as configured when it is not."
                )
            if table_config:
                pipeline_attrs["hints"] = build_table_hints(
                    table_config, pipeline_attrs.pop("hints", None) or {}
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
            )

            name = pipeline_name(pipeline_key, pipeline_attrs)
            pipeline_attrs.pop("name", None)
            pydantic_config = DltAssetGroupConfig(name=name, **pipeline_attrs)

            assets = create_dlt_assets(
                # Asset keys, when an upstream wrote the tables: that is the
                # per-table dependency, and it reaches the multi_asset's specs
                # before the asset is built.
                sources=upstream_keys.get(pipeline_key) or sources,
                source_config=source_config,
                dest_config=dest_config,
                config=pydantic_config,
                staging_config=self.staging_config,
                query_callback=query_callback,
            )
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
