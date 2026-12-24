"""Read a component's defs.yaml and build its dlt pipelines, without Dagster
loading the code location.

WHAT THIS IS AND IS NOT. It does not avoid importing Dagster -- the dlt
factory imports it -- and it does not need to. The expensive thing is
loading YOUR definitions module, which pulls Dagster, dbt, dlt, datahub and
every component in the location, takes 90-180 seconds, and fails entirely
if any ONE of those components fails to import. This reads the YAML for one
pipeline and builds that pipeline.

THE ENV-VAR SUBSTITUTION IS DELIBERATELY SMALL. Component YAML resolves
``{{ env.NAME }}`` and ``{{ env('NAME') }}`` through Dagster's component loader;
``dag_tools.dev_defs`` resolves the same forms itself, because pulling in the
loader would pull in the thing being avoided. Anything richer -- conditionals,
filters, other Jinja -- is not supported and says so rather than rendering
something surprising.

REFERENCES TO OTHER COMPONENTS (``connection``, ``io_manager``, ``upstream``)
are read from those components' defs.yaml by ``dag_tools.dev_defs.DevContext``
and resolved by the functions the component itself runs.
"""
from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from dag_tools.dev_defs import (  # noqa: F401  (re-exported: these names are this module's API)
    ENV_TEMPLATE,
    UNSUPPORTED_TEMPLATE,
    DefsError,
    DevContext,
    defs_root as find_defs_root,
    env_ref_names,
    load_defs,
    referenced_env_vars,
)


def missing_env_vars(names: List[str]) -> List[str]:
    return [n for n in names if not os.environ.get(n)]


def pipeline_names(doc: Dict[str, Any]) -> List[str]:
    attributes = doc.get("attributes") or {}
    return list((attributes.get("pipelines") or {}).keys())


def build_runnables_from_defs(
    path: str,
    pipeline: Optional[str] = None,
    destination: Optional[str] = None,
    limit: Optional[int] = None,
    tables: Optional[List[str]] = None,
    defs_root: Optional[str] = None,
):
    """Turn one pipeline in a defs.yaml into ``DltRunnable`` objects.

    A ``connection``, ``io_manager`` or ``upstream`` that names another component is read
    from that component's defs.yaml under ``defs_root`` (default: the nearest ``defs``
    folder above ``path``), by the same functions the component runs when Dagster loads it.

    Imported lazily so ``dagtools`` subcommands that have nothing to do
    with dlt keep working in an install without the orchestrator extra.
    """
    from dag_tools.asset_wrappers.dlt_assets_factory import DltAssetGroupConfig
    from dag_tools.asset_wrappers.dlt_assets_parsing import build_dlt_runnables

    doc, _names = load_defs(path)
    attributes = doc.get("attributes") or {}
    pipelines = attributes.get("pipelines") or {}

    if not pipelines:
        raise DefsError(f"{path} declares no pipelines under attributes.pipelines")

    if pipeline is None:
        if len(pipelines) > 1:
            raise DefsError(
                f"{path} declares {len(pipelines)} pipelines "
                f"({', '.join(sorted(pipelines))}); name one with --pipeline"
            )
        pipeline = next(iter(pipelines))
    if pipeline not in pipelines:
        raise DefsError(
            f"{path} has no pipeline {pipeline!r}. Available: "
            f"{', '.join(sorted(pipelines)) or '<none>'}"
        )

    source_config, dest_config, pipelines, upstream_keys = _resolve_references(
        path, attributes, pipelines, defs_root
    )

    attrs = dict(pipelines[pipeline])
    from dag_tools.components.dlt_pipeline.source_keys import narrow_keys, pipeline_sources

    # The component's own function: names, or AssetKeys when source_keys is set.
    keyed = attrs.get("source_keys") is not None
    try:
        read_from, declared_sources = pipeline_sources(
            pipeline, attrs, attributes.get("source_config")
        )
        from_upstream = upstream_keys.get(pipeline)
        if from_upstream:
            # Asset keys from the upstream's built assets, as the component passes them.
            read_from = list(from_upstream)
            keyed = True
            declared_sources = [str(k.path[-1]).lower() for k in from_upstream]
        if keyed and tables:
            read_from = narrow_keys(pipeline, read_from, declared_sources, list(tables))
            sources = [str(k.path[-1]).lower() for k in read_from]
        else:
            sources = list(tables) if tables else declared_sources
            if not keyed:
                read_from = sources
    except ValueError as error:
        raise DefsError(f"{path}: {error}") from error
    attrs.pop("sources", None)
    attrs.pop("source_keys", None)
    if not sources:
        raise DefsError(f"pipeline {pipeline!r} declares no sources")

    # table_config is a component-level convenience that generates dlt
    # hints; fold it in so a local run sees the same index and cursor the
    # deployed asset does.
    raw_table_config = attrs.pop("table_config", None) or {}
    if raw_table_config:
        from dag_tools.components.restate_dlt_sync.component import (
            build_incremental_settings,
            build_table_hints,
        )
        from dag_tools.components.restate_dlt_sync.config import TableSpec

        from dag_tools.asset_wrappers.clickhouse_options import (
            check_clickhouse_blocks,
            collect_clickhouse_options,
            refuse_replacing_merge_tree_loads,
        )

        in_sources = {n: s for n, s in raw_table_config.items() if n in sources}
        check_clickhouse_blocks(pipeline, in_sources)
        specs = {name: TableSpec.model_validate(spec) for name, spec in in_sources.items()}
        from dag_tools.asset_wrappers.dlt_assets_factory import refuse_bulk_keys
        from dag_tools.asset_wrappers.source_kinds import resolve_source_kind as _kind_of

        refuse_bulk_keys(pipeline, specs, _kind_of(source_config))
        attrs["table_specs"] = specs
        attrs["hints"] = build_table_hints(specs, attrs.get("hints") or {})
        incremental = build_incremental_settings(
            specs, attrs["hints"], (attrs.get("pipeline_kwargs") or {}).get("write_disposition")
        )
        if incremental:
            attrs["incremental_settings"] = incremental
        from dag_tools.asset_wrappers.dlt_assets_factory import heal_exclusions

        attrs["heal_excluded"] = heal_exclusions(pipeline, specs, attrs.get("heal"))
        clickhouse_options = collect_clickhouse_options(
            pipeline, specs, attrs.get("select_columns")
        )
        if clickhouse_options:
            attrs["clickhouse_options"] = clickhouse_options
        from dag_tools.asset_wrappers.source_kinds import LEGACY as _LEGACY

        refuse_replacing_merge_tree_loads(
            pipeline, clickhouse_options, attrs["hints"],
            (attrs.get("pipeline_kwargs") or {}).get("write_disposition"),
            _kind_of(source_config) is _LEGACY and source_config.get("drivername") != "filesystem",
        )

    # row_filters reach the source through the query callback, exactly as in
    # the component. Resolved by the SAME function, so a local run is
    # filtered when the deployed asset is.
    from dag_tools.asset_wrappers.row_filters import callback_for
    from dag_tools.asset_wrappers.source_kinds import LEGACY, resolve_source_kind

    query_callback = callback_for(
        pipeline, attrs.pop("row_filters", None), sources,
        builds_sql_query=(
            resolve_source_kind(source_config) is LEGACY
            and source_config.get("drivername") != "filesystem"
        ),
        source_description=(
            f"type {source_config.get('type')!r}, "
            f"driver {source_config.get('drivername')!r}"
        ),
        declared_sources=declared_sources or sources,
        reference=attrs.pop("query_callback", None),
        kind_label=resolve_source_kind(source_config).sql_refusal_label,
        kind_note=resolve_source_kind(source_config).sql_refusal_note,
    )

    # Anything that is not a DltAssetGroupConfig field is component
    # machinery -- control tables, sensors, ack settings. Filtering by the
    # model's own fields means a new component key does not break this.
    allowed = set(DltAssetGroupConfig.model_fields)
    kwargs = {k: v for k, v in attrs.items() if k in allowed}
    raw_heal = kwargs.pop("heal", None)
    if raw_heal is not None:
        from dag_tools.asset_wrappers.dlt_heal import HealSettings

        kwargs["heal"] = HealSettings.model_validate(raw_heal)
    kwargs.setdefault("name", pipeline)
    if limit is not None:
        kwargs["limit"] = limit

    destination_override = _destination(destination)

    return build_dlt_runnables(
        read_from,
        source_config,
        dest_config,
        DltAssetGroupConfig(**kwargs),
        query_callback=query_callback,
        staging_config=attributes.get("staging_config"),
        destination_override=destination_override,
    )


def _has_reference(attributes: Dict[str, Any]) -> bool:
    from dag_tools.components.dlt_pipeline.connections import is_reference
    from dag_tools.components.dlt_pipeline.lance_upstream import is_component_upstream
    from dag_tools.components.dlt_pipeline.upstream import is_upstream

    source = attributes.get("source_config") or {}
    return (
        # source_config.connection is also a source kind's own block (SystemLink);
        # only {component, name} names another file. io_manager has no other meaning.
        is_reference(source.get("connection"))
        or is_upstream(source.get("upstream"))
        or (source.get("type") == "lance" and is_component_upstream(source.get("upstream")))
        or "io_manager" in (attributes.get("dest_config") or {})
    )


def _resolve_references(
    path: str,
    attributes: Dict[str, Any],
    pipelines: Dict[str, Any],
    root: Optional[str],
    context: Optional[DevContext] = None,
) -> Tuple[Dict[str, Any], Dict[str, Any], Dict[str, Any], Dict[str, List[Any]]]:
    """``(source_config, dest_config, pipelines, upstream_keys)`` with every reference read."""
    source_config = attributes.get("source_config") or {}
    dest_config = attributes.get("dest_config") or {}
    if not _has_reference(attributes):
        return source_config, dest_config, pipelines, {}
    from dag_tools.components.dlt_pipeline.upstream import resolve_references

    context = context or DevContext(find_defs_root(path, root))
    try:
        source_config, dest_config, pipelines, keys = resolve_references(
            source_config, dest_config, pipelines, context
        )
    except ValueError as error:
        raise DefsError(f"{path}: {error}") from error
    return source_config, dest_config, pipelines, keys


def all_env_vars(path: str, defs_root: Optional[str] = None) -> List[str]:
    """Every variable the file needs, including those of the components it names.

    A connection, an IO manager resource or an upstream stage lives in another file, so its
    variables are found by reading what the references resolve to.
    """
    doc, names = load_defs(path)
    attributes = doc.get("attributes") or {}
    if not _has_reference(attributes):
        return names
    context = DevContext(find_defs_root(path, defs_root))
    # Listing variables must work with none set, so an upstream stage is read, not built:
    # its file's templates and its destination's references are what this file needs.
    from dag_tools.components.dlt_pipeline.lance_upstream import is_component_upstream
    from dag_tools.components.dlt_pipeline.upstream import is_upstream

    source = dict(attributes.get("source_config") or {})
    extra: List[Any] = []
    ref = source.pop("upstream", None)
    if source.get("type") == "lance" and is_component_upstream(ref):
        try:
            extra.append(getattr(context.load_component(ref["component"]), "destination", {}))
        except (ValueError, AttributeError) as error:
            raise DefsError(f"{path}: {error}") from error
    elif is_upstream(ref):
        from dag_tools.components.dlt_pipeline.connections import resolve_destination_io_manager

        try:
            other = context.load_component(ref["component"])
            extra.append(resolve_destination_io_manager(other.dest_config, {}, context)[0])
        except (ValueError, AttributeError) as error:
            raise DefsError(f"{path}: {error}") from error
    elif ref is not None:
        source["upstream"] = ref
    attributes = {**attributes, "source_config": source}
    source_config, dest_config, _p, _k = _resolve_references(
        path, attributes, attributes.get("pipelines") or {}, None, context
    )
    found = list(names)
    for name in [*context.template_env, *env_ref_names([source_config, dest_config, *extra])]:
        if name not in found:
            found.append(name)
    return found


def _destination(spec: Optional[str]):
    """Resolve ``--destination`` into a dlt destination.

    A bare path or ``duckdb:///path`` gives a local DuckDB file, which is
    the point: run the REAL source -- real reflection, real hints, real
    cursors -- and land it somewhere disposable, so the fast loop needs no
    warehouse credential at all.
    """
    if not spec:
        return None

    import dlt

    if spec.startswith("duckdb://"):
        return dlt.destinations.duckdb(_duckdb_path(spec))
    if spec.endswith(".duckdb") or spec == ":memory:":
        return dlt.destinations.duckdb(spec)
    raise DefsError(
        f"unrecognised --destination {spec!r}. Use a DuckDB path "
        f"(./dev.duckdb, duckdb:///tmp/dev.duckdb, or :memory:); other "
        f"destinations come from the defs file so a local run cannot "
        f"accidentally point at one that needs credentials."
    )


_WINDOWS_DRIVE = re.compile(r"^[A-Za-z]:")


def _duckdb_path(spec: str) -> str:
    """The file a ``duckdb://`` spec names, on POSIX as well as on Windows.

    ``lstrip("/")`` cannot do this job, and the way it failed was silent:
    it turned the absolute ``duckdb:///tmp/dev.duckdb`` -- the spelling
    ``_destination``'s own docstring offers -- into the relative
    ``tmp/dev.duckdb``, so a dev run on POSIX landed beside the current
    directory instead of where it was told and reported success against
    the wrong file. Windows hid it, because there the leading slash really
    is the URL's separator before a drive letter.

    So the two meanings of that slash are told apart rather than stripped
    alike: before a drive letter it is the separator and goes, and
    otherwise it is the first character of an absolute POSIX path and
    stays. A spec naming no absolute path at all is left relative, which
    is what it was before.
    """
    rest = spec[len("duckdb://"):]
    stripped = rest.lstrip("/")
    if _WINDOWS_DRIVE.match(stripped) or not rest.startswith("/"):
        return stripped
    return "/" + stripped
