import logging
import os
import shutil
import yaml
from pathlib import Path
from dataclasses import dataclass
from functools import cached_property
from subprocess import Popen, PIPE, STDOUT
from types import SimpleNamespace
from typing import Annotated, Any, Dict, Iterator, List, Mapping, Optional, Union

import dagster as dg
from dagster import AssetExecutionContext, EnvVar
from dagster.components import ResolutionContext
from dagster.components.resolved.model import Resolver
from dagster_dbt import DbtCliResource, DbtProjectComponent

from dag_tools.components.connections import datahub as _datahub
from dag_tools.components.dbt_project import connection as _connection
from dag_tools.components.dbt_project.translator import NormalizingDbtTranslator
from dag_tools.utils.settings import as_written, env_refs, is_env_ref, read_env_ref

logger = logging.getLogger(__name__)

_BY_HAND = (
    "{field} names another component; it is read when Dagster loads the code location. "
    "Write the variables in profile_env for a hand-built component"
)

#: The variable that carries DataHub's token to `datahub ingest`. The recipe names it and the
#: CLI expands it, so the token is never written into the recipe file on disk.
_DATAHUB_TOKEN_VARIABLE = "DAG_TOOLS_DATAHUB_SINK_TOKEN"


def _datahub_cli_environment(token: Optional[str]) -> Dict[str, str]:
    """The environment `datahub ingest` runs in: this process's, plus the token and no telemetry.

    The CLI reports usage to its vendor unless told not to. A pipeline should not call out from
    its site's network, and where outbound TLS is intercepted the call only retries and fails.
    An operator who wants it sets DATAHUB_TELEMETRY_ENABLED themselves; that value is kept.
    """
    env = {**os.environ}
    env.setdefault("DATAHUB_TELEMETRY_ENABLED", "false")
    if token:
        env[_DATAHUB_TOKEN_VARIABLE] = token
    return env


@dataclass
class CustomDbtProjectComponent(DbtProjectComponent):
    """A custom DbtProjectComponent that executes Datahub lineage ingestion
    and applies standardized prefix stripping to every key and its upstreams."""

    datahub_config: Annotated[
        Optional[Dict[str, Any]],
        Resolver.default(description="Datahub ingest configuration (requires 'server').")
    ] = None

    k8s_resource_env_prefix: Annotated[
        Optional[str],
        Resolver.default(description=(
            "Env-prefix convention for the dbt run's k8s resources (matches "
            "the deployment pattern used elsewhere in the fleet). When set, "
            "resolve <PREFIX>_CPU_REQUEST / _MEM_REQUEST / _CPU_LIMIT / "
            "_MEM_LIMIT from the code-location environment into the generated "
            "@dbt_assets op's `dagster-k8s/config` tag at defs-load time. The "
            "deployment sets those four env vars (Helm `env:`) and the YAML "
            "just names the prefix. Any explicit `op.tags` are deep-merged on "
            "top. All dbt models run in one op, so this sizes the whole dbt run."
        ))
    ] = None
    k8s_default_cpu: Annotated[
        str, Resolver.default(description="Fallback CPU request when the prefix's "
                                          "<PREFIX>_CPU_REQUEST env var is unset.")
    ] = "500m"
    k8s_default_mem: Annotated[
        str, Resolver.default(description="Fallback memory request when the prefix's "
                                          "<PREFIX>_MEM_REQUEST env var is unset.")
    ] = "1Gi"
    io_manager_key: Annotated[
        Optional[str],
        Resolver.default(description=(
            "The IO manager that reads this project's tables when a Python asset takes one as "
            "input. dbt writes them itself. The resource has to exist in the same Definitions."
        ))
    ] = None
    profile_env: Annotated[
        Optional[Dict[str, Any]],
        Resolver(as_written, model_field_type=Optional[Dict[str, Any]], description=(
            "Environment variables `profiles.yml` reads with `env_var()`, by name. A value of "
            "`{env: NAME}` comes from another variable. They are set in the process that loads "
            "the component, for dbt to inherit."
        ))
    ] = None
    profile_env_placeholder: Annotated[
        Optional[str],
        Resolver.default(description=(
            "While loading (e.g. `prepare-and-package` in an image build without secrets), an "
            "`{env: NAME}` whose NAME is unset sets its variable to this text so `dbt parse` passes. "
            "A run still refuses the unset NAME before dbt starts. A `database` or `schema` from "
            "`connection`/`io_manager` is never given the placeholder (it is part of asset keys) and an "
            "unset one is refused at load. Every `profile_env` entry gets it. It must not be empty: "
            "dbt reads an empty value as missing. Write plain text such as `unset`: Dagster renders "
            "YAML strings natively, so `None`, `true` or a number does not arrive as text."
        ))
    ] = None

    connection: Annotated[
        Optional[Dict[str, str]],
        Resolver(as_written, model_field_type=Optional[Dict[str, str]], description=(
            "`{component: <path under defs>, name: <name>}`: a connection in a ConnectionsComponent "
            "file. Its settings become the variables `profile_env_prefix` names. Needs Dagster 1.12.3."
        ))
    ] = None
    io_manager: Annotated[
        Optional[Dict[str, str]],
        Resolver(as_written, model_field_type=Optional[Dict[str, str]], description=(
            "`{component: <path under defs>, name: <name>}`: a SQL IO manager in a "
            "ConnectionsComponent file. Its login and `schema` become the variables "
            "`profile_env_prefix` names, and its name is the `io_manager_key`."
        ))
    ] = None
    profile_env_prefix: Annotated[
        Optional[str],
        Resolver.default(description=(
            "Required with `connection` or `io_manager`: each setting `key` becomes "
            "`<prefix>_<KEY>`. One trailing `_` on the prefix is ignored."
        ))
    ] = None
    freshness_raise_on_error: Annotated[
        bool,
        Resolver.default(description=(
            "Only with `datahub_config`, which runs `dbt source snapshot-freshness` before the "
            "build. `true` (the default): a failed freshness check, such as a source past its "
            "`error_after`, fails the run and nothing is built. `false`: the failure is logged as "
            "a warning and the build runs; DataHub gets whatever freshness dbt recorded."
        ))
    ] = True

    def __post_init__(self) -> None:
        _datahub.reference(self.datahub_config)  # refuse a bad shape before anything else
        if self.profile_env_placeholder is not None and not self.profile_env_placeholder.strip():
            raise ValueError(
                "profile_env_placeholder is empty; dbt reads an empty value as missing, "
                "so write some text, or leave it out"
            )
        field = _connection.reference_field(self.connection, self.io_manager)
        if field is None and self.profile_env_prefix is not None:
            raise ValueError("profile_env_prefix is written but neither connection nor io_manager is")
        if field is not None:
            if not self.profile_env_prefix:
                raise ValueError(
                    f"{field} needs profile_env_prefix, the start of the variable names profiles.yml reads"
                )
            if field == "io_manager":
                name = (self.io_manager or {})["name"]
                if self.io_manager_key not in (None, name):
                    raise ValueError(
                        f"io_manager_key is {self.io_manager_key!r} but io_manager names {name!r}; "
                        f"they must agree, so drop io_manager_key"
                    )
                self.io_manager_key = name
        # Before anything else: `dagster-dbt project prepare-and-package` parses the project
        # of a component whose definitions it never builds.
        self._set_profile_env()

    @property
    def _reference_field(self) -> Optional[str]:
        return "connection" if self.connection is not None else (
            "io_manager" if self.io_manager is not None else None
        )

    @classmethod
    def load(cls, attributes: Any, context: Any) -> Any:
        """Read the connection here: `prepare-and-package` loads components and never builds defs."""
        component = super().load(attributes, context)
        if component._reference_field is not None:
            component._derive(context)
        if component._datahub_ref is not None:
            component._derive_datahub(context)
        return component

    @property
    def _datahub_ref(self) -> Optional[Mapping[str, str]]:
        return _datahub.reference(self.datahub_config)

    def _derive_datahub(self, context: Any) -> None:
        self._datahub_settings, self._datahub_supplied = _datahub.merged(self.datahub_config or {}, context)

    @property
    def _datahub(self) -> Dict[str, Any]:
        """``datahub_config`` as the publish step reads it: the connection's settings merged in."""
        found = getattr(self, "_datahub_settings", None)
        return found if found is not None else dict(self.datahub_config or {})

    def _derive(self, context: Any) -> None:
        field = self._reference_field or ""
        ref = getattr(self, field)
        derived = _connection.derive(field, ref, self.profile_env_prefix or "", context)
        clash = sorted(set(derived) & set(self.profile_env or {}))
        if clash:
            raise ValueError(
                f"{field} ({ref['component']!r}) sets {clash}, which profile_env also writes; "
                f"one place decides each variable"
            )
        self._derived_env = derived
        self._set_profile_env()

    def _set_profile_env(self, strict: bool = False) -> None:
        """Not every process runs dbt, so an unset reference only matters to one that does."""
        placeholder = self.profile_env_placeholder
        prefix = self.profile_env_prefix or ""
        head = prefix[:-1] if prefix.endswith("_") else prefix
        keyed = {f"{head}_DATABASE", f"{head}_SCHEMA"}
        for label, entries in (
            (self._reference_field, getattr(self, "_derived_env", None)),
            ("profile_env", self.profile_env),
        ):
            for name, value in (entries or {}).items():
                if value is None:
                    continue
                if not strict and is_env_ref(value) and value["env"] not in os.environ:
                    if placeholder is None:
                        continue
                    if label != "profile_env" and name in keyed:
                        raise ValueError(
                            f"{label}.{name}: environment variable {value['env']} is not set; a database "
                            f"or schema is part of the asset keys, so profile_env_placeholder does not "
                            f"stand in for it - set it for the build"
                        )
                    os.environ.setdefault(name, placeholder)
                    continue
                os.environ[name] = str(read_env_ref(f"{label}.{name}", value))

    def build_defs(self, context: Optional[dg.ComponentLoadContext]) -> dg.Definitions:
        """``context`` may be ``None``, for a hand-written ``Definitions``."""
        if self._datahub_ref is not None and getattr(self, "_datahub_settings", None) is None:
            self._derive_datahub(context)
        if self._reference_field is not None and not getattr(self, "_derived_env", None):
            if context is None or getattr(context, "load_component", None) is None:
                raise ValueError(_BY_HAND.format(field=self._reference_field))
            self._derive(context)
        self._set_profile_env()  # another project may have set the same names since
        build = getattr(self, "build_defs_from_state", None)
        if context is not None or build is None:
            return super().build_defs(context)
        # Without a component tree there is no state to keep, only the project on disk.
        if self.prepare_if_dev:
            self.dbt_project.prepare_if_dev()
        return build(SimpleNamespace(resolution_context=ResolutionContext.default()), None)

    @cached_property
    def _normalizing_translator(self) -> NormalizingDbtTranslator:
        return NormalizingDbtTranslator(self.translation_settings, self.io_manager_key)

    @cached_property
    def translator(self) -> Any:
        base = super().translator
        if hasattr(DbtProjectComponent, "get_asset_spec"):
            return base  # it asks get_asset_spec, below
        return NormalizingDbtTranslator(base.settings, self.io_manager_key, self.translation)

    def get_cli_args(self, context: AssetExecutionContext) -> List[str]:
        base = getattr(super(), "get_cli_args", None)
        return base(context) if base else ["build"]

    def _get_op_spec(self, project: Any) -> Any:
        """Inject env-prefix-resolved k8s resources into the @dbt_assets op
        tags, deep-merging any explicit `op.tags` on top.

        ``_get_op_spec`` is a PRIVATE hook on ``DbtProjectComponent`` and
        does not exist in every dagster-dbt: on 0.26.19 (the release that
        pairs with Dagster 1.10.19) the base class has no such method, and
        calling ``super()`` there raises ``AttributeError: 'super' object
        has no attribute '_get_op_spec'`` at definition-load time -- so the
        whole code location fails to load, not just this component.

        Overriding a private hook means accepting that it can move. When
        it is absent the k8s tag injection is skipped and the component
        still builds; losing a resource hint is a far better outcome than
        an unloadable location. Caught by the CI job that pins Dagster to
        the 1.10.19 floor.
        """
        base = getattr(super(), "_get_op_spec", None)
        if base is None:
            logger.warning(
                "dagster-dbt's DbtProjectComponent has no _get_op_spec on this "
                "version; skipping k8s resource-tag injection for "
                "env_prefix=%r. Upgrade dagster-dbt to restore it.",
                self.k8s_resource_env_prefix,
            )
            return None
        op_spec = base(project)
        if not self.k8s_resource_env_prefix:
            return op_spec
        from dag_tools.utils.k8s import resolve_op_tags_with_env_prefix
        merged = resolve_op_tags_with_env_prefix(
            env_prefix=self.k8s_resource_env_prefix,
            explicit_tags=getattr(op_spec, "tags", None),
            default_cpu=self.k8s_default_cpu,
            default_mem=self.k8s_default_mem,
        )
        return op_spec.model_copy(update={"tags": merged})

    def get_asset_spec(
        self, manifest: Mapping[str, Any], unique_id: str, project: Any
    ) -> dg.AssetSpec:
        """Override to inject our custom AssetKey translation rules natively into Dagster."""
        return self._normalizing_translator.get_asset_spec(manifest, unique_id, project)

    def execute(self, context: AssetExecutionContext, dbt: DbtCliResource) -> Iterator:
        """Override to inject the datahub publishing step during the dbt build."""
        self._set_profile_env(strict=True)

        if not self.datahub_config:
            # Fall back to standard native execution if not integrated
            yield from super().execute(context, dbt)
            return

        # 1. dbt source snapshot-freshness -> sources.json
        #
        # DataHub ingests a *directory* of dbt artifacts: the recipe built in
        # _publish_to_datahub names manifest.json / catalog.json /
        # sources.json / run_results relative to a single cwd. But
        # `DbtCliResource.cli()` mints a FRESH `target/<op>-<run>-<uuid>`
        # directory for every invocation unless handed an explicit
        # `target_path` (dagster_dbt's `_get_unique_target_path`). Left alone,
        # the three dbt calls below scatter their artifacts across three
        # directories and `datahub ingest` dies on the first file it cannot
        # find -- in practice sources.json, which only `source
        # snapshot-freshness` writes. So pin the first invocation's directory
        # and thread it through the rest; then every artifact lands together.
        freshness_invocation = dbt.cli(
            ["source", "snapshot-freshness"],
            context=context,
            raise_on_error=self.freshness_raise_on_error,
        )
        yield from freshness_invocation.stream()
        if not self.freshness_raise_on_error and not freshness_invocation.is_successful():
            context.log.warning(
                "dbt source snapshot-freshness failed; building anyway because "
                "freshness_raise_on_error is false"
            )

        target_path = Path(freshness_invocation.target_path)

        # extract platform
        target_platform = "postgres" # fallback
        try:
            target_platform = freshness_invocation.manifest['metadata'].get('adapter_type', 'postgres')
        except Exception:
            pass

        # 2. dbt build (applies partition/cli-args resolution from base class)
        build_invocation = dbt.cli(
            self.get_cli_args(context), context=context, target_path=target_path
        )
        yield from build_invocation.stream()

        # 3. Handle datahub docs
        # copy run results since documentation build will clobber them
        shutil.copyfile(
            target_path.joinpath("run_results.json"),
            target_path.joinpath("run_results_build.json")
        )

        # Deliberately NO `context=` here. dagster-dbt appends the context's
        # selection (`--select fqn:*`) to any invocation it is given a
        # context for, and that selection does not match sources -- so the
        # catalog came out with models only and DataHub warned "Node missing
        # from catalog: source.<project>.<table>", losing source column
        # schema. A catalog is not a run: it should describe the whole
        # project regardless of which assets this run materialized. Without
        # a context there is also no chance of re-emitting materialization
        # events the build already yielded, so `.wait()` replaces `.stream()`
        # (docs generate produces no node results to stream anyway).
        dbt.cli(["docs", "generate"], target_path=target_path).wait()

        # 4. Publish to datahub
        self._publish_to_datahub(target_path, context, target_platform)

    def _publish_to_datahub(self, run_dir: Path, context: AssetExecutionContext, target_platform: str) -> None:
        """Constructs a transient yaml recipe and executes the external DataHub cli tool."""
        try:
            def _resolve(value: Any) -> Any:
                return value.get_value() if isinstance(value, EnvVar) else value

            settings = self._datahub
            server = settings.get("server", "http://localhost:8080")
            datahub_url = _resolve(server)
            if datahub_url is None and "server" in getattr(self, "_datahub_supplied", {}):
                raise ValueError(
                    f"datahub_config.connection: the server is {{env: {server.env_var_name}}} "
                    f"and {server.env_var_name} is not set"
                )

            # A PAT is required when the metadata service runs with
            # METADATA_SERVICE_AUTH_ENABLED=true (the correct posture, and
            # what the sandbox cluster runs). Same resolution order as
            # DatahubLineageComponent: explicit config, else the standard
            # DATAHUB_TOKEN env var. Without it every request 401s -- and
            # because `infer_dbt_schemas` reads schemaMetadata back out of
            # GMS *before* emitting, the failure surfaces as a source-side
            # HTTPError with zero events produced, not as a sink error.
            token = _resolve(settings.get("token")) or os.environ.get(
                "DATAHUB_TOKEN"
            )

            sink_config: Dict[str, Any] = {'server': datahub_url}
            if token:
                # A reference, not the token: the CLI expands it from its environment.
                sink_config['token'] = "${" + _DATAHUB_TOKEN_VARIABLE + "}"

            recipe = {
                'source': {
                    'type': 'dbt',
                    'config': {
                        'manifest_path': "./manifest.json",
                        'catalog_path': "./catalog.json",
                        'sources_path': "./sources.json",
                        'run_results_paths': ["./run_results_build.json"],
                        "include_column_lineage": True,
                        "infer_dbt_schemas": True,
                        'target_platform': target_platform
                    }
                },
                'sink': {
                    'type': 'datahub-rest',
                    'config': sink_config
                }
            }
            
            recipe_path = run_dir / 'recipe.yaml'
            with open(recipe_path, 'w') as file:
                yaml.dump(recipe, file)

            cmd = [shutil.which("datahub") or "datahub", 'ingest', '-c', str(recipe_path)]
            
            process = Popen(
                cmd, cwd=run_dir, env=_datahub_cli_environment(token), stdout=PIPE, stderr=STDOUT
            )
            output, _ = process.communicate()
            
            if output:
                context.log.info(output.decode("utf-8") if isinstance(output, bytes) else str(output))
            
            if process.returncode != 0:
                context.log.error(f"DataHub ingestion failed with return code {process.returncode}")
                
        except Exception as e:
            context.log.error(f"Failed to publish to DataHub: {e}")


def build_dbt_component(
    attributes: Mapping[str, Any], base_dir: Optional[Union[str, Path]] = None
) -> CustomDbtProjectComponent:
    """The component its YAML ``attributes`` describe. Relative paths are taken from ``base_dir``."""
    attrs = {k: v for k, v in attributes.items() if v is not None}
    if base_dir is not None:
        attrs["project"] = _anchored(attrs.get("project"), Path(base_dir))
    if "profile_env" in attrs:
        attrs["profile_env"] = env_refs(attrs["profile_env"])
    component = CustomDbtProjectComponent.resolve_from_dict(attrs)
    if component._reference_field is not None:
        raise ValueError(_BY_HAND.format(field=component._reference_field))
    if component._datahub_ref is not None:
        raise ValueError(_datahub.BY_HAND)
    return component


def build_dbt_defs(
    attributes: Mapping[str, Any], base_dir: Optional[Union[str, Path]] = None
) -> dg.Definitions:
    """The definitions for one project; the component's body, callable from Python."""
    return build_dbt_component(attributes, base_dir).build_defs(None)


def _anchored(project: Any, base: Path) -> Any:
    if isinstance(project, str):
        return str(base / project)
    if isinstance(project, Mapping) and project.get("project_dir"):
        # dbt reads a relative profiles_dir from the working directory.
        paths = {k: str(base / project[k]) for k in ("project_dir", "profiles_dir") if project.get(k)}
        return {**project, **paths}
    return project
