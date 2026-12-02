# Project entry point and names across stages

### 4w. `dag_tools.project_defs` (`defs`, `check_stage_names`)
*One module a code location points at, so a deployment is YAML alone: no per-deployment `definitions.py`.*

- **The wiring.** `python_module: {module_name: dag_tools.project_defs, attribute: defs}` and `DAG_TOOLS_PROJECT_ROOT=<dir>`. `defs` is a `@dg.definitions` function; it needs Dagster 1.11+ and is refused by name below that, with the installed version. An unset variable, a path that is not a directory and a root with no config file are each refused naming the variable and the path.
- **The smallest layout has no Python file.** `<root>/dg.toml` holds `[project]` and `root_module = "<module>"`; each component is `<root>/<module>/defs/<folder>/defs.yaml`. `<module>` and `defs` need no `__init__.py` (namespace packages). `dag_tools_tests/test_project_defs.py::Project` builds it. The root, and `<root>/src` if there is one, go first on `sys.path`, once.
- **It builds through one `dagster.ComponentTree`.** That is what `load_from_defs_folder` does, so `check_stage_names(tree)` reads the same loaded components and the same built definitions: nothing loads or builds twice. The decl walk (`find_root_decl().iterate_all_component_decls()`, `decl.path`) is not marked `@public` by Dagster.
- **Why names are checked across components.** `_claim_names` covers one `DltPipelineComponent`. A dlt -> dbt -> dlt chain spreads stages over several folders, and two with one pipeline name share dlt state (`<name>_pipeline`) without any error. The name is `pipeline_name(key, attributes)` in `dlt_pipeline/component.py`, the one derivation the build uses. Dagster refuses a repeated asset key too, naming only the key; the check names both files. Only YAML components are looked at for keys, not Python files.
- **Not covered.** Other components' own names (otel, systemlink, tagged warehouse pipelines) are not compared.
