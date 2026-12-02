# Connections work: what it replaces, what it sits beside

For: whoever maintains a deployment built on dag-tools (a port of an existing deployment, or the
sample pipelines). Question answered: must my configuration change? **No.** Every piece below is
new and optional. Existing YAML loads and runs as before; the exceptions are listed under
"Behaviour that changed".

Pull requests: #186 (ConnectionsComponent), #188 and #189 (dlt `connection`, `io_manager`, `upstream`),
#191 (dbt `connection`/`io_manager`), #192 (`dagtools dbt`, `dagtools dlt` reading references),
#193 (DataHub connection, entry point, names across stages).

Releases after 0.21.0. Needs Dagster 1.12.3+ only for a reference to another component and for the
entry point; on Dagster 1.10 those are refused by name and everything else is unchanged.

## What each piece replaces

| New (YAML) | Replaces in a deployment today | Sits beside (still works) |
|---|---|---|
| `ConnectionsComponent`: `connections` (server + login once) and `resources` (IO managers and any resource class by dotted path, built from a connection) | A Python `__init__`/`definitions.py` that builds IO managers and resources from a config file; the same login written once per IO manager in each class's spelling | Resources built in Python and passed to `Definitions` |
| dlt `source_config.connection: {component, name}` | Host, port, login and database copied into each pipeline's `source_config` | A written-out `source_config` |
| dlt `dest_config.io_manager: {component, name}` | `dest_config` and `io_manager_key` written separately (and drifting) | A written-out `dest_config` + `io_manager_key` |
| dlt `source_config.upstream: {component, pipeline}` | A second stage copying the first stage's login and schema, and hand-written upstream asset keys in `source` | Hand-written `source` keys |
| dbt `connection:` / `io_manager:` + `profile_env_prefix` | `DBT_<PROJECT>_*` variables set by Python code or kept by hand in `.env` | `profile_env` written by hand (a name set both ways is refused) |
| `datahub_config.connection` on the dbt and DataHub lineage components | DataHub server and token written in every component | `server`/`token` written in `datahub_config` |
| `dag_tools.project_defs` (`defs`), pointed at by the code location, plus `DAG_TOOLS_PROJECT_ROOT` | The per-deployment Python package with its `definitions.py` / `__init__` | A deployment that keeps its own `definitions.py` (it can call `check_stage_names` itself) |
| `dagtools dbt env|run`, `dagtools dlt env|run` reading references, `--env-file`, `--defs-root` | `.env` files holding derived `DBT_*` lines; writing settings out for a local run | Running dbt or dlt by hand |

A project with no Python at all: `<root>/dg.toml` (`[project]`, `root_module = "<module>"`) and
`<root>/<module>/defs/<folder>/defs.yaml`. Secrets and per-environment hosts stay in the
environment as `{env: NAME}` (k8s secrets or `.env`); their names do not change.

## Names across stages
A chain of stages (dlt -> dbt -> dlt) lives in several folders. When the code location loads
through `dag_tools.project_defs`, two `DltPipelineComponent` files that use one pipeline name are
refused, naming both files. Before, they silently shared dlt state. A repeated asset key is refused
naming both files, not only the key. Inside one component the existing check is unchanged.
**A deployment that moves to the entry point may meet this refusal for the first time.** The fix is
a different `name:` on one pipeline.

## Behaviour that changed for existing configuration
- `dagtools dlt` resolves `connection`, `io_manager` and `upstream` instead of refusing them.
- Env templates in files `dagtools` reads also accept `{{ env('NAME') }}` and `{{ env['NAME'] }}`, as
  Dagster does.
- DataHub lineage component: a `server` given as an `EnvVar` (a connection, or Python code) whose
  variable is unset now loads as no server, so the code location loads; before, it failed to load.
  A YAML `{{ env('X') }}` server behaves as before.
- dbt DataHub publish: only when the server comes from a connection, an unset server variable fails
  the publish naming it (logged; the dbt build continues), instead of publishing to localhost.

## Not covered yet
`AirbyteComponent` still finds logins through its env-name templates. `S3SensorComponent` builds its own
S3 resource. The contract-mapping and classification DataHub settings are written per component.
Pipeline names of other source components (OTel, SystemLink, tagged warehouse) are not compared
across files.
