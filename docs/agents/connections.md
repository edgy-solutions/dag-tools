# Connections

### 4v. Connections (`dag_tools.components.connections`, `ConnectionsComponent`)
*`connections` names each server login once; each entry of `resources` is a Dagster resource built from one. `component.py` holds both the YAML and the rendering.*

- **Env references are `EnvVar`s.** `{env: NAME}` (and `{env, prefix, postfix}`) goes through `update_from_env(eval=False)`, so the variable is read when a run uses the resource. A deployment that lacks another's secrets still loads. `{{ env('X') }}` is read at load, so hosts and secrets are written `{env: X}`. Regression: `test_the_environment_is_read_at_use_not_at_load`.
- **A string stays a string.** Both fields take the `Settings` shape from `dag_tools/utils/settings.py` (shared with the Databricks and dbt components), so `"0123"` is not read as 123. Regression: `test_strings_stay_strings_and_numbers_stay_numbers`.
- **The class's fields decide the layout, not its name.** A `config` field holding a Dagster `Config` is wrapped (SQL). An `fs` field means an object store (Arrow, Delta): the connection's keys become `common` inside the `fs` variant, default `s3`. Anything else is flat. Aliases count (`schema`).
- **Names are matched through synonyms.** `username`/`user`, `host`/`account`, `endpoint_url`/`end_point`/`endpoint`, `access_key_id`, `secret_access_key`, `region`/`region_name`. `protocol` is dropped when the class has no such field. Any other key with no field is refused, naming the entry, the key and the fields.
- **The result equals the hand-written resource.** The tests compare type and `model_dump()` with the Python the component replaces.
- **A connection in another file needs `context.load_component` (Dagster 1.11+).** The path is under `defs`, not relative to the file. On 1.10 it is refused by name, with the installed version. There is no YAML-reading fallback. The path must be a `ConnectionsComponent`.
- **`connection_settings(name)` is the accessor for other components.** Templates resolved, env references already `EnvVar`.
- **Two raw accessors keep `{env: NAME}` as written, for consumers that resolve env themselves (dlt).** `connection_config(name)` is the connection's settings; `resource_config(key, context=None)` is `(class, merged settings)`, the connection first and the entry's own keys on top, `class`/`connection` removed. `connection_settings` and `build_defs` go through them and then apply `update_from_env(eval=False)`, so there is one path.
