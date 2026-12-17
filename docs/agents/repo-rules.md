# Repository rules

### 1. Reusability Focus
- **DO NOT** hardcode project-specific logic, bucket names, or table names into this repository. 
- All resources, IO Managers, and sensors must accept configuration at runtime via Dagster's `ConfigurableResource` or `ConfigurableIOManager` patterns so downstream projects can inject their own values.

### 2. Declarative Component First (Dagster 1.12 GA)
- When building new data integration wrappers (e.g., DLT, DBT, Airbyte), use the **Dagster 1.12 GA Component API** (`dagster.components`). The old experimental `dagster-components` library is deprecated.
- New components **MUST** use the `Component, Resolvable, Model` triple-inheritance pattern:
  ```python
  class MyComponent(Component, Resolvable, Model):
      my_field: str
      def build_defs(self, context: ComponentLoadContext) -> Definitions: ...
  ```
- When integrating with event-driven or stateful engines like **Restate**, avoid loose programmatic Python factory scripts. Wrap the existing extractors inside Declarative Components (like `restate_dlt_sync` and `restate_api_sync`).
- Pipeline metadata, hints, and configurations should be offloaded to YAML structure rather than hardcoded Python factory kwargs.
- When defining `@asset` functions inside `build_defs()` with closure variables, use a **factory function** pattern — Dagster 1.12 introspects all function parameters as asset inputs.

### 5. Normalized Configuration Design
- **Dagster Configuration First**: All new components and resources MUST use the Dagster configuration framework (`Config`, `ConfigurableResource`, or `dagster.components` attributes).
- **Wrap & Standardize**: Do not expose raw, pass-through configurations for underlying tools (like `dlt` or `dbt`) directly if they deviate from Dagster's standard practices. Instead, define a Dagster-centric configuration schema that wraps and translates to the native tool's requirements.
- **Component Translation**: The component's `build_defs()` or the resource's initialization logic is responsible for mapping these standardized Dagster inputs into the specific format required by the underlying engine.

### 6. Backwards Compatibility
- Since other repositories (like `pub-tools`) depend on `dag-tools`, **DO NOT** make breaking changes to function signatures or export names without explicit approval from the user. 
- If adding a new feature to an existing shared component, make the new parameters optional with sensible defaults.
- **A local Dagster 1.10.19 floor environment is built from CI's install list, unchanged.** That list is the step
  "Install with dagster pinned to the floor" in the `dagster-floor` job of `.github/workflows/test.yml`. It includes
  `acryl-datahub>=1.3.1,<1.4` and `acryl-datahub-dagster-plugin>=1.3.1,<1.4`, which pair it by hand with dagster-dbt
  0.26.19 (the `datahub` extra itself now allows up to 1.10). Leave them out and 23 tests fail on `name 'DatasetUrn' is not defined`. Ten fail directly. In the other
  thirteen, `create_dlt_assets` catches the NameError, prints "could not be instantiated" and drops the dlt asset
  group. The 23 failures look like a Windows difference, but they are not one. On Windows, with uv:
  `uv venv --python 3.11 <dir>`, then `uv pip install --python <dir>/Scripts/python.exe` followed by that step's
  arguments, then run the suite through the lock with that interpreter and `--ignore=dag_tools_tests/test_s3_sensor.py`.
  Measured on 2026-12-02 at 6199ef7: Windows had 4387 passed and 29 skipped; CI had 4385 passed and 31 skipped.
- **The oldest blocking matrix entry in `test.yml` tests every floor we declare (Python and pylance).** `dag_tools_tests/test_python_floor_in_ci.py` holds `pyproject.toml` and CI in lockstep; change one and that test names the other. Every Python a classifier claims has a blocking matrix entry, and the same test fails on a claim with no job.
- **The Windows half of the merge gate is the `test-windows` job in `test.yml`:** Python 3.12, the full suite, the same dependency-skip guard as the Linux matrix. `dag_tools_tests/test_windows_ci_job.py` pins it. It is a single job without a python matrix, because `test_python_floor_in_ci.py` expects exactly one blocking job that varies Python.
- **Line endings are set by the root `.gitattributes` (`* text=auto eol=lf`), not by anyone's git settings.** A new binary file type needs a `binary` rule there; `dag_tools_tests/test_line_endings.py` names the file that lacks one. The Windows CI job sets no `core.autocrlf`, so it proves a default Windows clone passes. Do not add the setting back to turn that job green.
- **Parse an ISO timestamp with `dag_tools.utils.isotime.parse_iso_datetime`, not `datetime.fromisoformat`.** 3.10's `fromisoformat` refuses a trailing `Z` that 3.11 accepts; `test_iso_datetime_floor.py` pins each call site.

### 7. Maintaining the Documentation Trifecta
As an agent operating on this project, part of your job is self-maintenance of the AI guardrails.
If you add a new category of common tool (e.g., a new suite of dbt wrappers), you MUST concurrently update:
1.  `llms.txt` (if the domain/intent changes).
2.  `.cursorrules` (if the enforced stack rules change).
3.  `README.md` (to document the new tools for human developers).
