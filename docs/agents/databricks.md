# Databricks

### 4u. Databricks tasks (`dag_tools.components.databricks_task`, `DatabricksTaskComponent`)
*Each entry of `tasks` is one asset, materialized by a one-time run (`jobs/runs/submit`). `component.py` is the YAML and the request, `runner.py` submits and waits, `pipes.py` is the Dagster Pipes transport.*

- **No `dagster-databricks` dependency.** It caps `databricks-sdk` below what `dlt[databricks]` installs, and brings pyspark. Pipes itself is in Dagster core.
- **`task` and `submit` reach the API unparsed.** The SDK's `from_dict` drops fields it does not know, silently. `_AsIs` carries a plain mapping through `jobs.submit`. Regression: `test_the_request_is_the_rest_apis_own`.
- **A string stays a string.** Dagster's resolver reads a string as a Python literal where it can, so `"1.10"` would be sent as `1.1`. `_as_written` resolves only strings with a template in them. A new free-form field takes the `Settings` type. Regression: `test_strings_reach_the_api_as_strings`.
- **A run we stop waiting for is cancelled and the reason is re-raised.** An interrupted step must not materialize. Regression: `test_an_interrupted_run_is_cancelled_and_not_materialized`.
- **Only `SUCCESS` is success.** A cancelled or skipped run fails the asset.
- **Every submit carries an idempotency token of its own.** The SDK repeats a request whose answer was lost.
- **A notebook gets the Pipes parameters as widgets; a script or wheel gets them as arguments.** Other task types take neither and run without Pipes. `extras` on one of those is refused.
- **One files API serves both transports.** `client.dbfs` takes `/Volumes/...` too. The notebook-side DBFS classes prepend `/dbfs`, so they are given paths without `dbfs:`.
- **Serverless cannot reach DBFS.** A Pipes task without a cluster and with a DBFS root is refused when the location loads.
- **A message file may be read half written.** The reader takes it once its last line parses. A raised error would end the reader thread, so a failed read is retried. Regression: `test_a_half_written_message_file_is_read_later`.
- **The workspace login is read when a run starts.** An unset variable is an error; without one the SDK would look for some other login.
- **`EnvVar` is a `str` of the variable's name.** `build_databricks_defs` turns it back into a reference before the YAML resolver can take it for a value.
- **The tests use the real SDK against a local HTTP server.** No mock stands in for `WorkspaceClient`, so a change in the SDK's calls shows.
