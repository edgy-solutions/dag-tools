# Publishing `program_b_versions` on the sandbox

Prepared 2026-11-30. Nothing here has been applied: not merged, released,
materialized, granted or deployed.

The rows are those of fin's test fixture, generated from `PLAN` in
`tests/finance/test_the_version_is_a_declared_dimension.py` at invincible-agent
098abc29. The contract they answer is
`tests/fixtures/fin_program_b/contracts/program_b_versions.yaml`, same commit.
If fin changes either, regenerate the CSV before step 1.

The dataset URN is
`urn:li:dataset:(urn:li:dataPlatform:s3,program_b_versions,PROD)`. A test derives
it from the broker, and fin's test names the same one.

## Steps, in order

| # | Who | Step | Done when |
|---|---|---|---|
| 1 | dag-tools, on Chris's word | Merge this and release it | the release's image record lists the new digest |
| 2 | invincible-agent | Pin the new `user-deployment` digest in the chart (`global.imageDigests`) and roll | the code location lists `program_b_versions` |
| 3 | whoever rolls | Materialize the asset once, by hand | the run succeeds |
| 4 | whoever rolls | Run `scripts/diagnose_unadvertised_assets.py` | it does not report the asset |
| 5 | Chris | Grant readers on the URN (`policy/asset_grants.yaml`) and sync | a granted caller reads it and an ungranted one is refused |
| 6 | Chris | Make the reader a member of the CSV's program (`policy/program_members.yaml`), if not one already | the member's row-scoped read returns rows |
| 7 | fin | Ship the contract, the calendar `program_b_445` and the dataset rows as an overlay | engine-fin starts and the comparison answers |

Step 5 has to follow step 3. The catalog sync creates the dataset's directory
object, and grant sync refuses a grant on an object that does not exist.
`ev_fixture` failed that way (exit 3).

## What has to be settled first

- **How fin's contract reaches the engine.** `DATASET_CONTRACT_DIR` is read in
  `agent_fleet/utils/dataset_contracts.py` and no file under the chart sets it.
  Without a delivery path, step 7 has nowhere to put the contract. Fin's to rule.
- **The calendar must arrive no later than the contract.** When `FIN_DATASET_URN`
  is set, engine-fin stops at boot if the contract named by `FIN_DATASET_CONTRACT`
  names a calendar no file declares.
- **A row on this dataset must list its version in `inputs.params`.** Amounts from
  several versions must never be summed together.

## Undoing it

Remove the grants and sync, then pin the previous digest. The asset disappears
from the code location. Its parquet stays in the bucket until someone deletes it.
