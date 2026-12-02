# Publishing `ev_versions` on the sandbox

Prepared 2026-12-01. The asset is registered in the code. Nothing below has been
applied: not released, pinned, materialized, granted or deployed.

**No step starts before 9 December 2026** (architect, via Chris, 2026-12-01).

The architect chose `ev_versions` over `program_b_versions`, which merged in #181
and was never released. The CSV is fin's, copied byte for byte from
`tests/fixtures/ev_versions/ev_versions.csv` at invincible-agent 0423fd08, the head
of fin's #624 (open). Its sha256 starts `83eaa1b6acba`. If #624 changes the CSV
before it merges, copy it again. The contract is fin's `contracts/ev_versions.yaml`,
which the agent image carries, so no chart change is needed to deliver it.

The dataset URN is `urn:li:dataset:(urn:li:dataPlatform:s3,ev_versions,PROD)`. A
test derives it from the broker, and fin's contract names the same one.

## Steps, in order

| # | Who | Step | Done when |
|---|---|---|---|
| 1 | dag-tools, on Chris's word | Release the version that carries the asset | the release's image record lists the new digest |
| 2 | invincible-agent | Pin the new `user-deployment` digest in the chart (`global.imageDigests`) | the code location lists `ev_versions` after the roll |
| 3 | fin, with Chris's yes on its members | Merge #624 (contract, sample rows, program members); Chris syncs | the sample rows load |
| 4 | whoever rolls | Roll, then materialize the asset once by hand | the run succeeds |
| 5 | whoever rolls | Run `scripts/diagnose_unadvertised_assets.py`, then the catalog sync | the asset has a directory object |
| 6 | dag-tools | Tell fin the URN the broker shows | fin has it |
| 7 | fin, with Chris's yes | Merge the one-row grant PR; Chris syncs Topaz | both version questions answer |

Steps 2 and 3 can go in one roll. Step 7 has to follow step 5, because grant sync
refuses the whole grant file (exit 3) while a row names a dataset that has no
directory object.

## Undoing it

Remove the grant and sync, then pin the previous digest. The asset disappears from
the code location. Its parquet stays in the bucket until someone deletes it.
