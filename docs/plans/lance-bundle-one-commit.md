# Lance writer: write each table's bundle as one commit

Status: accepted 2026-12-09, with the architect's three rulings recorded under "Rulings" at
the end. D1 differs from the recommendation the note made. Nothing is built yet; the build
comes in a later release, when Chris says so. The measurements come from a spike that is not
part of the repository.

The note proposes one commit **per table**. It does not propose one commit across tables.

## Problem

`LanceWriter` (`dag_tools/documents/lance_writer.py`) makes a bundle idempotent by deleting
first and appending afterwards. For each table:

1. `begin_bundle` creates any table that is missing (one commit), then calls
   `ds.delete("source_bundle = '<key>'")` (one commit).
2. Each flush from the engine (`destination.flush_rows`, `flush_attachment_bytes`) calls
   `write_dataset(mode="append")` (one commit per flush).

So one bundle adds 1 + (number of flushes) versions to every table. While that happens,
a reader of the table can see three states that never existed as a whole:

- **Bundle missing.** The delete has committed and no append has yet.
- **Bundle partial.** Some flushes have committed.
- **After a crash, either of those stays.** A run that dies between commits leaves the
  bundle missing or partial until someone re-runs it. The writer's docstring says
  re-running repairs it, and it does. The table is wrong until then.

Three things depend on these windows never being seen:

- **The per-destination Dagster pool**, with `write_concurrency: 1` by default.
  `docs/DOCUMENT_TABLES.md` (write concurrency) records the reason: two runs of the same
  bundle that interleave delete, delete, append, append make the bundle land twice.
- **The lance dlt source's `range_start: open` default** on the stamp column
  (`dag_tools/components/dlt_pipeline/lance_upstream.py`). It is safe only because the
  shared pool means a load sees complete bundles.
- **The refusal of `write_concurrency > 1` together with a cursor** on a lance source with an
  upstream.

Each of those holds only while every reader and writer goes through the pool. A reader
outside Dagster is not in the pool. Neither is a deployment whose run coordinator ignores
pools.

## Proposal

Make each table's change for one bundle a single Lance commit: an `Update` operation that
removes the bundle's old rows and adds its new ones together.

For each table:

1. **Begin:** open the dataset and record its version as `read_version`. If the table is
   missing, create it empty, as now. That remains its own commit, and a reader that sees
   an empty table is not misled.
2. **Each flush:** call `lance.fragment.write_fragments(batch, uri, schema=schema)`. This
   writes data files and returns `FragmentMetadata`, but commits nothing. Keep the list.
   Memory per flush is one `FragmentMetadata`, not the rows. The engine keeps its push
   model and the flush settings mean what they mean today.
3. **Finish:**
   - Find the fragments that hold the bundle's old rows. Filter on `source_bundle` with
     `with_row_address=True`; the fragment id is `address >> 32`. The filter uses the
     existing BTREE index on `source_bundle`, so the cost depends on the bundle, not on
     the table.
   - Call `LanceFragment.delete(predicate)` on only those fragments. A fragment that comes
     back as `None` is removed; one that comes back as new metadata is updated.
   - Commit once:
     ```text
     LanceDataset.commit(uri,
         LanceOperation.Update(removed_fragment_ids=..., updated_fragments=..., new_fragments=...),
         read_version=read_version)
     ```

The rest stays as it is:

- **`WriteResult`** keeps `deleted`, `appended`, `created` and `versions`. `deleted` comes
  from a `count_rows(predicate)` at begin, because `LanceFragment.delete` returns no count.
- **The schema check** stays where it is.
- **Compaction, indexes and cleanup** are not touched.

`_rejects` is a table like any other and gets the same treatment.

## What was measured

The spike built one table with a blob column and two bundles: `a` with 1,000 rows over 3
fragments, and `b` with 500 rows in 1 fragment. It added a BTREE index on `source_bundle`,
then replaced `a` with 700 rows written in two flushes and committed as above. The results
were the same in all three environments:

| | pylance 14.0.3, Python 3.12.11, Windows | pylance 15.0.0, Python 3.10.12, Linux | pylance 15.0.0, Python 3.12.13, Linux |
|---|---|---|---|
| Version unchanged after `write_fragments`, before the commit | yes | yes | yes |
| A reader meanwhile still sees all 1,000 old rows of `a` | yes | yes | yes |
| Versions added by the bundle replace | 1 | 1 | 1 |
| Rows after the commit: `a` / `b` | 700 / 500 | 700 / 500 | 700 / 500 |
| Fragments touched / total | 3 / 4 | 3 / 4 | 3 / 4 |
| Blob column readable with `take_blobs` afterwards | yes | yes | yes |
| `source_bundle` filter still uses the index after the commit | yes | yes | yes |
| Second commit of the **same** bundle against the old `read_version` | refused, `CommitConflictError` | refused | refused |
| Commit of **another** bundle against the same old `read_version`, after a third writer appended | accepted; a=700, b=40, c=10 | accepted, same counts | accepted, same counts |
| `write_fragments` with no commit (a run that died) leaves the table unchanged | yes | yes | yes |
| `cleanup_old_versions(older_than=0, delete_unverified=True)` removes those orphan files | yes, 112,144 B | yes, 112,146 B | yes, 112,146 B |

## What it buys

- **A reader sees each table either before or after a bundle, never in between.** This
  holds for every reader, including those outside the pool.
- **A run that dies leaves the old bundle in place,** where today it leaves it missing or
  partial. Re-running still repairs it.
- **The duplicate-bundle failure becomes a refused commit.** Two runs of the same bundle
  delete the same fragments. Lance refuses the second commit with `CommitConflictError`
  where today it silently lands the bundle twice. The run fails visibly and can be retried.
- **Each table gets one version per bundle instead of 1 + flushes.** Fewer manifests, so
  less to compact and clean up.

## What it does not buy

- **Atomicity across tables.** Each table is its own Lance dataset with its own manifest.
  Lance 14 and 15 offer no commit that spans datasets. A reader that joins two tables can
  still see bundle `k` new in one and old in the other, for the time between the two
  commits. A load needs a bundle to be whole across its tables, so **the shared pool is
  kept** (D1). The pool is what guarantees it, by stopping a load from overlapping an ingest.
- **Safe concurrency on S3.** Conflict detection is only as good as the store's commit.
  S3 needs a commit lock or conditional writes, as now. Nothing here was run on S3.
- **A reason to raise `write_concurrency` by default.** Different bundles do commit
  concurrently (measured above). But a compacted fragment holds rows of several bundles, and
  two bundles in the same fragment are expected to conflict. Whether Lance's own commit retry
  resolves that case was not measured, and a retry loop in the writer is not designed here.

## Orphan files

A run that dies after `write_fragments` leaves data files that no version references.
Lance's cleanup removes files that no version references, but it removes ones younger than
its verification window only with `delete_unverified=True`.

The maintenance job already calls `cleanup_old_versions(older_than=7 days)`, so these files
should go at the first maintenance run after they are a week old. The spike measured only the
`delete_unverified=True` path, so this needs a test before it is relied on. Until then they
cost disk space, not correctness.

## Library version

The proposal uses:

- `lance.fragment.write_fragments`
- `LanceFragment.delete(predicate)`
- `LanceOperation.Update(removed_fragment_ids, updated_fragments, new_fragments)`
- `LanceDataset.commit(..., read_version=...)`
- `with_row_address=True` on a filtered read

**It needs no change to the pin.** All five are present and behave as measured above on
pylance 14.0.3, the floor of the `lance` extra (`pylance>=14.0.3,<16`), and on 15.0.0, the
newest version the extra allows. Versions older than 14.0.3 were not tried, and the extra
does not allow them. A move to 16 would mean running the spike again against it before the
cap is raised.

`write_fragments(..., return_transaction=True)` and `LanceDataset.commit_batch` exist in
14.0.3 as well. The proposal does not need either.

## Tests the change would add

- **Crash safety.** A bundle replace adds exactly one version per table. A reader opened
  between flushes sees the old bundle. A run killed after `write_fragments` leaves counts
  unchanged.
- **Same bundle twice.** A second writer of the same bundle against an old version fails
  with a conflict; it no longer lands the bundle twice. This replaces the "lands twice" row
  in `docs/DOCUMENT_TABLES.md`, which then describes a refused commit.
- **Compacted fragments.** A bundle whose rows share a compacted fragment with other bundles
  is replaced correctly: the other bundles' rows survive.
- **Unchanged behaviour.** The existing idempotence and blob tests pass unchanged.

## Rulings

The architect ruled on 2026-12-09. Each ruling below gives the question as the note put it,
the recommendation, and the ruling.

- **D1. Consistency across tables.** The question was whether any reader needs a bundle to be
  whole across its tables. The recommendation was no, recording the gap as a limit.

  **Ruled differently from the recommendation: a load does need it, so the shared pool
  stays.** One commit per table is still worth building, because it keeps each table safe
  from half-written bundles and from partial data after a crash. It does not make a bundle
  appear in all its tables at once. The pool guarantees that today, by stopping a load from
  overlapping an ingest.

  This is recorded as a limit of the one-commit change, and it is the reason the pool is
  kept. Dropping the pool is a separate decision, for when someone needs ingest and load to
  run together.
- **D2. `write_concurrency > 1` with a cursor on a lance source with an upstream.**
  **Ruled as recommended: keep refusing it.** One commit per table does not remove the reason
  for the refusal. Bundles could still commit out of order, and a cursor could skip one for
  good. Revisit only after concurrent commits are measured on the deployment's object store.
- **D3. A commit conflict (`CommitConflictError`).** **Ruled as recommended: fail the run;
  no retry inside the write.** With one writer per destination, a conflict means a second
  writer exists that shouldn't, and a silent retry would hide that. A bundle is safe to
  re-run, so the normal run retry covers a genuine transient failure.
