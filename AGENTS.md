# Guide for AI agents working on dag-tools

This file is short on purpose. Do not append lessons here. Put them in
docs/agents/, one file per area, and add one line to the index below.

## Before you change code
1. Read only the guide for the area you are touching (index below).
2. Do NOT read README.md, llms.txt, .cursorrules or CHANGELOG.md in full.
   Search them for what you need.
3. Never read a previous session's transcript. Ask Chris a specific question.

## Rules that always apply
- This is a shared library. No project-specific names, buckets or tables.
- Configuration arrives at runtime through Dagster resources and components.
- New integration wrappers use the Dagster component API:
  `class X(Component, Resolvable, Model)`.
- Package manager is uv. Type hints are required.
- Only the owner lane commits here. Merge commits only, no force push.
- A refused command or hook means stop and report.
- Every changelog entry says whether a signature, export or default changed.
- Keep tool output small: one question per command, and cap long output.

## Index of area guides
- docs/agents/qual-probes.md — probe status, probe runner, synthetic coverage (Q6),
  IO round trip (Q2), synthetic probes (§4g-1, §4g0, §4g0a, §4g2, §4g1).
- docs/agents/qual-runs.md — verdict, preflight, run execution and GraphQL,
  equivalence classes, qualification manifest (§4h, §4g, §4f, §4e, §4d).
- docs/agents/qual-registry.md — survey, qualification registry, inventory contract (§4c, §4b, §4a).
- docs/agents/gateway.md — refusal reasons and counts, the image's signature support,
  internal doors, the listing door, the delegate reader, the EV refusal fixture (§4o-1, §4o-2, §4o-4, §4o-6, §4o-7, §4k-1).
- docs/agents/broker.md — ticket identity, unminted posture, as-of readers (§4o, §4o-3, §4o-5).
- docs/agents/release-images.md — build-containers.yml, image record, chart on the release (§8).
- docs/agents/restate.md — durable state machines, double-writes, worker deployment (§3, §4).
- docs/agents/otel-api-sync.md — the engine, the component, sessions and concurrency (§4a).
- docs/agents/schedules.md — ScheduleComponent, cross-pipeline schedules, missing keys, exclusions (§4x).
- docs/agents/dlt.md — source kinds, per-pipeline schedules (§4p), the snowflake_bulk kind.
- docs/agents/airbyte.md — AirbyteComponent, keys, credentials, recorded state (§4t).
- docs/agents/connections.md — ConnectionsComponent, settings shapes, env references (§4v).
- docs/agents/databricks.md — DatabricksTaskComponent, the Pipes transport (§4u).
- docs/agents/systemlink.md — Test Monitor source kind, measurements, mfg_trace (§4q, §4r).
- docs/agents/documents.md — document profiling, mapping, DocumentTablesComponent (§4s).
- docs/agents/classification.md — the dimensions file, asset of record, propagation (§4l, §4n).
- docs/agents/warehouse-source.md — labelling rules, WarehouseSourceComponent (§4m).
- docs/agents/audit.md — ReadAuditComponent, TaggedWarehouseComponent (§4j).
- docs/agents/contract-mapping.md — ContractMappingComponent (§4k).
- docs/agents/dbt-datahub.md — CustomDbtProjectComponent (§4i).
- docs/agents/datahub-audit.md — the read-only URN audit command (§4y).
- docs/agents/datahub-characterization.md — what dag-tools publishes to DataHub, recorded per platform (§4z).
- docs/agents/project-defs.md — the generic entry point, names checked across components (§4w).
- docs/agents/repo-rules.md — reuse, components, configuration, backwards compatibility,
  which docs move together (§1, §2, §5, §6, §7).
- Comments citing "AGENTS.md" with a section number (§4l, section 6) mean the
  guide whose line above lists that section. Two sections
  are numbered 4a: one is OTel, one is the inventory contract.
