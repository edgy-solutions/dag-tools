# Guide for AI agents working on dag-tools

This file is short on purpose. Do not append lessons here. Put them in
docs/agents/, one file per area, and add one line to the index below.

## Before you change code
1. Read only the guide for the area you are touching (index below).
2. Do NOT read README.md, llms.txt, .cursorrules, CHANGELOG.md or
   docs/agents/full-guide.md in full. Search them for what you need.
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
- docs/agents/full-guide.md — the full former guide. Search it by keyword
  (restate, otel, dlt, gateway, qual, chart) and read only the matching part.
- Comments citing "AGENTS.md" with a section number (§4l, section 6) mean that
  section of docs/agents/full-guide.md.
