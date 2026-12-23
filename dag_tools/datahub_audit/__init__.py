"""Read-only audit of how a DataHub catalog names the same dataset.

Imports neither Dagster nor acryl-datahub; the only I/O is GraphQL ``query``
operations held in :mod:`dag_tools.datahub_audit.queries`.
"""
