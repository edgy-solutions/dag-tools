#!/usr/bin/env python
"""Time the two ``snowflake_bulk`` transports on one table and print rows per second.

Opt-in. It reads a real warehouse and writes a real destination, so it does nothing unless
``--yes-run-against-snowflake`` is given. Tests and CI never run it.

Credentials come from these environment variables (nothing is read from a file):

    SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD   required
    SNOWFLAKE_WAREHOUSE, SNOWFLAKE_ROLE                     optional

The destination is a dlt destination name (``clickhouse``, ``duckdb``; its login comes from
dlt's usual configuration and environment) or a path ending ``.duckdb``. Each transport loads
into its own dataset, ``<dataset>_arrow`` and ``<dataset>_unload``, with ``replace``.

    python scripts/benchmark_snowflake_bulk.py --table ORDERS --database DB --schema PUBLIC \\
        --destination bench.duckdb --yes-run-against-snowflake
"""
import argparse
import os
import sys
import time
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Sequence

REQUIRED_ENV = ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD")
OPTIONAL_ENV = ("SNOWFLAKE_WAREHOUSE", "SNOWFLAKE_ROLE")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Time the arrow and unload transports of a snowflake_bulk read for one table.",
        epilog=(
            "Credentials: environment variables "
            + ", ".join(REQUIRED_ENV) + " (required) and " + ", ".join(OPTIONAL_ENV) + " (optional)."
        ),
    )
    parser.add_argument("--table", required=True, help="the table to read")
    parser.add_argument("--database", required=True, help="the source database")
    parser.add_argument("--schema", required=True, help="the source schema")
    parser.add_argument("--destination", required=True,
                        help="a dlt destination name, or a path ending .duckdb")
    parser.add_argument("--dataset", default="bulk_benchmark", help="destination dataset prefix")
    parser.add_argument("--transport", choices=["arrow", "unload", "both"], default="both")
    parser.add_argument("--yes-run-against-snowflake", action="store_true",
                        help="required: read the warehouse and write the destination")
    return parser


def credentials_from_env() -> Dict[str, Any]:
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        raise SystemExit(f"missing environment variables: {', '.join(missing)}")
    out: Dict[str, Any] = {
        "account": os.environ["SNOWFLAKE_ACCOUNT"],
        "user": os.environ["SNOWFLAKE_USER"],
        "password": os.environ["SNOWFLAKE_PASSWORD"],
    }
    if os.environ.get("SNOWFLAKE_WAREHOUSE"):
        out["warehouse"] = os.environ["SNOWFLAKE_WAREHOUSE"]
    if os.environ.get("SNOWFLAKE_ROLE"):
        out["role"] = os.environ["SNOWFLAKE_ROLE"]
    return out


def time_transport(args: argparse.Namespace, transport: str, credentials: Dict[str, Any]) -> float:
    import dlt

    from dag_tools.asset_wrappers.sources.snowflake_bulk import build_bulk_source

    base = {
        "tables": [args.table], "source": {args.table: [args.database, args.schema, args.table]},
        "creds": SimpleNamespace(drivername="snowflake_bulk", database=args.database, schema=args.schema),
        "source_config": {
            "type": "snowflake_bulk", "database": args.database, "schema": args.schema,
            "credentials": credentials,
        },
        "dest": {"driver": None},
    }
    config = SimpleNamespace(
        table_specs={args.table: SimpleNamespace(cursor=None, transport=transport)},
        pipeline_kwargs={"write_disposition": "replace"},
    )
    destination = dlt.destinations.duckdb(args.destination) if args.destination.endswith(".duckdb") \
        else args.destination
    pipeline = dlt.pipeline(
        f"bulk_benchmark_{transport}", destination=destination, dataset_name=f"{args.dataset}_{transport}",
    )
    started = time.monotonic()
    pipeline.run(build_bulk_source(base, config))
    return time.monotonic() - started


def count_rows(args: argparse.Namespace, transport: str) -> Optional[int]:
    import dlt

    pipeline = dlt.attach(f"bulk_benchmark_{transport}")
    with pipeline.sql_client() as client:
        with client.execute_query(f"SELECT COUNT(*) FROM {client.make_qualified_table_name(args.table.lower())}") as cur:
            row = cur.fetchone()
    return int(row[0]) if row else None


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.yes_run_against_snowflake:
        parser.error("refusing to run: pass --yes-run-against-snowflake to read the warehouse")
    credentials = credentials_from_env()
    transports: List[str] = ["arrow", "unload"] if args.transport == "both" else [args.transport]
    for transport in transports:
        seconds = time_transport(args, transport, credentials)
        rows = count_rows(args, transport)
        rate = f"{rows / seconds:,.0f} rows/s" if rows and seconds else "n/a"
        print(f"{transport}: {rows} rows in {seconds:.1f}s = {rate}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
