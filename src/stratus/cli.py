"""Operator-facing CLI.

Everything the orchestrator does is reachable from the command line, which is
what makes an incident at 2am tractable: a single partition can be re-ingested
or re-validated without starting a scheduler.
"""

from __future__ import annotations

from datetime import date, timedelta

import typer
from rich.console import Console
from rich.table import Table

from stratus import __version__, warehouse
from stratus.config import get_settings
from stratus.ingest import ingest_partition
from stratus.logging import configure_logging, get_logger

app = typer.Typer(
    add_completion=False,
    help="Stratus — ELT lakehouse for NYC mobility data.",
    no_args_is_help=True,
)
console = Console()
log = get_logger(__name__)


def _months(start: str, end: str) -> list[str]:
    """Inclusive list of month-start ISO dates between two ISO dates."""
    cursor = date.fromisoformat(start).replace(day=1)
    last = date.fromisoformat(end).replace(day=1)
    out: list[str] = []
    while cursor <= last:
        out.append(cursor.isoformat())
        cursor = (cursor + timedelta(days=32)).replace(day=1)
    return out


@app.callback()
def main(
    log_level: str = typer.Option("INFO", "--log-level", help="DEBUG | INFO | WARNING | ERROR"),
) -> None:
    configure_logging(log_level)


@app.command()
def version() -> None:
    """Print the installed version."""
    console.print(f"stratus-lakehouse [bold cyan]{__version__}[/]")


@app.command()
def ingest(
    dataset: str = typer.Option("yellow", help="Upstream dataset slug: yellow or green."),
    start: str = typer.Option(..., help="First month to ingest, ISO date."),
    end: str = typer.Option(None, help="Last month to ingest, ISO date. Defaults to --start."),
    force: bool = typer.Option(False, help="Re-download partitions that already exist."),
) -> None:
    """Backfill one or more monthly partitions into the bronze layer."""
    settings = get_settings()
    partitions = _months(start, end or start)
    table = Table(title=f"bronze/{dataset}", header_style="bold")
    for column in ("partition", "rows", "bytes", "status"):
        table.add_column(column)

    for partition in partitions:
        result = ingest_partition(dataset, partition, settings=settings, force=force)
        table.add_row(
            partition[:7],
            f"{result.rows:,}",
            f"{result.bytes_written:,}",
            "skipped" if result.skipped else "ingested",
        )
    console.print(table)


@app.command()
def register(
    dataset: str = typer.Option("yellow", help="Dataset whose bronze view to refresh."),
) -> None:
    """(Re)create the DuckDB view over the bronze partitions of a dataset."""
    rows = warehouse.register_bronze_source(dataset)
    console.print(f"registered [bold]bronze.{dataset}_trips[/] over {rows:,} rows")


@app.command()
def sql(statement: str = typer.Argument(..., help="SQL to run against the warehouse.")) -> None:
    """Run an ad-hoc read-only query against the warehouse."""
    for row in warehouse.query(statement):
        console.print(row)


@app.command()
def config() -> None:
    """Show the effective runtime configuration."""
    settings = get_settings()
    table = Table(title="effective settings", header_style="bold")
    table.add_column("key")
    table.add_column("value", overflow="fold")
    for key, value in settings.model_dump().items():
        table.add_row(key, str(value))
    console.print(table)


if __name__ == "__main__":  # pragma: no cover
    app()
