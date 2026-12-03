# Contributing

## Setup

```bash
python -m venv .venv && source .venv/bin/activate
make install
make demo      # proves the whole pipeline runs locally
```

## Before opening a pull request

```bash
make ci        # ruff · mypy --strict · pytest
```

CI runs the same commands plus a full `dbt build` against synthetic partitions,
and asserts that a second build leaves the fact row count unchanged.

## Conventions

- **Business logic lives in `src/stratus/`, never in a Dagster asset.** Assets
  are thin wrappers so the logic stays unit-testable without an orchestrator.
- **Tests target failure modes.** A test that only proves the happy path works
  adds coverage and not much else; the valuable tests here are the ones that
  pin down what happens when the CDN lies, the process dies, or the schema moves.
- **No network in unit tests.** Use `httpx.MockTransport` and the fixture
  generator in `scripts/`.
- **Comments explain *why*.** If a line needs a comment to say what it does, it
  usually wants rewriting instead.

## Adding a model

1. Staging models rename, cast and derive. They do not filter.
2. Mart models apply business rules and carry schema tests in `_marts.yml`.
3. Anything that could fan out a join needs a reconciliation test in `dbt/tests/`.
4. Document the grain in a comment at the top of the file.

## Architecture decisions

Material changes to the layering, the engine or the orchestrator get an ADR in
`docs/adr/`. Keep the Consequences section honest — the "Bad" subsection is the
part a future reader actually needs.
