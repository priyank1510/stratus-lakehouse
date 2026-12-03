## What changed

<!-- One paragraph. What does this do, and why now? -->

## Layer touched

- [ ] Ingestion / bronze
- [ ] Contract
- [ ] Silver models
- [ ] Gold marts
- [ ] Orchestration
- [ ] Tooling / CI

## Checks

- [ ] `make ci` passes locally
- [ ] `make demo` still runs end to end
- [ ] New or changed models have schema tests and a documented grain
- [ ] Anything that could fan out a join has a reconciliation test
- [ ] An ADR accompanies any change to the layering, engine or orchestrator

## Backfill impact

<!-- Does this change historical output? If so, which partitions need rebuilding,
     and is the rebuild idempotent? -->
