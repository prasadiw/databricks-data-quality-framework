# Databricks ETL Data Quality Test Framework

Medallion-architecture (Bronze/Silver/Gold) ETL pipeline with a pytest-based
data quality test suite. Work in progress — built incrementally.

----------------------------------------------------------------------------------

A hands-on data quality framework for the medallion architecture
(Bronze → Silver → Gold) on Databricks, built incrementally to practice
and demonstrate production DQ engineering patterns: schema contracts,
quarantine routing, a reusable rule engine, and a two-lane testing
strategy (logic tests vs. live data validation).

**Status: work in progress, built section by section.** Bronze and
Silver layers are complete and running against Unity Catalog tables;
the pytest suite is written; Gold, CI, and orchestration are next.

## Architecture

````
CSV files (UC Volume)
      |
      v
[Bronze]  raw Delta tables - explicit schema contracts, lineage columns
      |   (_source_file, _ingested_at), record-don't-reject
      v
[Silver]  typed, standardized, deduplicated - rows failing quality rules
      |   are routed to quarantine tables WITH a reason, never dropped
      v
[dq.*]    quarantine tables + check results (audit trail)
      |
      v
[Gold]    business aggregates (next)
````

## The two-lane testing strategy

**Lane 1 - logic tests** (`tests/`, pytest, plain Python):
test the transformation *code* against engineered fixtures with known
expected outcomes. Local Spark, no Databricks required. Run on every
code change.

**Lane 2 - data validation** (`notebooks/04_data_validation`):
the *same rule library* run against live Delta tables as a pipeline
task. Results persist to `dq.check_results`; error-severity failures
gate downstream tasks. Runs every time data moves.

One rule engine (`src/quality_rules.py`), two consumers - no drift
between what CI certifies and what production enforces.

## Repository layout

| Path | Role |
|---|---|
| `src/schemas.py` | Schema contracts per layer (explicit, never inferSchema) |
| `src/quality_rules.py` | Reusable rule engine - checks return structured `DQCheckResult` |
| `src/silver.py` | Silver transforms: try_cast, standardize, dedup, quarantine split |
| `notebooks/01_bronze_ingestion` | CSV to Bronze Delta tables with lineage stamping |
| `notebooks/02_bronze_validation` | Interactive rule-engine checks on Bronze |
| `notebooks/03_silver_transform` | Bronze to Silver + quarantine tables + reconciliation gate |
| `notebooks/04_data_validation` | Lane 2: severity-tiered checks on live tables |
| `tests/` | Lane 1: pytest suite (conftest fixtures + per-transform tests) |
| `data/` | Engineered fixtures - each dirty row targets one specific rule |

## Patterns demonstrated

- **Quarantine (dead-letter) pattern** - bad rows routed with
  `_quarantine_reason`, never silently dropped or passed through
- **Reconciliation accounting** - `input == clean + quarantined + deduped`
  asserted at every hop; arithmetic catches what rules miss
- **Null-safe rule conditions** - guards against SQL three-valued logic
  silently excluding rows from *both* sides of a filter split
  (found and fixed via the reconciliation check - see
  `test_frank_lands_in_clean`)
- **ANSI-safe casting** - explicit `try_cast`/`try_to_date` so tolerance
  is declared in code, not inherited from a config
- **Severity tiers** - `error` failures block the pipeline;
  `warn` failures persist and alert but don't stop the run
- **Negative testing** - every rule is proven against fixture rows
  designed to violate it, including rows designed to *pass* row-level
  checks so downstream layers (RI, reconciliation) can be shown
  catching them

## Roadmap

- Gold layer + cross-layer reconciliation tests
- GitHub Actions CI running the pytest suite on every push
- Databricks Workflow: ingest -> transform -> validate (gate) -> gold
- Data contracts (YAML: schema, rules, SLAs per dataset)
- DQ scorecard dashboard on `dq.check_results` + alerting
- DQX side-by-side comparison of the same rules
````
````
