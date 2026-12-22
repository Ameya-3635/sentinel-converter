# Sentinel Converter

`sentinel-converter` converts cumulative legacy control data into normalized
Sentinel events and derives the `CREATE`, `UPDATE`, and `CLOSE` records required
for the two-phase migration path.

This README summarizes the implementation and current verification status.

## Current status

| Phase | Scope | Status |
|---|---|---|
| 0 | Repository bootstrap and environment checks | DONE |
| 1 | Configuration, common model, LedgerOne and WatchTower | DONE |
| 2 | TradeFix and LimitGuard | DONE |
| 3 | Action derivation and derived final state | DONE |
| 4 | Contract envelope creation, validation and JSONL output | DONE |
| 5 | Kafka publishing, barriers, CLI and scripts | DONE |
| 6 | Dual-run comparison | DONE |
| 7 | Golden integration verification | DOING; full gate blocked by existing Phase 5 EmbeddedKafka errors; Docker tests skipped |
| 8 | Runbook and hand-over | DOING; runbook drafted, fresh-copy/full gate pending |

Detailed design and tracking:

- [Low-level design](./docs/LLD_sentinel-converter.md)
- [Implementation plan](./docs/IMPLEMENTATION_PLAN_sentinel-converter.md)
- [Runbook](./docs/runbook.md)
- [Documentation index](./docs/README.md)

## End-to-end flow through Phase 3

```text
config/application.yml
        |
        v
ConverterApplication -> ConverterProperties
        |
        v
LegacyFileLocator
        |
        +-> LedgerOneParser   (JSON)
        +-> TradeFixParser    (UTF-16 LE CSV)
        +-> WatchTowerParser  (secure XML)
        +-> LimitGuardParser  (three CSV layouts + context XML)
        |
        v
normalized LegacyEvent
        |
        v
LedgerOne / TradeFix / WatchTower / LimitGuard mapper
        |
        v
sentinel-contract EnvelopeRecord
        |
        v
ActionDerivationService
        |
        +-> Phase 1: CREATE
        +-> Phase 2: UPDATE or CLOSE
        |
        v
DerivedFinalState -> CSV
```

The Spring application entry point is
[ConverterApplication.java](./src/main/java/com/meridian/sentinel/converter/ConverterApplication.java).
Parser-to-derivation orchestration through a production CLI is introduced in a
later phase; currently the completed flow is exercised through focused tests.

## Project layout

```text
src/main/java/com/meridian/sentinel/converter/
|-- ConverterApplication.java
|-- config/
|   `-- ConverterProperties.java
|-- derivation/
|   |-- ActionDerivationService.java
|   |-- DerivedEvent.java
|   |-- DerivedFinalState.java
|   `-- DerivedFinalStateWriter.java
|-- legacy/
|   |-- CsvRows.java
|   |-- LegacyFileLocator.java
|   |-- LedgerOneParser.java
|   |-- LimitGuardParser.java
|   |-- TradeFixParser.java
|   `-- WatchTowerParser.java
|-- mapping/
|   |-- LedgerOneMapper.java
|   |-- LimitGuardMapper.java
|   |-- StatusRules.java
|   |-- Timestamps.java
|   |-- TradeFixMapper.java
|   `-- WatchTowerMapper.java
`-- model/
    |-- DayState.java
    `-- LegacyEvent.java
```

## Phase 0: Bootstrap

Phase 0 established a repeatable offline development baseline:

- Java 17 and Maven 3.9.x
- Spring Boot Maven project and JaCoCo coverage gate
- `.gitattributes`, `.editorconfig`, `.gitignore`
- environment and Maven PowerShell scripts
- byte-identical legacy and expected-data fixtures under `data/`
- `sentinel-contract:1.0.0` dependency
- Spring application smoke test

## Phase 1: Configuration, LedgerOne and WatchTower

### Configuration and common model

- [ConverterProperties.java](./src/main/java/com/meridian/sentinel/converter/config/ConverterProperties.java)
  binds and validates `converter.*` settings.
- [LegacyEvent.java](./src/main/java/com/meridian/sentinel/converter/model/LegacyEvent.java)
  is the normalized source-independent event model.
- [DayState.java](./src/main/java/com/meridian/sentinel/converter/model/DayState.java)
  groups events for one business day.
- [StatusRules.java](./src/main/java/com/meridian/sentinel/converter/mapping/StatusRules.java)
  resolves and normalizes initial and closing statuses.
- [Timestamps.java](./src/main/java/com/meridian/sentinel/converter/mapping/Timestamps.java)
  enforces UTC timestamps or a configured zone for selected source layouts.

### LedgerOne

- `LedgerOneParser` reads cumulative sign-off JSON.
- It verifies that the filename date equals `reportDate`.
- It validates required groups, user details, timestamps and statuses.
- `LedgerOneMapper` creates `SignMandatory` with fixed `SIGN_OFF` control type.

### WatchTower

- `WatchTowerParser` reads alert XML using StAX.
- DTD and external entities are disabled.
- Subject IDs retain document order.
- `WatchTowerMapper` creates `AlertMandatory` and stores `channel` in `extra`.

## Phase 2: TradeFix and LimitGuard

### TradeFix

- `TradeFixParser` requires a UTF-16 LE `FF FE` BOM.
- It uses semicolon-delimited CSV with an exact 40-column header.
- `NOTIONAL_EUR` must use `digits,dd`.
- Money is converted through `BigDecimal`, never floating point.
- `TradeFixMapper` creates `SignMandatory` with `AMEND` or `CANCEL`.
- `TRADE_REF` and `HOD_NAME` are placed in `extra`.

### LimitGuard

- `LimitGuardParser` supports separate rates, equity and credit CSV layouts.
- Exact source-specific headers are validated.
- Boolean values accept only the format defined for each layout.
- Dates and timestamps are normalized to UTC.
- Context XML is securely parsed and joined by breach ID.
- Missing context is rejected when configuration requires it.
- `LimitGuardMapper` creates `BreachMandatory`, with currency for rates only and
  ordered `extra.context.limits[]`.

Golden fixture counts:

| Source | 2026-11-02 | 2026-11-03 | 2026-11-04 |
|---|---:|---:|---:|
| LedgerOne | 19 | 36 | 54 |
| TradeFix | 127 | 254 | 380 |
| WatchTower | 25 | 50 | 75 |
| LimitGuard | 47 | 93 | 137 |

## Phase 3: Action derivation

[ActionDerivationService.java](./src/main/java/com/meridian/sentinel/converter/derivation/ActionDerivationService.java)
carries the latest state by `eventKey` and applies these rules:

| Input condition | Result |
|---|---|
| New key in the workflow's initial status | Phase 1 `CREATE` |
| New key in another status | Phase 1 synthetic `CREATE`, then Phase 2 `UPDATE` or `CLOSE` |
| Known key with a changed status or timestamp | Phase 2 `UPDATE` or `CLOSE` |
| Known key with no change | No derived record |
| Older timestamp than carried state | Fail, or skip when configured |
| Known key absent from a cumulative day | Retain state and warn |

Additional rules:

- A synthetic `CREATE` uses the source creation time where available.
- If creation time is not earlier than the later state, one second is subtracted.
- Source `lastModified` values are never changed.
- A create and its later update/close remain in separate phases.

[DerivedFinalStateWriter.java](./src/main/java/com/meridian/sentinel/converter/derivation/DerivedFinalStateWriter.java)
writes:

```csv
eventKey,workflowCode,status,closed,versions,lastModified
```

Verified action totals:

- Phase 1: **646 records**
- Phase 2: **475 records**
- Total: **1,121 records**

## Build and verification

Run from the repository root:

```powershell
$env:SENTINEL_MVN = 'C:\Users\Aditi\.maven\maven-3.9.9\bin\mvn.cmd'
$env:JAVA_HOME = 'C:\Program Files\Java\jdk-17'
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 -o verify
```

Latest successful full verification before the final Phase 7 broker-test additions:

- 54 tests, 0 failures or errors, 2 skipped
- 86.80% line coverage (1,578/1,818)

The latest full recheck ran 56 tests but stopped with 3 existing
`Phase5PublishingTest` topic-provisioning errors and 4 Docker-dependent skips,
before JaCoCo. The focused Phase 7 suite passes its offline tests; its four
Testcontainers cases skip because Docker Desktop is unavailable. See the
implementation plan evidence log for the exact results and blockers.

## Configuration

Runtime configuration is in
[config/application.yml](./config/application.yml). Important keys include:

- `converter.legacy-dir`
- `converter.days`
- `converter.batch-size`
- `converter.initial-status`
- `converter.closing-statuses`
- `converter.timezone-assumption.limitguard-credit`
- `converter.on-regression`
- `converter.limitguard.require-context`

`application-dual-run.yml` contains dual-run-specific schema and topic suffix
settings.

## Phase 4: Envelope output

Phase 4 now adds:

- `ConversionPipeline` to orchestrate parsers, derivation and mappers.
- `EnvelopeFactory` and `MessageIdFactory` for deterministic batches and IDs.
- `ContractValidationGate` for final-byte envelope and schema validation.
- `JsonlWriter` for per-topic JSONL and ordered `manifest.csv`.
- Contract-derived Kafka topics, keys and header names.

Golden output is 35 messages and 1,121 records. Repeated conversion produces
byte-identical files.

## Current boundary

The repository can currently:

- parse all four legacy sources
- map all source records to normalized and contract models
- derive action phases
- produce the derived final state
- build deterministic contract envelopes
- validate final serialized bytes
- write JSONL and publishing manifests
- compare derived legacy state with Kafka-path or after-Hospital CSV state

Phase 5 implementation is complete and adds:

- Kafka publishing and consumption barriers
- command-line orchestration and run scripts

Phase 6 dual-run reconciliation is complete for offline CSV and H2 JDBC use.
The Phase 8 runbook is in [docs/runbook.md](./docs/runbook.md). The latest
full-suite verification and Docker-dependent broker checks remain blocked or
skipped as recorded in the implementation plan.

## Phase 5: Publishing, barriers, CLI and scripts

Phase 5 adds manifest-ordered Kafka publishing with delivery checks based on
Kafka producer acknowledgments and end offsets, consumer-group barriers between
business-date phases, and suffixed-topic provisioning guarded by the configured
topic suffix. Kafka partition IDs are taken from topic descriptions. The barrier
is disabled until consumer group IDs are configured. The CLI
commands are `convert`, `publish`, and `dual`; `compare` is added in Phase 6.
PowerShell entry points are `scripts/run-conversion.ps1` and
`scripts/run-dual.ps1`, with Bash wrappers for Git Bash.

Phase 4 passed its complete verification gate. The normal Maven artifact is
`sentinel-converter-1.0.0-SNAPSHOT.jar`; the Spring Boot executable is
`sentinel-converter-1.0.0-SNAPSHOT-exec.jar`.

## Phase 6: Dual-run comparator

Phase 6 adds:

- CSV and JDBC `V_STATE_EXPORT` state readers
- reconciliation of `workflowCode`, `status`, `closed` and `lastModified`
- `dual_run_differences.csv` with the manifest columns
- manifest set comparison and the result line
- offline `compare` support for `initial` and `after-hospital` Kafka state
- H2 PostgreSQL-mode JDBC tests
