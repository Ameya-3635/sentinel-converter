# Low-Level Design: `sentinel-converter`

Component LLD for Project Sentinel. Covers **C11** (Converter, dual run) from the HLD. Built from the draft `santinal-convertor.md.txt`, HLD 11, `SENTINEL_CONTEXT.md` 8, the BRD extract and the mock data pack.

| Item | Value |
|---|---|
| Repo | `sentinel-converter` (working folder `C:\Users\Aditi\Documents\sentinal-workspace\sentinal-convertor`) |
| Owners | Full-stack role (HLD 15: "Converter for four formats, dual-run reconciliation"; pairs with QA). Named people: **to confirm** |
| Estimate | 19.5 hours (section 11). The draft said 12 hours, provisional; see risk P1 |
| Depends on | `sentinel-contract` (Maven artifact `com.meridian.sentinel:sentinel-contract:1.0.0`, compile scope: model, builder, serializer, parser, record validator, Kafka conventions), `sentinel-feed-service` (dual-run profile, consumer group), `sentinel-store` (state export views in two schemas), `sentinel-platform` (Kafka, database), mock data pack (`legacy/`, `expected/`, `contract/`, `reference/`) |
| Status | Draft v1.1: aligned with the `sentinel-contract` library (builder, serializer, parser, record validator, Kafka conventions) on 2026-12-03. Items marked **to confirm** need a decision from the practice lead or another repo owner. Not independently reviewed |

---

## 1. Purpose and scope

The converter reads the cumulative legacy files of LedgerOne, TradeFix, WatchTower and LimitGuard, and produces Sentinel envelope v1.0 messages. It derives CREATE, UPDATE and CLOSE by comparing each business day with the state carried from the preceding clean day, publishes them in two phases to separate dual-run topics, and reconciles the resulting legacy-path state against the Kafka-path state. BRD Deliverable 1: "a converter that turns each legacy file into envelopes (dual run)"; done when "legacy and Kafka paths reconcile to expected_dual_run_differences.csv" (AT-5).

**In scope**

1. Legacy parsing and source-specific normalisation (four sources, six file layouts plus the context XML).
2. Deterministic envelope construction through the contract library's `EnvelopeBuilder` and `EnvelopeSerializer`: `messageId`, batching, `generatedAt`, `lastModified`.
3. CREATE, UPDATE and CLOSE derivation, including a synthesised CREATE for events first seen in a non-initial status.
4. Phase-one and phase-two publishing with a barrier between phases, delivery verification, and the `.dual` topic suffix.
5. Dual-run isolation settings the converter needs (topic suffix, group id for the barrier, schema names for the comparison).
6. Dual-run comparison and reconciliation output, scored against the manifest with a real exit code.
7. Validation of every message with the contract library (`EnvelopeParser`, `RecordSchemaValidator`) before it leaves the converter.
8. Unit, golden-data and integration tests; runbook; configuration.

**Out of scope**

1. Feeding normal production data: `sentinel-feed-service`.
2. Database state storage and the export views: `sentinel-store`.
3. Envelope classes, JSON Schema, schema loading, serialization, check 1, 2, 3 and 5 logic and the Kafka topic, header and key conventions: `sentinel-contract`. The converter uses them as a library and keeps no second copy of the model, the schema, a loader, a validator or a canonical writer.
4. Kafka and database provisioning: `sentinel-platform`.
5. Business validation beyond envelope construction (checks 4 to 12, source rules): `sentinel-feed-service`. The converter emits clean data only (HLD D-1) and does not inject defects.
6. Hospital processing of rejected dual-run records: `sentinel-hospital-service`.

## 2. Interfaces with other repos

| Counterpart | What this repo provides | What this repo needs from them | Status |
|---|---|---|---|
| `sentinel-contract` | Nothing. Envelopes it builds are the contract's own types, so converter output cannot differ from what the feed service parses | Maven artifact `com.meridian.sentinel:sentinel-contract:1.0.0` (compile scope), installed with `install` from the contract repo: model (`Header`, `Common`, `SignMandatory`, `AlertMandatory`, `BreachMandatory`, `EnvelopeRecord` and the enums), `EnvelopeBuilder`, `EnvelopeSerializer`, `EnvelopeParser`, `RecordSchemaValidator`, `ContractOptions`, `KafkaConventions` (topic names, header names, `kafkaKey`). The schema is embedded in the artifact; the converter keeps no copy. Checks 1, 2, 3 and 5 only (contract runbook) | The artifact is not yet in this machine's local Maven repository (probed 2026-12-03); installing it is plan task 0.6. Owner confirmation that the converter is an approved consumer is **to confirm** (contract LLD section 2) and is gate IG-1 |
| `sentinel-feed-service` | Envelopes on `sentinel.feed.sign.dual`, `sentinel.feed.alert.dual`, `sentinel.feed.breach.dual`; key = first record's `eventKey`; headers `sourceSystem`, `contractVersion`; deterministic `messageId` | A `dual-run` profile: topic suffix `.dual`, a separate consumer group per topic, writes to the dual schema; offsets committed only after the database commit (BRD Spec A), because the phase barrier reads committed group offsets; the directory in the dual schema loaded with both `directory_users.csv` and `directory_users_late.csv` (risk P3); the exact group ids | **to confirm** |
| `sentinel-store` | The reconciliation reads `V_STATE_EXPORT` (eventKey, workflowCode, status, closed as `True` or `False`, versions, lastModified) in both schemas | Views present in schema `sentinel` and schema `sentinel_dual`; read-only database account | **to confirm** |
| `sentinel-platform` | `scripts/run-dual.*`, a reconciliation CSV and an exit code that a platform AT-5 runner can call | Kafka reachable at `127.0.0.1:9092`; the database; the pack. The compose file creates five topics only, so the converter creates the three `.dual` topics itself (3 partitions) | **to confirm** |
| `sentinel-hospital-service` | None | None at run time. The 26 Hospital events and the discarded `TF-45991804` appear only as expected differences | none |

Inbound and outbound directions are both listed. Every row marked **to confirm** has an integration gate in the plan.

## 3. Repo structure

```text
sentinel-converter/
  pom.xml                       Spring Boot 3.3.x parent, Java 17, JaCoCo 80% rule
  config/
    application.yml             all keys of section 10
    application-dual-run.yml    topic and group suffix, schema names
  data/                         byte-identical copy of pack parts (data/** is -text)
    legacy/ expected/ reference/   (no contract/ copy: the schema is embedded in the contract artifact)
  scripts/
    doctor.ps1, mvn.ps1         toolchain check and Maven wrapper (as in the contract runbook)
    run-conversion.ps1, run-dual.ps1
    run-conversion.sh, run-dual.sh   thin wrappers, Git Bash by full path
  src/main/java/com/meridian/sentinel/converter/
    ConverterApplication.java   non-web Spring Boot CLI
    cli/ConverterCommand.java   commands convert, publish, compare, dual; exit codes
    config/ConverterProperties.java
    legacy/                     LedgerOneParser, TradeFixParser, WatchTowerParser, LimitGuardParser, LegacyFileLocator
    model/                      LegacyEvent, DayState
    mapping/                    LedgerOneMapper, TradeFixMapper, WatchTowerMapper, LimitGuardMapper (output contract types), StatusRules, Timestamps
    action/ActionDerivationService.java
    envelope/                   EnvelopeFactory, MessageIdFactory, JsonlWriter (build and serialize through the contract library)
    validation/                 ContractValidationGate (EnvelopeParser and RecordSchemaValidator over the emitted bytes)
    publish/                    PhasedPublisher, BarrierWaiter, TopicProvisioner
    dualrun/                    StateReader, DualRunComparator, ManifestDiff
  src/test/java/...             mirrors main; src/test/resources has tiny fixtures
  docs/runbook.md
```

The draft layout is kept; `model/`, `publish/`, `cli/`, `config/` and `validation/` are additions. The draft's `SchemaLoader`, `EnvelopeValidator`, `EnvelopeBuilder` and `CanonicalJson` are replaced by the contract library's classes (section 6). Canonical copies of this LLD and the plan are in the workspace `doc\` folder (plan decision D-P8).

## 4. Legacy input and normalisation

### 4.1 Common rules

- Files are discovered per source by file-name pattern and date (`yyyyMMdd` in the name) and processed in ascending date order. `converter.days` can restrict the range.
- Every parser returns `LegacyEvent` objects (source, workflow, businessDate, eventKey, status, createdTs or null, lastModified, and the source's fields). A parser fails the run, naming file and row, on a missing column, an unknown status or an unparseable value. It never guesses and never skips a row silently.
- All timestamps are normalised to ISO-8601 UTC with a trailing `Z`. A value without a zone is accepted only where `converter.timezone-assumption` names the source layout (LimitGuard credit `Modified`, assumed UTC; HLD Q5).
- XML is read with DTD and external entities disabled (JDK StAX). CSV uses `jackson-dataformat-csv` at the same version as `jackson-databind`.
- `priority` is omitted for every source (HLD 11.1; the legacy files carry none).
- Mapping targets are the contract library's types: mappers return `EnvelopeRecord` with `Common`, one of `SignMandatory`, `AlertMandatory` or `BreachMandatory`, and the `extra` map. The `Envelope` column names in the tables below are the JSON paths those types serialize to. Enumerated values (`controlType`, `region`, `businessLine`, `deskFamily`, `breachType`, `alertType`, `action`) are converted to the contract enums through Jackson, so the allowed values are the contract's and the converter keeps no list of its own; an unknown value fails the run naming file and row. `eventDate` is a `LocalDate`, `lastModified` an `OffsetDateTime`, `notionalEur`, `breachValue` and `limitValue` a `BigDecimal`, `isTechnical` a primitive `boolean`, and `escalatedTo` a plain string (the schema, not the type, checks its values).
- Pack facts below were measured on 2026-12-03 from the files in `sentinel-pack/legacy`.

### 4.2 LedgerOne (JSON, one file per day)

Input: `legacy/ledgerone/ledgerone_signoff_<yyyyMMdd>.json`, UTF-8 without BOM, root keys `reportDate`, `generatedAt`, `groups[]`. Rows per day: 19, 36, 54. `reportDate` must equal the date in the file name.

| Legacy | Envelope |
|---|---|
| `workflowInstanceKey` (max 17 characters) | `common.eventKey` |
| `state` | `common.status` |
| `lastUpdate` | `common.lastModified` (already ISO UTC) |
| `comment` | `common.comments` (pass through, including empty) |
| `signOffGroup` | `mandatory.bookOrGroup` |
| `globalBusinessLine` | `mandatory.businessLine` |
| `signOffUser.uid`, `signOffUser.name` | `mandatory.ownerUid`, `mandatory.ownerName` |
| `region` | `mandatory.region` |
| (fixed) | `mandatory.controlType = SIGN_OFF`; workflow `PNL_SIGNOFF`; model `M-SIGN` |
| (none) | no `extra`. The Kafka path carries `reportVersion`; the legacy file has no source for it |

Statuses on 2026-11-04: PENDING 21, ESCALATED 13, SIGNED 20. Initial status PENDING; closing status SIGNED. No creation time exists, so a synthesised CREATE uses `<businessDate>T00:00:00Z` (HLD 11.3).

### 4.3 TradeFix (CSV)

Input: `legacy/tradefix/TRADEFIX_EVENTS_<yyyyMMdd>.csv`. UTF-16 LE with BOM (`FF FE`), CRLF line endings, delimiter `;`, 40 columns (`EVENT_ID` to `HOD_NAME`, `COMMENT`, `RESERVED_01` to `RESERVED_25`). Rows per day: 127, 254, 380. Decode by BOM; a file without the BOM is rejected. The header must be exactly the 40 expected names in order.

| Legacy | Envelope |
|---|---|
| `EVENT_ID` (max 11 characters) | `common.eventKey` |
| `STATUS` | `common.status` (OPEN, UNDER_REVIEW, JUSTIFIED) |
| `LAST_MODIFIED` | `common.lastModified` |
| `CREATED_DT` | creation time of a synthesised CREATE |
| `COMMENT` | `common.comments` |
| `EVENT_TYPE` (AMEND 194, CANCEL 186 on 2026-11-04) | `mandatory.controlType`; workflow `TRADE_AMEND`; model `M-SIGN` |
| `PORTFOLIO` | `mandatory.bookOrGroup` |
| `BUSINESS_LINE`, `REGION`, `OWNER_UID`, `OWNER_NAME` | same-named camelCase fields |
| `NOTIONAL_EUR` (pattern digits, comma, two digits, verified) | `mandatory.notionalEur`, `BigDecimal`, decimal comma replaced; never a floating-point type |
| `CCY` | `mandatory.currency` |
| `TRADE_REF`, `HOD_NAME` | `extra.tradeRef`, `extra.hodName` |
| `RESERVED_01` to `RESERVED_25` | ignored (all empty in the pack) |

Initial status OPEN; closing status JUSTIFIED. `TF-45991804` is present with its clean short key (HLD 3.5), so the converter emits it.

### 4.4 WatchTower (XML)

Input: `legacy/watchtower/watchtower_alerts_<yyyyMMdd>.xml`, UTF-8, root `<alerts businessDate>`. Alerts per day: 25, 50, 75.

| Legacy | Envelope |
|---|---|
| `alert/@id` | `common.eventKey` |
| `status` (OPEN, IN_REVIEW, CLOSED) | `common.status` |
| `lastModified` | `common.lastModified` |
| `raisedOn` | creation time of a synthesised CREATE |
| `comment` | `common.comments` |
| `type` (COMMS, TRADE, CONDUCT) | `mandatory.alertType`; workflow `COMMS_ALERT`; model `M-ALERT` |
| `subjects/subject/@id` | `mandatory.subjectIds[]`, document order |
| `escalatedTo` | `mandatory.escalatedTo` (LINE_MANAGER, LEGAL, COMPLIANCE; none is HR) |
| `reviewer/@uid` | `mandatory.reviewerUid` |
| `policy` | `mandatory.policyCode` |
| `channel` | `extra.channel` |

Initial status OPEN; closing status CLOSED.

### 4.5 LimitGuard (three CSV layouts plus context XML)

Header rows are validated per layout; files are comma-separated with CRLF line endings. Rows per day: 47, 93, 137 (rates 11, 27, 42; equity 16, 28, 42; credit 20, 38, 53). `deskFamily` comes from the file layout.

| Target | rates | equity | credit |
|---|---|---|---|
| `common.eventKey` | `BREACH_ID` | `ID` | `BreachRef` |
| `mandatory.bookCode` | `BOOK` | `BOOK_CODE` | `Book` |
| `mandatory.breachType` | `BREACH_TYPE` | `TYPE` | `BreachKind` (`Var` to `VAR`, `Tenor` to `TENOR`; upper-cased, then converted to the contract enum `BreachType`) |
| `mandatory.breachValue` | `BREACH_VALUE` | `BREACH_AMT` | `Exposure` |
| `mandatory.limitValue` | `LIMIT_VALUE` | `LIMIT_AMT` | `Limit` |
| `mandatory.strategyOwnerUid` | `OWNER_UID` | `STRATEGY_OWNER` | `Owner` |
| `mandatory.isTechnical` | `TECHNICAL` (`Y` or `N`) | `IS_TECH` (`True` or `False`) | `Technical(Y/N)` (`Y` or `N`) |
| `common.status` | `STATUS` | `STATE` | `Status` (`Open` to `OPEN`, etc.; upper-cased) |
| creation time | `FIRST_SEEN` (timestamp) | `FIRST_DATE` (date, `T00:00:00Z`) | `Opened` (date, `T00:00:00Z`) |
| `common.lastModified` | `LAST_MODIFIED` | `UPDATED` | `Modified` (`yyyy-MM-dd HH:mm:ss`, no zone; treated as UTC, written as `...Z`) |
| `mandatory.currency` | `CCY` | none | none (RULE_BREACH_02 requires it for RATES only) |

Numbers are parsed as `BigDecimal` with `.` as the decimal separator. A boolean flag other than the listed values is rejected. Workflow `MANDATE_BREACH`; model `M-BREACH`; initial status OPEN; closing status RESOLVED (ACKNOWLEDGED is an UPDATE). No `comments` (no source field).

Context: `limitguard_context_<yyyyMMdd>.xml`, `<breach id>` with 1 to 3 `<limit name riskType level ccy>`. Joined by id into `extra.context.limits[]` with keys `limitName`, `riskType`, `level`, `ccy`, in document order. All 137 breaches on 2026-11-04 have a context entry and no context entry is orphaned; a missing entry fails the run (`converter.limitguard.require-context`, default true).

## 5. Action derivation

Implemented in `ActionDerivationService` (HLD 11.2). The converter keeps a map of the last known state per `eventKey`, carried forward across days. For cumulative files this equals "the preceding clean data day" and it also tolerates a missing intermediate day.

| Row in day D | Condition | Output |
|---|---|---|
| Key not yet known | status is the initial status of its workflow | Phase 1 CREATE, `lastModified` from the source |
| Key not yet known | status not initial | Phase 1 CREATE with the initial status and the creation time; Phase 2 UPDATE or CLOSE with the source `lastModified` and status |
| Key known | status or `lastModified` differs from the carried state | Phase 2 UPDATE, or CLOSE when the status is a closing status |
| Key known | both equal | nothing |
| Key known | source `lastModified` older than carried value | fail (`converter.on-regression=FAIL`; `SKIP` allowed) |
| Known key absent from day D | none | log a warning; keep the carried state |

Rules:

- Initial status: PENDING for PNL_SIGNOFF, OPEN otherwise. Closing statuses: SIGNED, JUSTIFIED, CLOSED, RESOLVED (HLD 11.2; configurable lists).
- `eventKey` appears once per message (check 6), so the CREATE and the UPDATE or CLOSE of one event are in different phases and therefore different messages.
- `eventDate` is the business date of the day D for all actions. The pack's Kafka path does the same on `sentinel.feed.sign` (463 of 464 CREATE and 386 of 388 non-CREATE records; the exceptions are presumed seeded defects, **to confirm**; the other two topics were not checked).
- A synthesised CREATE must be strictly earlier than the later state. If its creation time is greater than or equal to the source `lastModified`, subtract one second from the CREATE. HLD 11.3 says "add one second", which would order the CREATE after the later state; see risk P2. No pack row triggers the rule (checked for TradeFix, WatchTower and LimitGuard; for LedgerOne the golden test asserts that every new row's `lastUpdate` is later than midnight of its business date).
- The source `lastModified` is never altered (HLD D-3).

Verified counts from the pack (2026-12-03):

| Source | Day | Phase 1 records | Phase 2 records |
|---|---|---|---|
| LedgerOne | 2026-11-02 / 03 / 04 | 19 / 17 / 18 | 6 / 8 / 23 |
| TradeFix | 2026-11-02 / 03 / 04 | 127 / 127 / 126 | 42 / 81 / 159 |
| WatchTower | 2026-11-02 / 03 / 04 | 25 / 25 / 25 | 8 / 16 / 29 |
| LimitGuard | 2026-11-02 / 03 / 04 | 47 / 46 / 44 | 18 / 32 / 53 |
| **Total** | | **646** | **475** |

646 CREATE records equal the 646 legacy events (TradeFix 380, LedgerOne 54, WatchTower 75, LimitGuard 137). Of the TradeFix events, 167 first appear in a non-initial status (42, 37, 88), matching HLD 3.5. Every changed row changes both status and `lastModified` in the pack (no status-only or timestamp-only change), and no row disappears.

## 6. Envelope construction and validation

### 6.1 Builder

All envelopes are made by the contract library; the converter owns only batching, the id rule and the order.

- One message per (source, day, phase, batch). Rows are sorted by (`lastModified`, `eventKey`) and cut into chunks of `converter.batch-size` (default 50), so the same input always yields the same messages (HLD 11.3).
- Header (contract type `Header`): `modelCode`, `workflowCode`, `sourceSystem` from the source; `generatedAt = <businessDate>T19:00:00Z` (fixed, not wall-clock); `businessDate = D`; `contractVersion` from `ContractOptions.supportedVersion()` (`converter.contract-version`, default `1.0`); `recordCount` = number of records.
- `messageId = <SOURCE>-<yyyyMMdd>-CNV<phase>-<batch, 3 digits>-<first 8 hex of SHA-256>`, for example `TRADEFIX-20261103-CNV1-002-9f3a1c2e`. Longest possible form is about 37 characters, below the 100-character limit that `EnvelopeParser` enforces.
- The hash comes from the contract's own bytes, so the id and the output cannot drift. `MessageIdFactory` (1) builds the envelope with `EnvelopeBuilder.build(header, records)` using the id prefix `<SOURCE>-<yyyyMMdd>-CNV<phase>-<batch>` as a provisional `messageId`, (2) takes SHA-256 of `EnvelopeSerializer.toBytes(envelope)` and keeps the first 8 hex characters, (3) rebuilds the envelope with the final id. The hash therefore covers the header (with the prefix) and every record; changing any record field changes the hash. The converter has no canonical writer of its own.
- Output bytes are exactly `EnvelopeSerializer.toBytes(finalEnvelope)`: compact UTF-8 JSON, absent optional fields omitted, map keys in sorted order. Determinism depends on the contract serializer being stable for a pinned artifact version (risk P14); two runs must be byte-identical (golden test).
- Topic is `KafkaConventions.topicFor(modelCode)` plus the configured suffix. Kafka key is `KafkaConventions.kafkaKey(envelope)` (the first record's `eventKey`). Headers use `KafkaConventions.SOURCE_SYSTEM_HEADER` and `KafkaConventions.CONTRACT_VERSION_HEADER`. The converter holds no topic or header literals.
- Messages for a (source, day, phase) are numbered from 001. Expected message counts: LedgerOne 6, TradeFix 16, WatchTower 6, LimitGuard 7. Total 35 messages and 1,121 records; per topic sign 22, alert 6, breach 7.
- Re-running on identical files gives identical ids, so check 4 returns `DUPLICATE_DELIVERY_IGNORED`. A corrected file gets a new hash, hence a new id; checks 8 and 10 protect against double application.
- Numbers are written by the contract serializer as JSON numbers from `BigDecimal`; the source scale must survive (`1234.50`, not `1234.5`, and no exponent form). A test compares the number text of TradeFix and LimitGuard records with the legacy text. Timestamps are written as `...Z` with seconds present; a test compares each `lastModified` string with the source value.

### 6.2 Output files

`out/<topic>.jsonl` (one JSON message per line, UTF-8 without BOM, LF, as in `kafka/*.jsonl`) and `out/manifest.csv` with columns `seq,topic,messageId,sourceSystem,businessDate,phase,recordCount`. The manifest defines the publish order: by day, then phase, then source (LedgerOne, TradeFix, WatchTower, LimitGuard).

### 6.3 Validation

`ContractValidationGate` validates what is written, not what was built. For every output line it calls `EnvelopeParser.parse(bytes)` (checks 1, 2 and 3) and then `RecordSchemaValidator.validate(modelCode, record)` for every record (check 5), with a `ContractOptions` built from `converter.contract-version` and `converter.contract.validate-formats` (default and required value `true`, so `date` and `date-time` are asserted). `EnvelopeBuilder` already runs the same checks when it builds, so the gate is the second, independent look at the final bytes. Any rejection or violation aborts the run before the output files are final, exit code 1, naming messageId, record index and the contract's reason code. The gate also asserts that no `eventKey` repeats inside one message (check 6 is outside the contract library, so the converter guarantees it itself). `extra` is not inspected by the contract (its runbook), so mapper unit tests cover it. This is a producer-side check; the feed service stays the authority (HLD 4.1 principle 1). Whether the contract owner accepts the converter as a consumer is gate IG-1.

The contract covers checks 1, 2, 3 and 5 only. The converter does not claim to meet checks 4 and 6 to 12.

## 7. Publishing and phase barriers

- Producer: `acks=all`, idempotence on, bootstrap `127.0.0.1:9092` (not `localhost`: IPv6 first, and some clients then lose messages silently). Every send is awaited with `converter.kafka.send-timeout-ms`; a failed future ends the run with exit code 4.
- Delivery is verified by effect, not by a tool message: end offsets per topic are read before and after, and the sum of deltas must equal the number of messages sent (the pack's `publish.py` prints success without checking).
- Order: for each day ascending, phase 1 then phase 2; within a phase all sources. After each (day, phase) step the `BarrierWaiter` waits until, for every target topic, the committed offsets of the configured consumer group equal the end offsets on all three partitions (a missing committed offset counts as lag, not as zero). Timeout `converter.barrier.timeout-s` ends the run with exit code 3 and the next step is not published. This relies on the feed service committing offsets only after the database commit.
- `TopicProvisioner` creates `<topic><suffix>` (3 partitions, replication 1) when `converter.kafka.create-topics=true` and the suffix is non-empty. It never touches topics without the suffix.
- Default profile publishes to the unsuffixed topics only when explicitly asked (`converter.kafka.topic-suffix` empty); the pack's Kafka feed uses those topics, so the dual-run profile is the normal path.

## 8. Dual run and reconciliation

### 8.1 Isolation (HLD 11.3, Q6)

Profile `dual-run` sets topic suffix `.dual`, group suffix `.dual` and the database schema `sentinel_dual`. The Kafka path stays in schema `sentinel`. Both schemas must hold the same directory content that the Kafka path had after the late users were loaded, because six legacy events reference users that are not in `directory_users.csv` (risk P3).

### 8.2 Comparison

`StateReader` reads `V_STATE_EXPORT` from both schemas over JDBC, or two CSV files in the same columns for offline runs. `DualRunComparator` compares per `eventKey` on `workflowCode`, `status`, `closed`, `lastModified`. Version counts are not compared (legacy collapses intermediate versions).

| Situation | Output row `reason` |
|---|---|
| In legacy state only | `rejected or waiting in the Hospital` (the text used in the manifest) |
| In both, a compared field differs | `STATUS_MISMATCH`, `LAST_MODIFIED_MISMATCH`, `CLOSED_MISMATCH` or `WORKFLOW_MISMATCH` |
| In Kafka state only | `KAFKA_ONLY` |

Output `dual_run_differences.csv` has the manifest's columns `eventKey,workflowCode,legacyStatus,kafkaStatus,reason`, with `(missing)` for an absent side. `ManifestDiff` compares it with `expected_dual_run_differences.csv` as a set (order ignored, CRLF tolerated) and prints one result line `<n> expected, <m> actual, <x> missing, <y> unexpected`. Exit code 0 only when both sets are equal; 1 otherwise (the pack's `check_outcomes.py` always exits 0, so the wrapper must not copy that behaviour).

### 8.3 Facts the comparison rests on (measured 2026-12-03)

- Legacy final state has 646 events. Of the 619 events in `expected_final_state_initial.csv`, all 619 exist in the legacy state, with equal status and `lastModified` (0 differences) and `closed` equal to "status is a closing status" for all 619. The 27 legacy-only events are exactly the 27 keys of `expected_dual_run_differences.csv`.
- After the Hospital (`expected_final_state_after_hospital.csv`, 645 events) the only legacy-only event is `TF-45991804`. The comparator supports this second run (`--kafka-state after-hospital`).
- For LimitGuard credit rows, legacy `Modified` plus `Z` equals the Kafka-path `lastModified` for every common event, which supports the UTC assumption (Q5).
- All 27 expected rows have `legacyStatus = OPEN`, because the events concerned were never accepted by the Kafka path.

## 9. Test strategy

| Layer | Where it lives | Tooling | What it covers | Runs |
|---|---|---|---|---|
| Unit | `src/test/java/.../legacy`, `mapping`, `action`, `envelope`, `validation` | JUnit 5, small fixtures in `src/test/resources` | Each parser and mapper: happy path and a negative case (no BOM, bad decimal, unknown status, bad flag, DTD in XML, missing context); status rules; timestamp rules; message id and batching; contract gate negatives on hand-damaged JSON lines | every commit |
| Golden | `src/test/java/.../golden` | JUnit 5 on `data/` (byte-identical pack copy) | Row counts per file; 646 CREATE and 475 phase-2 records; 35 messages; every message passes the contract validation gate; derived final state against `expected_final_state_initial.csv`; comparison output against the manifest; byte-identical output on a second run | every commit |
| Publisher and barrier | `src/test/java/.../publish` | Spring Kafka `EmbeddedKafka` (KRaft, no Docker) | Delivery by end offsets, headers, key, barrier blocks until the group catches up, barrier timeout leaves phase 2 unpublished, broker down gives exit code 4 | every commit |
| Comparator JDBC | `src/test/java/.../dualrun` | H2 in PostgreSQL mode, two schemas with a view named `V_STATE_EXPORT` | JDBC reader, mismatch and one-sided cases | every commit |
| Integration | `src/test/java/.../it` | Testcontainers Kafka (needs Docker) | Same publisher scenarios on a real broker | CI, and locally when Docker exists |
| Pipeline | platform AT-5 runner | `run-dual.*` | Converter, feed service and store together | after the gates in the plan |

**Acceptance traceability** (BRD section 12 and HLD section 14):

| AT or requirement | Covered by | Fixture from the pack | Needs other repos |
|---|---|---|---|
| AT-5 (logic) | Golden test: derived state vs `expected_final_state_initial.csv`; `ManifestDiff` on the 27 rows | `legacy/**` (21 files); `expected_final_state_initial.csv` (619 rows); `expected_dual_run_differences.csv` (27 rows) | none |
| AT-5 (pipeline) | `run-dual.*` end to end before the Hospital | same, plus feed service and store in both schemas | feed-service, store, platform |
| AT-6 (converter part) | Determinism test: second run gives byte-identical files and ids; pipeline gate: second publish gives only `DUPLICATE_DELIVERY_IGNORED` | `legacy/**` | pipeline part needs feed-service and store |
| BRD Deliverable 1, converter clause | Unit and golden tests of four parsers | `legacy/**` | none |
| BRD Spec A, envelope output | `ContractValidationGate` golden test on all 35 messages (installed contract artifact); owner confirmation is gate IG-1 | the contract artifact's embedded schema (byte-identical to the pack's, proven by the contract repo's drift test) | contract artifact (installed locally; no running service) |
| BRD NFR configuration | Properties binding test; grep test that forbids literal ports and timeouts in main code | `config/application.yml` | none |
| BRD NFR quality | JaCoCo 80% rule in `verify`; Testcontainers integration test | not applicable | Docker for the integration test |

AT-1 to AT-4 and AT-7 to AT-10 belong to other repos.

## 10. Configuration

All keys live in `config/application.yml` with overrides in `application-dual-run.yml`; each can also be set by environment variable.

| Key | Default | Notes |
|---|---|---|
| `converter.legacy-dir` | `data/legacy` | Pack `legacy/` folder or the repo copy |
| `converter.output-dir` | `out` | JSONL files and manifest |
| `converter.days` | all found | Optional list or range of business dates |
| `converter.batch-size` | `50` | HLD 11.3 |
| `converter.generated-at-time` | `19:00:00` | Combined with the business date, UTC |
| `converter.contract-version` | `1.0` | Passed to `ContractOptions.supportedVersion`; must equal the contract library's supported version |
| `converter.contract.validate-formats` | `true` | Passed to `ContractOptions.validateFormats`; must stay `true` so `date` and `date-time` are asserted (a test fails otherwise) |
| `converter.initial-status.default` | `OPEN` | |
| `converter.initial-status.PNL_SIGNOFF` | `PENDING` | |
| `converter.closing-statuses` | `SIGNED,JUSTIFIED,CLOSED,RESOLVED` | |
| `converter.timezone-assumption.limitguard-credit` | `UTC` | Q5 |
| `converter.on-regression` | `FAIL` | `SKIP` allowed |
| `converter.limitguard.require-context` | `true` | |
| `converter.kafka.bootstrap-servers` | `127.0.0.1:9092` | |
| `converter.kafka.topic-suffix` | empty; `.dual` in profile `dual-run` | Appended to the contract's topic names (`KafkaConventions`); the topic names themselves are not configurable here |
| `converter.kafka.create-topics` | `false`; `true` in profile `dual-run` | Only suffixed topics |
| `converter.kafka.partitions` | `3` | For created topics |
| `converter.kafka.send-timeout-ms` | `10000` | |
| `converter.kafka.acks` | `all` | |
| `converter.barrier.enabled` | `false` until feed-service consumer group ids are configured | |
| `converter.barrier.group-ids.sign`, `.alert`, `.breach` | set when the feed service names them | **to confirm** |
| `converter.barrier.poll-interval-ms` | `1000` | |
| `converter.barrier.timeout-s` | `120` | |
| `converter.compare.kafka-schema` | `sentinel` | |
| `converter.compare.dual-schema` | `sentinel_dual` | |
| `converter.compare.jdbc-url`, `.user`, `.password` | none; environment only | Fictional local credentials only; none in git |
| `converter.compare.manifest` | `data/expected/expected_dual_run_differences.csv` | |
| `converter.compare.kafka-state` | `initial` | `initial` or `after-hospital` for offline CSV mode |

Dependencies (pinned in `pom.xml`): Spring Boot 3.3.x managing Jackson 2.17.2 (the draft's `jackson-databind` version and the version the contract was built and tested with; Boot 3.3.2 or later is expected to manage it, **to confirm** with `dependency:tree`), `jackson-dataformat-csv` (same version; the contract has it at test scope only, so it is declared here at compile scope), `com.meridian.sentinel:sentinel-contract:1.0.0` at compile scope (version as the pom property `sentinel-contract.version`), which brings `com.networknt:json-schema-validator:1.5.1`, `jackson-databind` and `jackson-datatype-jsr310` transitively (so the converter does not declare or pin them itself), `spring-kafka`, `spring-jdbc` with the PostgreSQL and Oracle drivers (runtime, **to confirm** which one), and test scope `spring-kafka-test`, H2, Testcontainers.

## 11. Task breakdown and estimate

| # | Task | Hours | When |
|---|---|---|---|
| 1 | Bootstrap: repo, `.gitattributes`, `pom.xml`, `doctor.ps1`, `mvn.ps1`, pack copy, install and wire the contract artifact | 1.5 | Day 1 (HLD 15 step 6, parallel track) |
| 2 | Configuration, `LegacyEvent`, status rules, timestamps, LedgerOne and WatchTower | 3.5 | Day 1 to 2 |
| 3 | TradeFix and LimitGuard parsers and mappers | 3.5 | Day 2 to 3 |
| 4 | Action derivation and synthesised CREATE | 2 | Day 3 |
| 5 | Envelope factory over the contract library, message ids, batching, contract validation gate, JSONL output | 2 | Day 4 |
| 6 | Phased publisher, delivery check, barrier, topic provisioning, CLI and scripts | 2.5 | Day 4 to 5 |
| 7 | Dual-run comparator and reconciliation output | 2 | Day 5 |
| 8 | Offline golden run, coverage gate, Testcontainers test | 1.5 | Day 5 to 6 |
| 9 | Runbook, definition-of-done evidence, hand-over | 1 | Day 6 |
| | **Total** | **19.5** | |

HLD 15 gives no per-day plan for the converter beyond "in parallel from day 1"; the "When" column is a suggestion (**to confirm**). Pick tasks 2 and 3 first: parsing is the largest uncertainty and everything else consumes its output. Tasks 1 to 9 cover sections 4 to 10. The contract alignment (2026-12-03) leaves the 19.5 hours unchanged: the removed schema loader, validator and canonical writer are offset by the contract installation task in task 1 and the contract-gate and serializer tests in task 5.

## 12. Risks and open questions

| ID | Item | Mitigation or decision needed |
|---|---|---|
| P1 | The draft estimate is 12 hours, provisional. The breakdown above totals 19.5 hours (four formats with six layouts, barrier publishing, comparator, 80% coverage) | Raise with the practice lead; the plan uses 19.5. If 12 hours is binding, the first cut is tasks 8 and 9 and the Testcontainers test |
| P2 | HLD 11.3: "if it would equal it, add one second to the CREATE" orders the CREATE after the later state | Subtract one second instead (section 5). Rule is not triggered by any pack row. Amend HLD 11.3 (plan A2) |
| P3 | Six legacy events reference users missing from `directory_users.csv` but present in `directory_users_late.csv`: `TF-45990496`, `TF-45991752`, `LO-G1427-20261102`, `LO-G1012-20261102`, `WT-300253`, `WT-300258`. All six are among the 27 expected differences. If the dual schema directory lacks the late users, the feed service parks them as referential waits and the comparison shows 21 rows, not 27 | Load both directory files into the dual schema before the run. HLD 11 does not say this; raise as a spec question and add it to `SENTINEL_CONTEXT.md` section 11. **to confirm** with the owner of the directory loader |
| P4 | `isTechnical` changes in the legacy data between 2026-11-02 and 2026-11-03 for 2 LimitGuard rows (none from 11-03 to 11-04). The feed service ignores such a change and records `PROTECTED_FIELD_IGNORED:isTechnical`, so the dual run has extra reason codes but the same state | Pass the source value through; do not alter it. **to confirm** that outcome codes in the dual schema are not scored |
| P5 | The draft lists a `validation/` package (`EnvelopeValidator`, `SchemaLoader`) and an own `EnvelopeBuilder` and canonical writer, while `sentinel-contract` already provides the model, builder, serializer, parser and record validator | Resolved 2026-12-03: the converter depends on the contract artifact and keeps only `EnvelopeFactory`, `MessageIdFactory`, `JsonlWriter` and `ContractValidationGate` (section 6). Owner confirmation of this consumer role is gate IG-1. **to confirm** with the contract owner |
| P6 | The barrier needs the feed service's consumer group ids and commit-after-database behaviour | Keys `converter.barrier.group-ids.*`; gate IG-3. **to confirm** |
| P7 | The compose file creates five topics; `.dual` topics do not exist | Converter creates them in profile `dual-run` (names carry the suffix, so only its own). **to confirm** with platform |
| P8 | Cross-partition ordering (HLD R1, Q4): messages are keyed by the first record only | Barrier between every (day, phase) step; one event never appears twice in a step. Residual risk is limited to the feed service's behaviour inside one step |
| P9 | `V_STATE_EXPORT` must exist in both schemas with the columns named in `SENTINEL_CONTEXT.md` 5 | Offline CSV mode keeps the comparator verifiable; gate IG-4. **to confirm** with store |
| P10 | HLD Q5 (credit `Modified` timezone) is open | Assumed UTC; supported by 0 differences on all common credit events (section 8.3) |
| P11 | The pack's `legacy/` files are cumulative and complete; real sources may drop rows or deliver late files | Carried state, warning on absent keys, `on-regression` option (section 5) |
| P12 | The tracked draft file is named `santinal-convertor.md.txt` and the working folder `sentinal-convertor`; the repo and Maven artifact are `sentinel-converter` | Use `sentinel-converter` in code, docs and package names; keep the existing folder name for the working tree |
| P13 | This LLD was not independently reviewed. When first written the machine had no Java, Maven, Git, Docker or Python; on 2026-12-03 JDK 17.0.11 and Maven 3.9.9 were present, Git, Docker, Python (`py`) and Node were still absent, and the contract artifact was not in the local Maven repository. No build or test claim has been executed | Facts about the pack were measured with PowerShell; code-level claims (library behaviour such as `format` assertion) are tested in the plan |
| P14 | Message ids and output bytes now depend on the contract library: its Jackson record serialization order, its `BigDecimal` and `OffsetDateTime` formatting and its options. A change in the artifact would change every hash | Pin `sentinel-contract.version` (1.0.0); golden tests compare number text and timestamps with the legacy source and two runs byte for byte; a version bump is a deviation and re-runs the golden tests |
| P15 | The contract has open items that change what it accepts: OI-1 (reason code for pattern, type and format failures defaults to `SCHEMA_ENUM`), OI-5 (extra keys in `common` and `mandatory` are accepted) and P3 (identity of rejected messages) | The converter emits clean data only (HLD D-1), so none changes its output; if the contract owner changes a default, rerun the golden gate. **to confirm** with the contract owner |

## 13. Definition of done

- All four sources convert to envelopes that the contract library's `EnvelopeParser` and `RecordSchemaValidator` accept: 35 messages, 1,121 records (646 CREATE), identical on every run (golden tests; AT-6 converter part).
- The legacy-derived final state matches `expected_final_state_initial.csv` on 619 events and the other 27 events equal the manifest rows (AT-5 logic, offline).
- The comparator returns exit code 0 on the manifest case and 1 on any extra, missing or mismatching row (negative tests).
- Publishing is verified by end offsets, and phase 2 is never published before phase 1 is consumed (publisher tests).
- With feed service, store and platform in place, the dual run before the Hospital differs from the Kafka path in exactly the 27 rows (AT-5), and a second run gives only `DUPLICATE_DELIVERY_IGNORED` (AT-6).
- Every configuration value of section 10 is read from `application.yml`; no literal port, timeout or batch size in main code.
- Every parser and class has its own tests, at least one negative case each. Line coverage of new code is at or above 80% (BRD NFR), enforced by `verify`.
- `docs/runbook.md` lets a new team member build, test, convert, publish and compare from one page.
