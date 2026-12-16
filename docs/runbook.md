# sentinel-converter runbook

## Prerequisites and preflight

Use Windows PowerShell, JDK 17+, Maven 3.9+, and the locally installed
`com.meridian.sentinel:sentinel-contract:1.0.0` artifact. The bundled golden
conversion, tests, and offline comparison do not need Kafka, a database, Docker,
or the external mock-data pack. Run commands from the repository root.

If Maven or Java is not on `PATH`, set the paths for this PowerShell process:

```powershell
$env:SENTINEL_MVN = 'C:\path\to\maven\bin\mvn.cmd'
$env:JAVA_HOME = 'C:\path\to\jdk-17'
```

Check the environment and port availability without changing it:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\doctor.ps1
```

Java and Maven are required. Git, Docker, the contract artifact, and occupied
integration ports are reported for awareness; Docker is required only for the
Testcontainers broker cases. `Bypass` applies to this PowerShell process only;
do not change the machine's execution policy for this runbook.

## Build and test

```powershell
$testTemp = Join-Path (Get-Location) 'target\runbook-test-temp'
New-Item -ItemType Directory -Force -Path $testTemp | Out-Null
$previousJavaToolOptions = $env:JAVA_TOOL_OPTIONS
try {
    $env:JAVA_TOOL_OPTIONS = '-Djava.io.tmpdir="' + $testTemp + '"'
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 `
      -o '-Djunit.jupiter.tempdir.cleanup.mode.default=NEVER' test
    if ($LASTEXITCODE -ne 0) { throw "Maven test failed with exit code $LASTEXITCODE" }
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\mvn.ps1 `
      -o '-Djunit.jupiter.tempdir.cleanup.mode.default=NEVER' verify
    if ($LASTEXITCODE -ne 0) { throw "Maven verify failed with exit code $LASTEXITCODE" }
} finally {
    $env:JAVA_TOOL_OPTIONS = $previousJavaToolOptions
}
```

`verify` runs the full test suite and enforces the 0.80 JaCoCo line-coverage
threshold. Reports are written under `target\surefire-reports` and
`target\site\jacoco`; the executable JAR is
`target\sentinel-converter-1.0.0-SNAPSHOT-exec.jar`. `-o` uses only cached
dependencies. The JUnit temporary-directory setting and `java.io.tmpdir` under
`target` work around existing Windows cleanup errors; those temporary test
files remain under `target\runbook-test-temp` until an approved component reset.
If Maven reports a missing artifact, confirm the local Maven repository has the
contract artifact; online dependency resolution requires access to the
configured Maven repositories.

The Testcontainers Kafka tests skip when Docker is unavailable. A skipped test
does not pass integration gate IG-6.

## Convert the bundled golden data

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-conversion.ps1
```

The command validates the generated envelopes and writes JSONL files and
`manifest.csv` under `out`. For the bundled three-day dataset, expect 35
messages and 1,121 records. Conversion does not publish to Kafka.

Compare the offline derived state against the bundled initial Kafka-state CSV:

```powershell
& java.exe -jar .\target\sentinel-converter-1.0.0-SNAPSHOT-exec.jar compare
```

The default comparison writes `out\dual_run_differences.csv` and
`out\dual_run_summary.txt`, prints
`27 expected, 27 actual, 0 missing, 0 unexpected`, and exits 0 when it matches.
It uses `data\expected\expected_final_state_initial.csv`; it does not connect to
the other services.

## Publish and run the real dual path

Publishing requires the platform Kafka broker, topics with the configured
suffix, and the feed-service consumer groups if the commit barrier is enabled.
The application profile `dual-run` sets the `.dual` topic suffix and enables
creation of the three suffixed topics. Do not enable the barrier until the
feed-service owners provide the real group IDs and confirm their commit-after-
database behavior (OI-4, IG-3).

For the complete convert-then-publish flow, provide the real broker and group
IDs supplied by the owning services:

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-dual.ps1 `
  '--converter.kafka.bootstrap-servers=127.0.0.1:9092' `
  '--converter.barrier.enabled=true' `
  '--converter.barrier.group-ids.sign=<feed-sign-group>' `
  '--converter.barrier.group-ids.alert=<feed-alert-group>' `
  '--converter.barrier.group-ids.breach=<feed-breach-group>'
```

`run-dual.ps1` selects the `dual-run` profile and invokes `dual`, which converts
and then publishes. Replace every placeholder with the configured group ID
before running. The CLI provisions only the `.dual` topics when configured to
do so; it does not reset or delete topics. Publishing exits 3 on a consumer
barrier timeout and 4 on a publish failure; check the reported delivered count
before deciding whether any retry is safe.

To publish already-generated output without converting again, invoke the
executable JAR directly:

```powershell
& java.exe -jar .\target\sentinel-converter-1.0.0-SNAPSHOT-exec.jar publish `
  '--spring.profiles.active=dual-run' `
  '--converter.kafka.bootstrap-servers=127.0.0.1:9092' `
  '--converter.barrier.enabled=true' `
  '--converter.barrier.group-ids.sign=<feed-sign-group>' `
  '--converter.barrier.group-ids.alert=<feed-alert-group>' `
  '--converter.barrier.group-ids.breach=<feed-breach-group>'
```

Before attempting the real integration, close gates IG-1 to IG-3 prerequisites:
contract consumer approval, a working platform broker, and the feed-service
profile/group configuration. Confirm the three `.dual` topics and their
partitions and offsets after publishing. Golden data alone does not close an
integration gate.

## Compare against the live database views

After the real dual run, compare the state exported by the store from schemas
`sentinel` and `sentinel_dual`. Both schemas must expose `V_STATE_EXPORT` with
the columns documented in the LLD. Supply the JDBC URL and credentials through
process environment variables; never put credentials in this file or commit
them:

```powershell
$env:CONVERTER_COMPARE_JDBCURL = 'jdbc:<driver>:<approved-connection>'
$env:CONVERTER_COMPARE_USER = '<approved-user>'
$env:CONVERTER_COMPARE_PASSWORD = '<secret-from-approved-source>'
& java.exe -jar .\target\sentinel-converter-1.0.0-SNAPSHOT-exec.jar compare `
  '--spring.profiles.active=dual-run'
```

The command writes the difference CSV and summary under `out`. A matching
manifest exits 0; a comparison mismatch exits 1; a comparison that cannot be
completed exits 2. The real store comparison is IG-4 and requires its owner and
the selected database (OI-7). IG-5 additionally requires confirming
duplicate-delivery behavior on a second run. Do not clear database schemas or
Kafka topics as part of comparison.

## Reset and troubleshooting

Reset is destructive. Obtain explicit approval for each reset, then remove only
the named component-owned output directory or directories:

```powershell
Remove-Item -LiteralPath .\target -Recurse -Force
Remove-Item -LiteralPath .\out -Recurse -Force
```

Run only the command for the directory approved for removal. Do not delete the
fixture data, Maven cache, external repositories, Kafka topics, database
schemas, or Docker resources during a converter reset.

| Symptom | Action |
|---|---|
| `ERROR Maven: not found` from `doctor.ps1` | Put `mvn.cmd` on `PATH` or set `SENTINEL_MVN` to its full path; rerun the doctor. `scripts\mvn.ps1` exits 2 with the same missing-Maven guidance. |
| `ERROR Java: not found` or Java 17 is not found | Put Java on `PATH` or set `JAVA_HOME` to the JDK root; rerun the doctor and build. |
| Executable JAR not found | Run `scripts\mvn.ps1 -o package` after preflight; confirm the executable `-exec.jar` exists under `target`. |
| Legacy directory is missing | Run from the repository root and confirm `data\legacy` exists, or set `converter.legacy-dir` to a valid source directory. Conversion reports the setting and exits 2 for a missing directory. |
| Publish cannot connect or timeouts | Check broker reachability and configured bootstrap server. For a barrier timeout, verify the feed-service group IDs and that the consumer commits offsets after processing; inspect the delivered count before retrying. |
| Comparison reports a missing view/schema | Ask the store owner to confirm `V_STATE_EXPORT` and the selected schema; do not create or alter schemas from this runbook. |
| Docker-backed tests are skipped | Docker is not available to Testcontainers. Do not report IG-6 as passed; run those tests in an approved Docker-enabled environment. |

## Handover

The canonical design and execution record are
[LLD_sentinel-converter.md](./LLD_sentinel-converter.md) and
[IMPLEMENTATION_PLAN_sentinel-converter.md](./IMPLEMENTATION_PLAN_sentinel-converter.md).
The implementation plan is authoritative for task status, verification evidence,
decisions, and gates. Current integration gates IG-1 through IG-6 are
`BLOCKED`; see its section 8.

Open items OI-1 to OI-8 and the defaults currently used are in implementation
plan section 3: Git/Python/Docker installation approval (OI-1); estimate (OI-2);
contract consumer confirmation (OI-3); feed profile and group IDs (OI-4);
`isTechnical` pass-through (OI-5); UTC for credit `Modified` (OI-6); database
choice (OI-7); and HLD amendments (OI-8). Start the blocked real dual run only
after the service owners resolve the applicable items and gates.
