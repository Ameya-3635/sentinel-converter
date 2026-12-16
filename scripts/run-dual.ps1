$ErrorActionPreference = 'Stop'

$repoRoot = Split-Path -Parent $PSScriptRoot
$jarPath = Join-Path $repoRoot 'target\sentinel-converter-1.0.0-SNAPSHOT-exec.jar'
if (-not (Test-Path -LiteralPath $jarPath -PathType Leaf)) {
    Write-Error "Executable JAR not found: $jarPath. Build it with scripts\mvn.ps1 package." `
        -ErrorAction Continue
    exit 2
}

$java = Get-Command 'java.exe' -ErrorAction SilentlyContinue
$javaPath = if ($java) { $java.Source } else { $null }
if (-not $javaPath -and $env:JAVA_HOME) {
    $candidate = Join-Path $env:JAVA_HOME 'bin\java.exe'
    if (Test-Path -LiteralPath $candidate -PathType Leaf) {
        $javaPath = $candidate
    }
}
if (-not $javaPath) {
    Write-Error 'Java 17 was not found on PATH or under JAVA_HOME.' -ErrorAction Continue
    exit 2
}

Push-Location $repoRoot
try {
    & $javaPath -jar $jarPath dual '--spring.profiles.active=dual-run' @args
    $applicationExitCode = $LASTEXITCODE
} finally {
    Pop-Location
}
exit $applicationExitCode
