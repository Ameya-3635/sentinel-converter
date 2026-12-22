$ErrorActionPreference = 'Stop'

$mavenCommand = Get-Command 'mvn.cmd' -ErrorAction SilentlyContinue
if ($mavenCommand) {
    $mavenPath = $mavenCommand.Source
} elseif ($env:SENTINEL_MVN -and (Test-Path -LiteralPath $env:SENTINEL_MVN -PathType Leaf)) {
    $mavenPath = $env:SENTINEL_MVN
} else {
    Write-Error 'Maven was not found. Put mvn.cmd on PATH or set SENTINEL_MVN to its full path.'
    exit 2
}

$javaHome = $null
if ($env:JAVA_HOME -and (Test-Path -LiteralPath (Join-Path $env:JAVA_HOME 'bin\java.exe') -PathType Leaf)) {
    $javaHome = $env:JAVA_HOME
} else {
    $javaCommand = Get-Command 'java.exe' -ErrorAction SilentlyContinue
    if ($javaCommand) {
        $javaHome = Split-Path -Parent (Split-Path -Parent $javaCommand.Source)
    }
}

if (-not $javaHome) {
    Write-Error 'Java 17 was not found. Put java.exe on PATH or set JAVA_HOME.'
    exit 2
}

$previousJavaHome = $env:JAVA_HOME
try {
    $env:JAVA_HOME = $javaHome
    & $mavenPath @args
    exit $LASTEXITCODE
} finally {
    $env:JAVA_HOME = $previousJavaHome
}
