$ErrorActionPreference = 'Stop'

$failed = $false

function Write-ToolVersion {
    param(
        [Parameter(Mandatory = $true)][string]$Name,
        [Parameter(Mandatory = $true)][string]$Command,
        [string]$VersionArgument = '--version',
        [switch]$Required
    )

    $tool = Get-Command $Command -ErrorAction SilentlyContinue
    if (-not $tool) {
        $level = if ($Required) { 'ERROR' } else { 'WARNING' }
        Write-Output "$level ${Name}: not found"
        if ($Required) {
            $script:failed = $true
        }
        return
    }

    $oldErrorActionPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        $output = (& $tool.Source $VersionArgument 2>&1 | Select-Object -First 1)
    } finally {
        $ErrorActionPreference = $oldErrorActionPreference
    }
    Write-Output "${Name}: $output"
}

Write-ToolVersion -Name 'Java' -Command 'java.exe' -VersionArgument '-version' -Required
$mavenCommand = Get-Command 'mvn.cmd' -ErrorAction SilentlyContinue
if ($mavenCommand) {
    Write-ToolVersion -Name 'Maven' -Command 'mvn.cmd' -Required
} elseif ($env:SENTINEL_MVN -and (Test-Path -LiteralPath $env:SENTINEL_MVN -PathType Leaf)) {
    $oldErrorActionPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = 'Continue'
        $output = (& $env:SENTINEL_MVN --version 2>&1 | Select-Object -First 1)
    } finally {
        $ErrorActionPreference = $oldErrorActionPreference
    }
    Write-Output "Maven: $output (SENTINEL_MVN)"
} else {
    Write-Output 'ERROR Maven: not found'
    $script:failed = $true
}
Write-ToolVersion -Name 'Git' -Command 'git.exe'
Write-ToolVersion -Name 'Docker' -Command 'docker.exe'

$contractJar = Join-Path $HOME '.m2\repository\com\meridian\sentinel\sentinel-contract\1.0.0\sentinel-contract-1.0.0.jar'
if (Test-Path -LiteralPath $contractJar -PathType Leaf) {
    Write-Output "Contract: found at $contractJar"
} else {
    Write-Output "WARNING Contract: missing at $contractJar"
}

foreach ($port in @(9092, 8085, 1521, 8025, 1025)) {
    $listener = Get-NetTCPConnection -State Listen -LocalPort $port -ErrorAction SilentlyContinue
    if ($listener) {
        Write-Output "WARNING Port $port is in use"
    } else {
        Write-Output "Port $port is free"
    }
}

if ($failed) {
    exit 2
}
exit 0
