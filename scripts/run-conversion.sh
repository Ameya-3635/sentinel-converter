#!/usr/bin/env bash
set -e
script_dir="$(cd -- "$(dirname -- "$0")" && pwd)"
exec powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$(cygpath -w "$script_dir/run-conversion.ps1")" "$@"
