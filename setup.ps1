<#
.SYNOPSIS
  Build the project from a clean clone: Python environment, raw data, dbt warehouse and tests.

.DESCRIPTION
  Needs Python 3.11, PostgreSQL, a filled-in .env and Kaggle API credentials (see README).
  Safe to run again: it skips the download if the CSVs are there, and reloads the raw tables.
      .\setup.ps1
#>
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot

function Invoke-Step([string]$Name, [scriptblock]$Command) {
    Write-Host "`n== $Name" -ForegroundColor Cyan
    & $Command
    if ($LASTEXITCODE -ne 0) { throw "$Name failed" }
}

if (-not (Test-Path .env)) { throw 'No .env file. Copy .env.example to .env and set DB_PASSWORD first.' }

$bin = Join-Path $PSScriptRoot '.venv\Scripts'
if (-not (Test-Path "$bin\python.exe")) { Invoke-Step 'Create .venv' { python -m venv .venv } }
Invoke-Step 'Install packages' { & "$bin\python.exe" -m pip install --quiet --disable-pip-version-check -r requirements.txt }
if (-not (Test-Path 'data\raw\Train-*.csv')) {
    Invoke-Step 'Download the Kaggle data' { & "$bin\python.exe" data\download_data.py }
}
Invoke-Step 'Load the raw tables' { & "$bin\python.exe" etl\load_raw.py }

$env:PATH = "$bin;$env:PATH"
Push-Location dbt
try {
    Invoke-Step 'Install dbt packages' { dotenv -f ..\.env run -- dbt deps --profiles-dir . }
    Invoke-Step 'Build and test the warehouse' { dotenv -f ..\.env run -- dbt build --profiles-dir . }
}
finally { Pop-Location }
Write-Host "`nDone. Open dashboard\Healthcare_Claim_Analytics.pbip and click Refresh." -ForegroundColor Green
