[CmdletBinding()]
param(
    [string]$EnvironmentName = "python-scripts",
    [string]$CondaExecutable = "C:\Program Files\ArcGIS\Pro\bin\Python\Scripts\conda.exe",
    [switch]$Recreate
)

$ErrorActionPreference = "Stop"
$RepositoryRoot = Split-Path -Parent $PSScriptRoot

if (-not (Test-Path $CondaExecutable)) {
    throw "ArcGIS Conda executable not found at '$CondaExecutable'. Install or update ArcGIS Pro first."
}

& $CondaExecutable env list
$existing = & $CondaExecutable env list | Where-Object {
    $_ -match "^\s*${EnvironmentName}\s+"
}

if ($Recreate -and $existing) {
    Write-Host "Removing the existing ArcGIS integration environment '$EnvironmentName'..."
    & $CondaExecutable remove --name $EnvironmentName --all -y
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to remove environment '$EnvironmentName'."
    }
    $existing = $null
}

if (-not $existing) {
    Write-Host "Cloning the ArcGIS Pro default environment into '$EnvironmentName'..."
    & $CondaExecutable create --clone arcgispro-py3 --name $EnvironmentName --pinned -y
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to clone arcgispro-py3."
    }
} else {
    Write-Host "Using existing ArcGIS integration environment '$EnvironmentName'."
}

$environmentPython = & $CondaExecutable run --name $EnvironmentName python -c "import sys; print(sys.executable)"
if ($LASTEXITCODE -ne 0) {
    throw "Could not resolve Python for environment '$EnvironmentName'."
}

Push-Location $RepositoryRoot
try {
    & $CondaExecutable run --name $EnvironmentName python -m pip install pre-commit pytest pytest-cov ruff
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to install development tools in '$EnvironmentName'."
    }
} finally {
    Pop-Location
}

& $CondaExecutable run --name $EnvironmentName python -m pip install -e (Join-Path $RepositoryRoot "packages\arcgis_pyt_packager")
if ($LASTEXITCODE -ne 0) {
    throw "Failed to install the local ArcGIS PYT packager in '$EnvironmentName'."
}

& $CondaExecutable run --name $EnvironmentName python -c "import arcpy, sys; print('PYTHON=' + sys.version.split()[0]); print('ARCGIS=' + arcpy.GetInstallInfo('desktop')['Version'])"
if ($LASTEXITCODE -ne 0) {
    throw "The cloned environment could not import ArcPy."
}

$runtime = & $CondaExecutable run --name $EnvironmentName python -c "import arcpy, sys; print(sys.version.split()[0] + '|' + arcpy.GetInstallInfo('desktop')['Version'])"
if ($LASTEXITCODE -ne 0) {
    throw "Could not determine the integration environment runtime versions."
}
$pythonVersion, $arcgisVersion = $runtime.Trim().Split("|")
$manifestPath = Join-Path $RepositoryRoot ".arcgis-env.json"
if ((Test-Path $manifestPath) -and -not $Recreate) {
    try {
        $existingManifest = Get-Content -Raw $manifestPath | ConvertFrom-Json
        $environmentMatches = $existingManifest.environmentName -eq $EnvironmentName
        $pythonMatches = $existingManifest.pythonVersion -eq $pythonVersion
        $arcgisMatches = $existingManifest.arcgisProVersion -eq $arcgisVersion
        if (-not $environmentMatches -or -not $pythonMatches -or -not $arcgisMatches) {
            throw "Recorded ArcGIS environment versions differ from the current runtime. Run bootstrap with -Recreate."
        }
    } catch {
        throw "Could not validate '$manifestPath': $($_.Exception.Message)"
    }
}
$manifest = [ordered]@{
    environmentName = $EnvironmentName
    pythonVersion = $pythonVersion
    arcgisProVersion = $arcgisVersion
}
$manifest | ConvertTo-Json -Depth 3 | Set-Content -Encoding UTF8 $manifestPath
Write-Host "Wrote integration manifest: $manifestPath"

Write-Host "ArcGIS integration environment ready:"
Write-Host "  $environmentPython"
