[CmdletBinding()]
param(
    [string]$EnvironmentName = "python-scripts",
    [string]$CondaExecutable = "C:\Program Files\ArcGIS\Pro\bin\Python\Scripts\conda.exe"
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

& $CondaExecutable run --name $EnvironmentName python -m pip install -r (Join-Path $RepositoryRoot "requirements-dev.txt")
if ($LASTEXITCODE -ne 0) {
    throw "Failed to install development tools in '$EnvironmentName'."
}

& $CondaExecutable run --name $EnvironmentName python -m pip install -e (Join-Path $RepositoryRoot "packages\arcgis_pyt_packager")
if ($LASTEXITCODE -ne 0) {
    throw "Failed to install the local ArcGIS PYT packager in '$EnvironmentName'."
}

& $CondaExecutable run --name $EnvironmentName python -c "import arcpy, sys; print('Python:', sys.version.split()[0]); print('arcpy:', arcpy.GetInstallInfo('desktop')['Version'])"
if ($LASTEXITCODE -ne 0) {
    throw "The cloned environment could not import ArcGIS $arcpy."
}

Write-Host "ArcGIS integration environment ready:"
Write-Host "  $environmentPython"
