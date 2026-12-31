# Contributing

## Core Development

Use an isolated uv environment for source development and unit tests:

```powershell
uv sync --group dev
uv run pre-commit install
uv run pytest -q
uv run python build_toolboxes.py
```

Do not modify files in `dist/`; it contains generated `.pyt` artifacts.

Rebuilds must be deterministic across Python hash seeds. Utility resolution is ordered and the generated artifacts should have stable hashes.

New behavioral tests should pass in the core `.venv` with mocked `arcpy`. Keep real ArcGIS and external-service checks explicit and optional.

## ArcGIS Integration

Run ArcGIS-dependent work in a dedicated clone:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/bootstrap_arcgis.ps1 -EnvironmentName python-scripts
```

The bootstrap script must not be used against the default `arcgispro-py3` environment. Recreate the clone intentionally after an ArcGIS Pro update rather than installing untested changes into the default environment.

Unit tests use an `arcpy` adapter unless `ARCGIS_INTEGRATION=1` is set. Optional local workbook tests require `RUN_OPTIONAL_INTEGRATION=1` and paths from `.env`.

## Packager

The AST packager is a distinct local workspace package at `packages/arcgis_pyt_packager`. Its package tests run from the repository root:

```powershell
uv run pytest packages/arcgis_pyt_packager/tests -q
```

Keep the package API independent of ArcGIS Pro so it can later move to a separate repository.

## Pull Requests

Pull requests must pass:

* Unit tests
* Focused Ruff checks for the packager and test infrastructure
* Standalone toolbox assembly
* Python compilation of generated `.pyt` artifacts
