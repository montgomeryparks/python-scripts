import importlib.util
from pathlib import Path

import pandas as pd
import pytest

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


def load_toolbox_module(relative_path: str, module_name: str):
    toolbox_py = REPOSITORY_ROOT / relative_path
    spec = importlib.util.spec_from_file_location(module_name, toolbox_py)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Unable to load toolbox module: {toolbox_py}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def repository_root():
    return REPOSITORY_ROOT


@pytest.fixture
def batch_value_replace_tool():
    return load_toolbox_module(
        "src/toolboxes/GIS-Tools/BatchValueReplace.py",
        "test_batch_value_replace",
    )


@pytest.fixture
def create_import_template_tool():
    return load_toolbox_module(
        "src/toolboxes/BioMon-Tools/CreateImportTemplate.py",
        "test_create_import_template",
    )


@pytest.fixture
def import_dep_data_tool():
    return load_toolbox_module(
        "src/toolboxes/BioMon-Tools/ImportDEPData.py",
        "test_import_dep_data",
    )


@pytest.fixture
def import_visits_tool():
    return load_toolbox_module(
        "src/toolboxes/BioMon-Tools/ImportVisits.py",
        "test_import_visits",
    )


@pytest.fixture
def import_synapse_tool():
    return load_toolbox_module(
        "src/toolboxes/Analytics-Tools/ImportSynapseSchema.py",
        "test_import_synapse_schema",
    )


@pytest.fixture
def execute_duckdb_tool():
    return load_toolbox_module(
        "src/toolboxes/Champions-Tools/ExecuteDuckDBSQL.py",
        "test_execute_duckdb_sql",
    )


@pytest.fixture
def prompt_duckdb_tool():
    return load_toolbox_module(
        "src/toolboxes/Champions-Tools/PromptDuckDBSQL.py",
        "test_prompt_duckdb_sql",
    )


@pytest.fixture
def gis_tool_modules():
    paths = (
        ("add_geographic_fields", "src/toolboxes/GIS-Tools/AddGeographicFields.py"),
        ("batch_calculate_field", "src/toolboxes/GIS-Tools/BatchCalculateField.py"),
        ("match_field_aliases", "src/toolboxes/GIS-Tools/MatchFieldAliases.py"),
        ("find_web_maps", "src/toolboxes/GIS-Tools/FindWebMapsUsingServices.py"),
        ("update_geographic_fields", "src/toolboxes/GIS-Tools/UpdateGeographicFields.py"),
    )
    return {
        name: load_toolbox_module(path, f"test_{name}")
        for name, path in paths
    }


@pytest.fixture(params=[
    "src/toolboxes/Analytics-Tools/ImportSynapseSchema.py",
    "src/toolboxes/Champions-Tools/ExecuteDuckDBSQL.py",
    "src/toolboxes/Champions-Tools/PromptDuckDBSQL.py",
    "src/toolboxes/GIS-Tools/AddGeographicFields.py",
    "src/toolboxes/GIS-Tools/BatchCalculateField.py",
    "src/toolboxes/GIS-Tools/MatchFieldAliases.py",
    "src/toolboxes/GIS-Tools/FindWebMapsUsingServices.py",
    "src/toolboxes/GIS-Tools/UpdateGeographicFields.py",
])
def toolbox_module(request):
    module_name = "test_" + Path(request.param).stem.lower()
    return load_toolbox_module(request.param, module_name)


def _read_dotenv_path(variable_name: str):
    env_path = REPOSITORY_ROOT / ".env"
    if not env_path.exists():
        return None
    for line in env_path.read_text(encoding="utf-8").splitlines():
        key, separator, value = line.partition("=")
        if separator and key.strip() == variable_name:
            path = Path(value.strip().strip('"'))
            return path if path.exists() else None
    return None


def _synthetic_value(column_name: str):
    name = str(column_name).strip().upper()
    if name in {"STATION", "SITE"}:
        return "TEST-STATION"
    if name in {"VISIT_TYPE", "MON_TYPE"}:
        return "BIF"
    if name in {"SAMPLE_STATUS"}:
        return "Planned"
    if name in {"SAMPLEABLE"}:
        return "S"
    if name in {"SPECIES", "TAXA"}:
        return "Synthetic species"
    if "DATE" in name:
        return "2026-01-15"
    if name in {"PASS1", "PASS2", "#INDVS", "#GRIDS", "TRAYS"}:
        return 1
    if name in {"PH"}:
        return 7.2
    if name in {"DISOXY", "H2OTEMP_C", "AIRTEMP", "CONDUCT", "TURBIDITY"}:
        return 10.0
    if name.endswith("_SAT") or name == "%_SAT":
        return 85.0
    if name in {"DATA_NOTES", "COMMENTS", "RHAB_NOTES"}:
        return "Synthesized fixture"
    return "SYNTH"


@pytest.fixture
def synth_dep_workbook(tmp_path, import_dep_data_tool):
    sample_dir = _read_dotenv_path("MCDEP_SAMPLE_DIR")
    sample_columns: dict[str, list[str]] = {}
    if sample_dir:
        sample_files = sorted(sample_dir.glob("*.xlsx"))
        for sample_file in sample_files:
            try:
                with pd.ExcelFile(sample_file) as workbook:
                    for sheet_name in workbook.sheet_names:
                        if sheet_name in import_dep_data_tool.REQUIRED_SCHEMA:
                            frame = pd.read_excel(
                                sample_file,
                                sheet_name=sheet_name,
                                nrows=0,
                            )
                            sample_columns[sheet_name] = list(frame.columns)
                if sample_columns:
                    break
            except (OSError, ValueError):
                continue

    sheets = ["PhysChem", "Rhab"]
    for optional_sheet in ("Fish", "Benthics"):
        if optional_sheet in sample_columns:
            sheets.append(optional_sheet)

    output = tmp_path / "synthesized_dep.xlsx"
    with pd.ExcelWriter(output, engine="openpyxl") as writer:
        for sheet_name in sheets:
            required_columns = list(
                import_dep_data_tool.REQUIRED_SCHEMA[sheet_name]
            )
            actual_columns = sample_columns.get(sheet_name, [])
            columns = list(dict.fromkeys(required_columns + actual_columns))
            frame = pd.DataFrame(
                [
                    {
                        column: _synthetic_value(column)
                        for column in columns
                    }
                    for _ in range(2)
                ],
                columns=columns,
            )
            frame.to_excel(writer, sheet_name=sheet_name, index=False)
    return output


@pytest.fixture
def synth_visits_workbook(tmp_path, import_visits_tool):
    sample_dir = _read_dotenv_path("MCDEP_VISITS_SAMPLE_DIR")
    columns = list(import_visits_tool.ALLOWED_FIELDS)
    if sample_dir:
        sample_files = sorted(sample_dir.glob("*.xlsx"))
        for sample_file in sample_files:
            try:
                frame = pd.read_excel(
                    sample_file,
                    sheet_name="Visits",
                    nrows=0,
                )
                if list(frame.columns):
                    columns = list(frame.columns)
                    break
            except (OSError, ValueError):
                continue

    output = tmp_path / "synthesized_visits.xlsx"
    frame = pd.DataFrame(
        [
            {
                column: _synthetic_value(column)
                for column in columns
            }
            for _ in range(2)
        ],
        columns=columns,
    )
    frame.to_excel(output, sheet_name="Visits", index=False)
    return output


@pytest.fixture
def synapse_metadata_csv(tmp_path):
    output = tmp_path / "synapse_metadata.csv"
    output.write_text(
        "RowOrder,Name,Type,Precision,Scale,Nullable\n"
        "1,OBJECTID,int,10,0,false\n"
        "2,PARK_NAME,nvarchar,80,0,true\n"
        "3,SHAPE,geometry,0,0,true\n",
        encoding="utf-8",
    )
    return output


@pytest.fixture
def sample_sql_file(tmp_path):
    output = tmp_path / "sample.sql"
    output.write_text(
        "SELECT PARK_NAME, COUNT(*) AS feature_count\n"
        "FROM Test_Layer\n"
        "GROUP BY PARK_NAME\n",
        encoding="utf-8",
    )
    return output
