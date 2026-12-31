import importlib.util
import os
from pathlib import Path

import pandas as pd
import pytest

pytestmark = pytest.mark.unit

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
toolbox_py = REPOSITORY_ROOT / "src/toolboxes/BioMon-Tools/ImportDEPData.py"
spec = importlib.util.spec_from_file_location("ImportDEPData", toolbox_py)
if spec is None or spec.loader is None:
    raise RuntimeError(f"Unable to load toolbox module: {toolbox_py}")
import_dep_data_mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(import_dep_data_mod)


def _load_dotenv(path: Path) -> None:
    """Load simple KEY=VALUE entries from a dotenv file.

    Existing process environment variables take precedence over values in
    the file. This test suite intentionally avoids adding a dotenv dependency.

    Args:
        path: Path to the dotenv file.
    """
    if not path.exists():
        return

    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip("\"'")
        if key and key not in os.environ:
            os.environ[key] = value


_load_dotenv(REPOSITORY_ROOT / ".env")
SAMPLE_DIR_VALUE = os.environ.get("MCDEP_SAMPLE_DIR")
SAMPLE_DIR = Path(SAMPLE_DIR_VALUE).expanduser() if SAMPLE_DIR_VALUE else None
SAMPLE_WORKBOOK_NAMES = [
    "20261103_Gauza_2026 Summer Data.xlsx",
    "20260724_Gauza_Paint Branch.xlsx",
    "20261102_Gauza_Rock Run.xlsx",
]

SAMPLE_WORKBOOKS_AVAILABLE = bool(
    SAMPLE_DIR and all((SAMPLE_DIR / name).exists() for name in SAMPLE_WORKBOOK_NAMES)
)
RUN_OPTIONAL_INTEGRATION = os.environ.get("RUN_OPTIONAL_INTEGRATION") == "1"


@pytest.mark.skipif(
    not RUN_OPTIONAL_INTEGRATION or not SAMPLE_WORKBOOKS_AVAILABLE,
    reason="Optional MCDEP integration workbooks are unavailable",
)
@pytest.mark.integration
@pytest.mark.parametrize("workbook_name", SAMPLE_WORKBOOK_NAMES)
def test_real_workbook_schema_validation(workbook_name):
    assert SAMPLE_DIR is not None
    errors, _warnings = import_dep_data_mod.validate_excel_schema(str(SAMPLE_DIR / workbook_name))

    assert not errors


@pytest.mark.skipif(
    not RUN_OPTIONAL_INTEGRATION
    or SAMPLE_DIR is None
    or not (SAMPLE_DIR / "20261103_Gauza_2026 Summer Data.xlsx").exists(),
    reason="Optional Summer 2026 integration workbook is unavailable",
)
@pytest.mark.integration
def test_summer_workbook_accepts_missing_benthics_sheet():
    assert SAMPLE_DIR is not None
    workbook = SAMPLE_DIR / "20261103_Gauza_2026 Summer Data.xlsx"
    sheet_names = import_dep_data_mod._get_workbook_sheet_names(str(workbook))

    assert "Benthics" not in sheet_names
    assert "Fish" in sheet_names

    errors, _warnings = import_dep_data_mod.validate_excel_schema(str(workbook))
    assert not errors


def test_multi_value_parameter_falls_back_to_values():
    class MultiValueParameter:
        valueAsText = None
        values = (
            r"C:\Data\sample one.xlsx",
            r"C:\Data\sample two.xlsx",
        )

    file_list = import_dep_data_mod._get_excel_file_list(MultiValueParameter())

    assert file_list == [
        r"C:\Data\sample one.xlsx",
        r"C:\Data\sample two.xlsx",
    ]


def test_multi_value_parameter_handles_semicolon_text():
    class MultiValueParameter:
        valueAsText = "'C:\\Data\\sample one.xlsx';'C:\\Data\\sample two.xlsx'"
        values = None

    file_list = import_dep_data_mod._get_excel_file_list(MultiValueParameter())

    assert file_list == [
        r"C:\Data\sample one.xlsx",
        r"C:\Data\sample two.xlsx",
    ]


def test_missing_seasonal_sheets_are_allowed(tmp_path):
    xlsx_path = tmp_path / "spring_only.xlsx"

    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as writer:
        pd.DataFrame(
            columns=[
                "STATION",
                "SAMPLE_DATE",
                "AIRTEMP",
                "H2OTEMP_C",
                "PH",
                "DISOXY",
                "%_SAT",
                "CONDUCT",
                "Turbidity",
                "MonitoringTime",
                "COMMENTS",
            ]
        ).to_excel(writer, sheet_name="PhysChem", index=False)
        pd.DataFrame(
            columns=[
                "STATION",
                "SAMPLE_DATE",
                "INSTR_COVER",
                "EPI_SUBSTR",
                "EMBEDD",
                "CH_ALTER",
                "SED_DEPOSIT",
                "RIFFLE_FREQ",
                "CHAN_FLOW",
                "LB_BANKVEG",
                "RB_BANKVEG",
                "LB_BANKSTAB",
                "RB_BANKSTAB",
                "LB_BUFFER",
                "RB_BUFFER",
                "COMMENTS",
            ]
        ).to_excel(writer, sheet_name="Rhab", index=False)

    errors, _warnings = import_dep_data_mod.validate_excel_schema(str(xlsx_path))

    assert not errors


def test_synthesized_sample_workbook_validates(synth_dep_workbook):
    errors, warnings = import_dep_data_mod.validate_excel_schema(str(synth_dep_workbook))

    assert not errors
    assert synth_dep_workbook.stat().st_size > 0
