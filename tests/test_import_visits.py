import importlib.util
from pathlib import Path

toolbox_py = Path("src/toolboxes/BioMon-Tools/ImportVisits.py")
spec = importlib.util.spec_from_file_location("ImportVisits", toolbox_py)
import_visits_mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(import_visits_mod)


def test_import_visits_tool_structure():
    tool = import_visits_mod.ImportVisits()
    assert tool.label == "Import Visits"
    assert tool.canRunInBackground is False

    params = tool.getParameterInfo()
    assert len(params) == 3
    assert params[0].multiValue is True
    assert params[1].value is True


def test_required_visit_fields():
    assert import_visits_mod.REQUIRED_FIELDS == (
        "STATION",
        "VISIT_DATE",
        "VISIT_TYPE",
    )


def test_multi_value_parameter_falls_back_to_values():
    class MultiValueParameter:
        valueAsText = None
        values = (
            r"C:\Data\visits one.xlsx",
            r"C:\Data\visits two.xlsx",
        )

    assert import_visits_mod._get_excel_file_list(MultiValueParameter()) == [
        r"C:\Data\visits one.xlsx",
        r"C:\Data\visits two.xlsx",
    ]


def test_visit_schema_rejects_missing_sheet(tmp_path):
    import pandas as pd

    xlsx_path = tmp_path / "no_visits.xlsx"
    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as writer:
        pd.DataFrame({"STATION": ["S1"]}).to_excel(
            writer,
            sheet_name="WrongName",
            index=False,
        )

    errors, _warnings = import_visits_mod.validate_visits_excel_schema(
        str(xlsx_path)
    )
    assert any("Missing required sheet 'Visits'" in error for error in errors)


def test_visit_schema_rejects_missing_and_extraneous_fields(tmp_path):
    import pandas as pd

    xlsx_path = tmp_path / "invalid_visits.xlsx"
    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as writer:
        pd.DataFrame({
            "STATION": ["S1"],
            "VISIT_DATE": ["2026-01-01"],
            "FC_SPECIES": ["bluegill"],
        }).to_excel(writer, sheet_name="Visits", index=False)

    errors, _warnings = import_visits_mod.validate_visits_excel_schema(
        str(xlsx_path)
    )
    assert any("missing required field" in error.lower() for error in errors)
    assert any("FC_SPECIES" in error for error in errors)


def test_visit_schema_accepts_required_and_optional_fields(tmp_path):
    import pandas as pd

    xlsx_path = tmp_path / "valid_visits.xlsx"
    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as writer:
        pd.DataFrame({
            "STATION": ["S1"],
            "VISIT_DATE": ["2026-01-01"],
            "VISIT_TYPE": ["BIF"],
            "PC_PH": [7.2],
            "RHAB_NOTES": ["No issues"],
        }).to_excel(writer, sheet_name="Visits", index=False)

    errors, _warnings = import_visits_mod.validate_visits_excel_schema(
        str(xlsx_path)
    )
    assert not errors


def test_sampleable_labels_map_to_choice_codes():
    label_map = import_visits_mod.SAMPLEABLE_LABEL_TO_CODE
    assert label_map["Sampleable".lower()] == "S"
    assert label_map["Dry streambed".lower()] == "1"
    assert label_map["Too deep".lower()] == "2"
    assert label_map["Beaver".lower()] == "9"
    assert label_map["Other".lower()] == "10"


def test_sample_status_values_follow_visit_type():
    status_map = import_visits_mod.SAMPLE_STATUS_BY_VISIT_TYPE
    assert "Subsampled" in status_map["BIB"]
    assert "Subsampled" not in status_map["BIF"]
    assert "Planned" in status_map["HAB"]
