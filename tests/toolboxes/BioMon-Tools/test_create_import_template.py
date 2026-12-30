from pathlib import Path

import pandas as pd
import pytest

pytestmark = pytest.mark.unit


def test_create_import_template_tool_structure(create_import_template_tool):
    tool = create_import_template_tool.CreateImportTemplate()

    assert tool.label == "Create Import Template"
    assert tool.canRunInBackground is False
    params = tool.getParameterInfo()
    assert len(params) == 2
    assert params[0].filter.list == ["Import DEP Data", "Import Visits"]
    assert params[1].filter.list == ["xlsx"]


def test_create_dep_import_template(tmp_path, create_import_template_tool):
    output_path = tmp_path / "dep_template.xlsx"

    created_path = create_import_template_tool.create_import_template(
        "Import DEP Data",
        str(output_path),
    )

    assert Path(created_path) == output_path
    workbook = pd.ExcelFile(output_path)
    assert workbook.sheet_names == ["Benthics", "Fish", "PhysChem", "Rhab"]

    benthics = pd.read_excel(output_path, sheet_name="Benthics", nrows=0)
    assert list(benthics.columns) == list(
        create_import_template_tool.DEP_TEMPLATE_SHEETS["Benthics"]
    )

    physchem = pd.read_excel(output_path, sheet_name="PhysChem", nrows=0)
    assert "MON_TYPE" in physchem.columns
    workbook.close()


def test_create_visits_import_template(tmp_path, create_import_template_tool):
    output_path = tmp_path / "visits_template.xlsx"

    created_path = create_import_template_tool.create_import_template(
        "Import Visits",
        str(output_path),
    )

    assert Path(created_path) == output_path
    workbook = pd.ExcelFile(output_path)
    assert workbook.sheet_names == ["Visits"]

    visits = pd.read_excel(output_path, sheet_name="Visits", nrows=0)
    assert list(visits.columns) == list(
        create_import_template_tool.VISITS_TEMPLATE_FIELDS
    )
    assert visits.columns[:3].tolist() == [
        "STATION",
        "VISIT_DATE",
        "VISIT_TYPE",
    ]
    workbook.close()


def test_create_import_template_rejects_unknown_type(
    tmp_path,
    create_import_template_tool,
):
    try:
        create_import_template_tool.create_import_template(
            "Unknown Import",
            str(tmp_path / "template.xlsx"),
        )
    except ValueError as exc:
        assert "Unsupported import tool" in str(exc)
    else:
        raise AssertionError("Expected unsupported import tool error")
