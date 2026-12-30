import importlib.util
import os
from pathlib import Path

import duckdb
import pandas as pd
import pytest

pytestmark = pytest.mark.unit

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
toolbox_py = REPOSITORY_ROOT / "src/toolboxes/BioMon-Tools/ImportVisits.py"
spec = importlib.util.spec_from_file_location("ImportVisits", toolbox_py)
if spec is None or spec.loader is None:
    raise RuntimeError(f"Unable to load toolbox module: {toolbox_py}")
import_visits_mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(import_visits_mod)


def _load_dotenv(path: Path) -> None:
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

VISITS_SAMPLE_DIR_VALUE = os.environ.get("MCDEP_VISITS_SAMPLE_DIR")
VISITS_SAMPLE_DIR = (
    Path(VISITS_SAMPLE_DIR_VALUE).expanduser()
    if VISITS_SAMPLE_DIR_VALUE
    else None
)
REPRESENTATIVE_WORKBOOK = (
    VISITS_SAMPLE_DIR / "20261218 Final DEP 2026.xlsx"
    if VISITS_SAMPLE_DIR
    else None
)
RUN_OPTIONAL_INTEGRATION = os.environ.get("RUN_OPTIONAL_INTEGRATION") == "1"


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
    optional_fields = import_visits_mod.ALLOWED_FIELDS - set(
        import_visits_mod.REQUIRED_FIELDS
    )
    assert "STATION" not in optional_fields
    assert "SAMPLEABLE" in optional_fields


def test_preview_projection_has_no_preview_source_and_limits_fields():
    imported_fields = ["SAMPLEABLE", "SAMPLE_STATUS", "DATA_NOTES"]
    projection = import_visits_mod._build_visit_projection(imported_fields)

    assert "PREVIEW_SOURCE" not in projection
    assert projection.index('"SOURCE_FILE"') < projection.index('"IMPORT_STATUS"')
    assert projection.index('"IMPORT_STATUS"') < projection.index('"IMPORT_MESSAGE"')
    assert '"SAMPLEABLE"' in projection
    assert '"PC_PH"' not in projection


def test_upload_projection_preserves_form_order():
    imported_fields = ["DATA_NOTES", "SAMPLE_STATUS", "SAMPLEABLE"]
    projection = import_visits_mod._build_upload_projection(
        imported_fields,
        include_global_id=False,
    )

    assert projection.index('"SAMPLE_STATUS"') < projection.index('"SAMPLEABLE"')
    assert projection.index('"SAMPLEABLE"') < projection.index('"DATA_NOTES"')


def test_bulk_upload_watermark_expression():
    expression = import_visits_mod.bulk_upload_data_notes_sql()

    assert "Bulk upload as of" in expression
    assert "SPLIT_PART" in expression
    assert '"_IMPORT_FIELD_DATA_NOTES"' in expression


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


def test_synthesized_sample_workbook_validates(synth_visits_workbook):
    errors, warnings = import_visits_mod.validate_visits_excel_schema(
        str(synth_visits_workbook)
    )

    assert not errors
    assert synth_visits_workbook.stat().st_size > 0


@pytest.mark.skipif(
    not RUN_OPTIONAL_INTEGRATION
    or REPRESENTATIVE_WORKBOOK is None
    or not REPRESENTATIVE_WORKBOOK.exists(),
    reason="Optional representative Visits workbook is unavailable",
)
@pytest.mark.integration
def test_representative_dep_2026_workbook(tmp_path):
    assert REPRESENTATIVE_WORKBOOK is not None

    original_errors, _original_warnings = (
        import_visits_mod.validate_visits_excel_schema(
            str(REPRESENTATIVE_WORKBOOK)
        )
    )
    assert not original_errors

    workbook = pd.read_excel(REPRESENTATIVE_WORKBOOK, sheet_name="Visits")
    assert workbook.shape == (120, 6)
    assert workbook["VISIT_TYPE"].unique().tolist() == ["BIB"]

    with pd.ExcelWriter(tmp_path / "representative_visits.xlsx", engine="openpyxl") as writer:
        workbook.to_excel(writer, sheet_name="Visits", index=False)

    validation_xlsx = tmp_path / "representative_visits.xlsx"
    errors, _warnings = import_visits_mod.validate_visits_excel_schema(
        str(validation_xlsx)
    )
    assert not errors

    sampleable_codes = []
    for value in workbook["SAMPLEABLE"].dropna():
        sampleable_codes.append(
            import_visits_mod.normalize_sampleable_value(value)
        )
    assert set(sampleable_codes).issubset(
        import_visits_mod.SAMPLEABLE_VALUES
    )

    invalid_statuses = [
        (row["SAMPLE_STATUS"], row["VISIT_TYPE"])
        for _, row in workbook.iterrows()
        if not import_visits_mod.is_valid_sample_status(
            row["VISIT_TYPE"],
            row["SAMPLE_STATUS"],
        )
    ]
    assert invalid_statuses
    assert {status for status, _visit_type in invalid_statuses} == {"Sampled"}


@pytest.mark.skipif(
    not RUN_OPTIONAL_INTEGRATION
    or REPRESENTATIVE_WORKBOOK is None
    or not REPRESENTATIVE_WORKBOOK.exists(),
    reason="Optional representative Visits workbook is unavailable",
)
@pytest.mark.integration
def test_representative_dep_2026_duckdb_transformation():
    assert REPRESENTATIVE_WORKBOOK is not None

    con = duckdb.connect(":memory:")
    con.execute("INSTALL spatial; LOAD spatial")

    raw_columns = [
        "SOURCE_FILE VARCHAR",
        "STATION VARCHAR",
        "VISIT_DATE TIMESTAMP",
        "VISIT_TYPE VARCHAR",
    ]
    for field in sorted(
        import_visits_mod.ALLOWED_FIELDS
        - set(import_visits_mod.REQUIRED_FIELDS)
    ):
        if field in import_visits_mod.INTEGER_FIELDS:
            field_type = "INTEGER"
        elif field in import_visits_mod.FLOAT_FIELDS:
            field_type = "DOUBLE"
        elif field in import_visits_mod.DATETIME_FIELDS:
            field_type = "TIMESTAMP"
        else:
            field_type = "VARCHAR"
        raw_columns.append(f'"{field}" {field_type}')

    con.execute(
        "CREATE TABLE raw_visits (" + ", ".join(raw_columns) + ");"
    )
    con.execute(
        f"""
        CREATE TEMP TABLE _stg_visits AS
        SELECT * FROM read_xlsx(
            '{str(REPRESENTATIVE_WORKBOOK).replace(chr(92), "/")}',
            sheet='Visits',
            all_varchar=true
        );
        """
    )

    select_items = [
        (
            f"'{REPRESENTATIVE_WORKBOOK.name.replace(chr(39), chr(39) * 2)}'"
            " AS SOURCE_FILE"
        ),
        "TRIM(STATION::VARCHAR) AS STATION",
        (
            "COALESCE("
            "TRY_CAST(VISIT_DATE AS TIMESTAMP),"
            "TRY_CAST("
            "TRY_STRPTIME(TRIM(VISIT_DATE::VARCHAR), '%m/%d/%Y') "
            "AS TIMESTAMP"
            "),"
            "TRY_CAST("
            "TRY_STRPTIME("
            "TRIM(VISIT_DATE::VARCHAR), '%Y-%m-%d %H:%M:%S'"
            ") AS TIMESTAMP"
            "),"
            "TRY_CAST("
            "CAST('1899-12-30' AS DATE)"
            " + TRY_CAST("
            "FLOOR(TRY_CAST(VISIT_DATE AS DOUBLE)) AS INTEGER"
            ") AS TIMESTAMP"
            ")"
            ") + INTERVAL 12 HOUR AS VISIT_DATE"
        ),
        "UPPER(TRIM(VISIT_TYPE::VARCHAR)) AS VISIT_TYPE",
    ]
    stg_columns = {
        str(row[1]).upper()
        for row in con.execute(
            "PRAGMA table_info('_stg_visits')"
        ).fetchall()
    }

    for field in sorted(
        import_visits_mod.ALLOWED_FIELDS
        - set(import_visits_mod.REQUIRED_FIELDS)
    ):
        if field not in stg_columns:
            select_items.append(f'NULL AS "{field}"')
        elif field == "SAMPLEABLE":
            cases = "\n".join(
                f"WHEN LOWER(TRIM(\"SAMPLEABLE\"::VARCHAR)) "
                f"= '{label}' THEN '{code}'"
                for label, code in (
                    import_visits_mod.SAMPLEABLE_LABEL_TO_CODE.items()
                )
            )
            select_items.append(
                "CASE "
                + cases
                + " ELSE NULLIF(TRIM(\"SAMPLEABLE\"::VARCHAR), '') "
                + 'END AS "SAMPLEABLE"'
            )
        elif field in import_visits_mod.INTEGER_FIELDS:
            select_items.append(
                f'TRY_CAST(NULLIF(TRIM("{field}"::VARCHAR), \'\') '
                f"AS INTEGER) AS \"{field}\""
            )
        elif field in import_visits_mod.FLOAT_FIELDS:
            select_items.append(
                f'TRY_CAST(NULLIF(TRIM("{field}"::VARCHAR), \'\') '
                f"AS DOUBLE) AS \"{field}\""
            )
        elif field in import_visits_mod.DATETIME_FIELDS:
            select_items.append(
                f'TRY_CAST(NULLIF(TRIM("{field}"::VARCHAR), \'\') '
                f"AS TIMESTAMP) AS \"{field}\""
            )
        else:
            select_items.append(
                f'NULLIF(TRIM("{field}"::VARCHAR), \'\') AS "{field}"'
            )

    con.execute(
        "INSERT INTO raw_visits\nSELECT "
        + ",\n".join(select_items)
        + "\nFROM _stg_visits;"
    )
    assert con.execute("SELECT COUNT(*) FROM raw_visits").fetchone()[0] == 120

    con.execute(
        """
        CREATE TABLE visits AS
        SELECT r.*
            , NULL::VARCHAR AS GlobalID
            , NULL::GEOMETRY AS GEOM
            , NULL::DOUBLE AS x
            , NULL::DOUBLE AS y
        FROM raw_visits r;

        ALTER TABLE visits ADD COLUMN IMPORT_STATUS VARCHAR DEFAULT 'OK';
        ALTER TABLE visits ADD COLUMN IMPORT_MESSAGE VARCHAR DEFAULT '';
        """
    )

    con.execute(
        """
        UPDATE visits
        SET IMPORT_STATUS = 'ERROR',
            IMPORT_MESSAGE = CONCAT_WS(
                ' | ',
                NULLIF(IMPORT_MESSAGE, ''),
                'SAMPLE_STATUS is invalid for VISIT_TYPE'
            )
        WHERE SAMPLE_STATUS IS NOT NULL
          AND NOT (
            (
                VISIT_TYPE = 'BIB'
                AND LOWER(TRIM(SAMPLE_STATUS)) IN (
                    'planned', 'collected', 'subsampled', 'prelim id',
                    'final id', 'entered', 'reviewed', 'approved'
                )
            )
            OR (
                VISIT_TYPE = 'BIF'
                AND LOWER(TRIM(SAMPLE_STATUS)) IN (
                    'planned', 'collected', 'entered', 'reviewed', 'approved'
                )
            )
            OR (
                VISIT_TYPE = 'HAB'
                AND LOWER(TRIM(SAMPLE_STATUS)) IN (
                    'planned', 'collected', 'entered', 'reviewed', 'approved'
                )
            )
          );
        """
    )

    preview = con.execute(
        """
        SELECT
            SOURCE_FILE
            , 'Visits' AS PREVIEW_SOURCE
            , IMPORT_STATUS
            , IMPORT_MESSAGE
            , * EXCLUDE (
                SOURCE_FILE,
                GlobalID,
                IMPORT_STATUS,
                IMPORT_MESSAGE
            )
        FROM visits
        WHERE GlobalID IS NULL
        """
    ).fetchdf()
    assert preview.shape[0] == 120
