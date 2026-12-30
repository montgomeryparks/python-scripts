import logging
import os
import traceback

import arcpy
import duckdb
import pandas as pd

from src.utils.arc_logging import setup_arcgis_logging
from src.utils.auth import get_portal_token
from src.utils.constants import URL_BIOMON_EDIT_FS, URL_BIOMON_STATIONS
from src.utils.data_conversion import (
    df_to_esri_features,
    duckdb_to_memory,
    featureservice_to_df,
    run_apply_edits,
)

logger = logging.getLogger("biomon_tools")

LAYERS = {"visits": 0}
DEFAULT_WKID = 2248

REQUIRED_FIELDS = ("STATION", "VISIT_DATE", "VISIT_TYPE")

ALLOWED_FIELDS = {
    "STATION",
    "VISIT_DATE",
    "VISIT_TYPE",
    "SAMPLE_STATUS",
    "SAMPLEABLE",
    "CREW",
    "CREW_COUNT",
    "FISH_LEADER1",
    "FISH_LEADER2",
    "BEN_SAMPLER",
    "BEN_SUBSAMPLER",
    "BEN_TAXONOMIST1",
    "BEN_TAXONOMIST2",
    "FISH_TAXONOMIST1",
    "FISH_TAXONOMIST2",
    "HAB_ASSESSOR",
    "HAB_ASSESSOR2",
    "PC_TIME",
    "PC_DO_SAT",
    "PC_AIRTEMP_F",
    "PC_AIRTEMP_C",
    "PC_DO_CONC",
    "PC_WATERTEMP_C",
    "PC_COND",
    "PC_PH",
    "PC_CONDRAW",
    "PC_TURB",
    "PC_NOTES",
    "PC_AIRTEMP_QUAL",
    "PC_WATERTEMP_QUAL",
    "PC_PH_QUAL",
    "PC_DO_CONC_QUAL",
    "PC_DO_SAT_QUAL",
    "PC_COND_QUAL",
    "PC_TURB_QUAL",
    "SHOCK_TIME",
    "SHOCK_COUNT",
    "BIOMASS_1",
    "BIOMASS_2",
    "BIOMASS_3",
    "BIOMASS_TOTAL_KG",
    "RHAB_INSTREAMCOVER",
    "RHAB_EPISUBSTRATE",
    "RHAB_EMBEDDEDNESS",
    "RHAB_CHANNELALT",
    "RHAB_SEDDEPOSIT",
    "RHAB_RIFFLEFREQ",
    "RHAB_CHANNELFLOWSTATUS",
    "RHAB_VEG_LB",
    "RHAB_VEG_RB",
    "RHAB_STABILITY_LB",
    "RHAB_STABILITY_RB",
    "RHAB_BUFFER_LB",
    "RHAB_BUFFER_RB",
    "RHAB_NOTES",
    "BE_SEVERITY_LB",
    "BE_SEVERITY_RB",
    "BE_EXTENT_LB",
    "BE_EXTENT_RB",
    "BE_AVGHEIGHT_LB",
    "BE_AVGHEIGHT_RB",
    "BFS_SEVERITY",
    "BFS_COBBLE",
    "BFS_GRAVEL",
    "BFS_SAND",
    "BFS_SILTCLAY",
    "WD_INSTREAM_WD",
    "WD_DEWATERED_WD",
    "WD_INSTREAM_RW",
    "WD_DEWATERED_RW",
    "DTM_WETTEDWIDTH_0M",
    "DTM_THALWEGDEPTH_0M",
    "DTM_WETTEDWIDTH_25M",
    "DTM_THALWEGDEPTH_25M",
    "DTM_WETTEDWIDTH_50M",
    "DTM_THALWEGDEPTH_50M",
    "DTM_WETTEDWIDTH_75M",
    "DTM_THALWEGDEPTH_75M",
    "DTM_DEPTH_MAX",
    "DTM_WETTEDWIDTH_MAX",
    "SC_RIFFLE",
    "SC_BEDROCK",
    "SC_BEAVERPOND",
    "SC_RUNGLIDE",
    "SC_BOULDER_LG",
    "SC_CRAYFISHBURROW",
    "SC_SHALLOWPOOL",
    "SC_BOULDER_SM",
    "SC_ORANGEFLOC",
    "SC_DEEPPOOL",
    "SC_COBBLE",
    "SC_FILALGAE",
    "SC_UNDERCUTBANK",
    "SC_GRAVEL",
    "SC_OVERHEADCOVER",
    "SC_SAND",
    "SC_BRAIDED",
    "SC_SILTCLAY",
    "SUHA_INSTREAMCOVER_MBSS",
    "SUHA_RIFFLERUN_QUALITY",
    "SUHA_EPIFAUNAL_MBSS",
    "SUHA_RIFFLERUN_EXTENT",
    "SUHA_VELDEPDIVERSITY",
    "SUHA_EMBEDDEDNESS",
    "SUHA_POOLGLIDEEDDY_QUALITY",
    "SUHA_SHADING",
    "SUHA_POOLGLIDEEDDY_EXTENT",
    "SUHA_NOTES",
    "EP_PLANTS",
    "AV_SUBMERGED",
    "AV_EMERGENT",
    "AV_FLOATING",
    "AV_NNI",
    "AV_NOTES",
    "DATA_ENTERER",
    "DATA_ENTER_DATE",
    "DATA_REVIEWER",
    "DATA_REVIEW_DATE",
    "DATA_NOTES",
}

# Non-repeat, workbook-visible fields in Survey123 form order.
SURVEY_FORM_FIELD_ORDER = (
    "STATION",
    "VISIT_DATE",
    "VISIT_TYPE",
    "SAMPLE_STATUS",
    "SAMPLEABLE",
    "CREW",
    "CREW_COUNT",
    "FISH_LEADER1",
    "FISH_LEADER2",
    "BEN_SAMPLER",
    "BEN_SUBSAMPLER",
    "BEN_TAXONOMIST1",
    "BEN_TAXONOMIST2",
    "FISH_TAXONOMIST1",
    "FISH_TAXONOMIST2",
    "HAB_ASSESSOR",
    "HAB_ASSESSOR2",
    "PC_TIME",
    "PC_DO_SAT",
    "PC_AIRTEMP_F",
    "PC_AIRTEMP_C",
    "PC_DO_CONC",
    "PC_WATERTEMP_C",
    "PC_COND",
    "PC_PH",
    "PC_CONDRAW",
    "PC_TURB",
    "PC_NOTES",
    "PC_AIRTEMP_QUAL",
    "PC_WATERTEMP_QUAL",
    "PC_PH_QUAL",
    "PC_DO_CONC_QUAL",
    "PC_DO_SAT_QUAL",
    "PC_COND_QUAL",
    "PC_TURB_QUAL",
    "SHOCK_TIME",
    "SHOCK_COUNT",
    "BIOMASS_1",
    "BIOMASS_2",
    "BIOMASS_3",
    "BIOMASS_TOTAL_KG",
    "RHAB_INSTREAMCOVER",
    "RHAB_EPISUBSTRATE",
    "RHAB_EMBEDDEDNESS",
    "RHAB_CHANNELALT",
    "RHAB_SEDDEPOSIT",
    "RHAB_RIFFLEFREQ",
    "RHAB_CHANNELFLOWSTATUS",
    "RHAB_VEG_LB",
    "RHAB_VEG_RB",
    "RHAB_STABILITY_LB",
    "RHAB_STABILITY_RB",
    "RHAB_BUFFER_LB",
    "RHAB_BUFFER_RB",
    "RHAB_NOTES",
    "BE_SEVERITY_LB",
    "BE_SEVERITY_RB",
    "BE_EXTENT_LB",
    "BE_EXTENT_RB",
    "BE_AVGHEIGHT_LB",
    "BE_AVGHEIGHT_RB",
    "BFS_SEVERITY",
    "BFS_COBBLE",
    "BFS_GRAVEL",
    "BFS_SAND",
    "BFS_SILTCLAY",
    "WD_INSTREAM_WD",
    "WD_DEWATERED_WD",
    "WD_INSTREAM_RW",
    "WD_DEWATERED_RW",
    "DTM_WETTEDWIDTH_0M",
    "DTM_THALWEGDEPTH_0M",
    "DTM_WETTEDWIDTH_25M",
    "DTM_THALWEGDEPTH_25M",
    "DTM_WETTEDWIDTH_50M",
    "DTM_THALWEGDEPTH_50M",
    "DTM_WETTEDWIDTH_75M",
    "DTM_THALWEGDEPTH_75M",
    "DTM_DEPTH_MAX",
    "DTM_WETTEDWIDTH_MAX",
    "SC_RIFFLE",
    "SC_BEDROCK",
    "SC_BEAVERPOND",
    "SC_RUNGLIDE",
    "SC_BOULDER_LG",
    "SC_CRAYFISHBURROW",
    "SC_SHALLOWPOOL",
    "SC_BOULDER_SM",
    "SC_ORANGEFLOC",
    "SC_DEEPPOOL",
    "SC_COBBLE",
    "SC_FILALGAE",
    "SC_UNDERCUTBANK",
    "SC_GRAVEL",
    "SC_OVERHEADCOVER",
    "SC_SAND",
    "SC_BRAIDED",
    "SC_SILTCLAY",
    "SUHA_INSTREAMCOVER_MBSS",
    "SUHA_RIFFLERUN_QUALITY",
    "SUHA_EPIFAUNAL_MBSS",
    "SUHA_RIFFLERUN_EXTENT",
    "SUHA_VELDEPDIVERSITY",
    "SUHA_EMBEDDEDNESS",
    "SUHA_POOLGLIDEEDDY_QUALITY",
    "SUHA_SHADING",
    "SUHA_POOLGLIDEEDDY_EXTENT",
    "SUHA_NOTES",
    "EP_PLANTS",
    "AV_SUBMERGED",
    "AV_EMERGENT",
    "AV_FLOATING",
    "AV_NNI",
    "AV_NOTES",
    "DATA_ENTERER",
    "DATA_ENTER_DATE",
    "DATA_REVIEWER",
    "DATA_REVIEW_DATE",
    "DATA_NOTES",
)

VISIT_TYPES = {"BIB", "BIF", "HAB", "OTH", "NSA"}
SAMPLEABLE_VALUES = {"S", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10"}
SAMPLEABLE_LABEL_TO_CODE = {
    "sampleable": "S",
    "dry streambed": "1",
    "too deep": "2",
    "marsh, no defined channel": "3",
    "excessive vegetation": "4",
    "excessive vegetatio": "4",
    "impoundment": "5",
    "tidally influenced": "6",
    "permission denied": "7",
    "unsafe": "8",
    "beaver": "9",
    "other": "10",
}

SAMPLE_STATUS_BY_VISIT_TYPE = {
    "BIB": {"Planned", "Collected", "Subsampled", "Prelim ID", "Final ID", "Entered", "Reviewed", "Approved"},
    "BIF": {"Planned", "Collected", "Entered", "Reviewed", "Approved"},
    "HAB": {"Planned", "Collected", "Entered", "Reviewed", "Approved"},
}


def normalize_sampleable_value(value) -> str | None:
    """Map a Survey123 sampleable label to its stored choice code.

    Args:
        value: Imported label or existing choice code.

    Returns:
        Choice code, or None when the value is blank.

    Raises:
        ValueError: If a nonblank value is neither a recognized label nor code.
    """
    if value is None or pd.isna(value):
        return None
    text = str(value).strip()
    if not text:
        return None
    if text in SAMPLEABLE_VALUES:
        return text
    normalized = text.casefold()
    if normalized not in SAMPLEABLE_LABEL_TO_CODE:
        raise ValueError(f"Invalid SAMPLEABLE value: {text}")
    return SAMPLEABLE_LABEL_TO_CODE[normalized]


def is_valid_sample_status(visit_type: str, sample_status) -> bool:
    """Check a SAMPLE_STATUS value for a visit type.

    Args:
        visit_type: Survey visit type code.
        sample_status: Imported status label.

    Returns:
        True when the status belongs to the visit type's CSV choice list.
    """
    if sample_status is None or pd.isna(sample_status):
        return True
    allowed = SAMPLE_STATUS_BY_VISIT_TYPE.get(str(visit_type).strip().upper())
    if allowed is None:
        return True
    return str(sample_status).strip().casefold() in {
        value.casefold() for value in allowed
    }


PRESENCE_VALUES = {"A", "P", "E"}
SEVERITY_VALUES = {"0", "1", "2", "3"}
YES_NO_VALUES = {"Yes", "No"}
EPA_QUALIFIER_VALUES = {"ARO", "EFA", "ERR", "FEQ", "ISP", "NRR", "NRS", "OTH", "XNC"}

CHOICE_FIELDS = {
    "VISIT_TYPE": VISIT_TYPES,
    "SAMPLEABLE": SAMPLEABLE_VALUES,
    "SC_RIFFLE": PRESENCE_VALUES,
    "SC_BEDROCK": PRESENCE_VALUES,
    "SC_BEAVERPOND": PRESENCE_VALUES,
    "SC_RUNGLIDE": PRESENCE_VALUES,
    "SC_BOULDER_LG": PRESENCE_VALUES,
    "SC_CRAYFISHBURROW": PRESENCE_VALUES,
    "SC_SHALLOWPOOL": PRESENCE_VALUES,
    "SC_BOULDER_SM": PRESENCE_VALUES,
    "SC_ORANGEFLOC": PRESENCE_VALUES,
    "SC_DEEPPOOL": PRESENCE_VALUES,
    "SC_COBBLE": PRESENCE_VALUES,
    "SC_FILALGAE": PRESENCE_VALUES,
    "SC_UNDERCUTBANK": PRESENCE_VALUES,
    "SC_GRAVEL": PRESENCE_VALUES,
    "SC_OVERHEADCOVER": PRESENCE_VALUES,
    "SC_SAND": PRESENCE_VALUES,
    "SC_BRAIDED": PRESENCE_VALUES,
    "SC_SILTCLAY": PRESENCE_VALUES,
    "AV_SUBMERGED": PRESENCE_VALUES,
    "AV_EMERGENT": PRESENCE_VALUES,
    "AV_FLOATING": PRESENCE_VALUES,
    "AV_NNI": PRESENCE_VALUES,
    "BE_SEVERITY_LB": SEVERITY_VALUES,
    "BE_SEVERITY_RB": SEVERITY_VALUES,
    "BFS_SEVERITY": SEVERITY_VALUES,
    "BFS_COBBLE": YES_NO_VALUES,
    "BFS_GRAVEL": YES_NO_VALUES,
    "BFS_SAND": YES_NO_VALUES,
    "BFS_SILTCLAY": YES_NO_VALUES,
    "PC_AIRTEMP_QUAL": {"ARO", "EFA", "ERR", "FEQ", "ISP", "NRR", "NRS", "OTH", "XNC"},
    "PC_WATERTEMP_QUAL": {"ARO", "EFA", "ERR", "FEQ", "ISP", "NRR", "NRS", "OTH", "XNC"},
    "PC_PH_QUAL": {"ARO", "EFA", "ERR", "FEQ", "ISP", "NRR", "NRS", "OTH", "XNC"},
    "PC_DO_CONC_QUAL": {"ARO", "EFA", "ERR", "FEQ", "ISP", "NRR", "NRS", "OTH", "XNC"},
    "PC_DO_SAT_QUAL": {"ARO", "EFA", "ERR", "FEQ", "ISP", "NRR", "NRS", "OTH", "XNC"},
    "PC_COND_QUAL": {"ARO", "EFA", "ERR", "FEQ", "ISP", "NRR", "NRS", "OTH", "XNC"},
    "PC_TURB_QUAL": {"ARO", "EFA", "ERR", "FEQ", "ISP", "NRR", "NRS", "OTH", "XNC"},
}

RANGE_FIELDS_20 = (
    "RHAB_INSTREAMCOVER",
    "RHAB_EPISUBSTRATE",
    "RHAB_EMBEDDEDNESS",
    "RHAB_CHANNELALT",
    "RHAB_SEDDEPOSIT",
    "RHAB_RIFFLEFREQ",
    "RHAB_CHANNELFLOWSTATUS",
    "RHAB_VEG_LB",
    "RHAB_VEG_RB",
    "SUHA_INSTREAMCOVER_MBSS",
    "SUHA_RIFFLERUN_QUALITY",
    "SUHA_EPIFAUNAL_MBSS",
    "SUHA_VELDEPDIVERSITY",
    "SUHA_POOLGLIDEEDDY_QUALITY",
)

INTEGER_FIELDS = {
    "CREW_COUNT",
    "PC_AIRTEMP_F",
    "PC_AIRTEMP_C",
    "PC_COND",
    "PC_CONDRAW",
    "PC_TURB",
    "SHOCK_TIME",
    "SHOCK_COUNT",
    "RHAB_INSTREAMCOVER",
    "RHAB_EPISUBSTRATE",
    "RHAB_EMBEDDEDNESS",
    "RHAB_CHANNELALT",
    "RHAB_SEDDEPOSIT",
    "RHAB_RIFFLEFREQ",
    "RHAB_CHANNELFLOWSTATUS",
    "RHAB_VEG_LB",
    "RHAB_VEG_RB",
    "RHAB_STABILITY_LB",
    "RHAB_STABILITY_RB",
    "RHAB_BUFFER_LB",
    "RHAB_BUFFER_RB",
    "BE_SEVERITY_LB",
    "BE_SEVERITY_RB",
    "BE_EXTENT_LB",
    "BE_EXTENT_RB",
    "BFS_SEVERITY",
    "WD_INSTREAM_WD",
    "WD_DEWATERED_WD",
    "WD_INSTREAM_RW",
    "WD_DEWATERED_RW",
    "DTM_THALWEGDEPTH_0M",
    "DTM_THALWEGDEPTH_25M",
    "DTM_THALWEGDEPTH_50M",
    "DTM_THALWEGDEPTH_75M",
    "DTM_DEPTH_MAX",
    "SUHA_INSTREAMCOVER_MBSS",
    "SUHA_RIFFLERUN_QUALITY",
    "SUHA_EPIFAUNAL_MBSS",
    "SUHA_RIFFLERUN_EXTENT",
    "SUHA_VELDEPDIVERSITY",
    "SUHA_POOLGLIDEEDDY_QUALITY",
    "SUHA_POOLGLIDEEDDY_EXTENT",
}

FLOAT_FIELDS = {
    "PC_DO_SAT",
    "PC_DO_CONC",
    "PC_WATERTEMP_C",
    "PC_PH",
    "BIOMASS_1",
    "BIOMASS_2",
    "BIOMASS_3",
    "BIOMASS_TOTAL_KG",
    "BE_AVGHEIGHT_LB",
    "BE_AVGHEIGHT_RB",
    "DTM_WETTEDWIDTH_0M",
    "DTM_WETTEDWIDTH_25M",
    "DTM_WETTEDWIDTH_50M",
    "DTM_WETTEDWIDTH_75M",
    "DTM_WETTEDWIDTH_MAX",
    "SUHA_EMBEDDEDNESS",
    "SUHA_SHADING",
}

DATETIME_FIELDS = {"DATA_ENTER_DATE", "DATA_REVIEW_DATE"}


def _get_excel_file_list(parameter) -> list[str]:
    """Resolve selected .xlsx paths from an ArcGIS multi-value parameter."""
    raw_value = getattr(parameter, "valueAsText", None)
    values = getattr(parameter, "values", None)
    candidates = values if values else (raw_value if raw_value else [])

    if isinstance(candidates, str):
        candidates = candidates.split(";")

    file_list: list[str] = []
    for candidate in candidates:
        if candidate is None:
            continue
        path = str(candidate).strip().strip("'").strip('"')
        if path and path not in file_list:
            file_list.append(path)
    return file_list


def validate_visits_excel_schema(xlsx_path: str) -> tuple[list[str], list[str]]:
    """Validate a Survey123-style Visits workbook.

    Args:
        xlsx_path: Path to an .xlsx workbook.

    Returns:
        Schema error and warning lists.
    """
    errors: list[str] = []
    warnings: list[str] = []
    file_name = os.path.basename(xlsx_path)

    try:
        workbook = pd.ExcelFile(xlsx_path)
        sheet_names = [str(name) for name in workbook.sheet_names]
    except PermissionError:
        return [f"[{file_name}] Permission denied: Close the workbook and try again."], []
    except (OSError, ValueError, RuntimeError) as exc:
        return [f"[{file_name}] Could not read Excel workbook: {exc}"], []
    finally:
        if "workbook" in locals():
            workbook.close()

    if "Visits" not in sheet_names:
        found_sheets = ", ".join(sheet_names) if sheet_names else "none"
        return [
            (
                f"[{file_name}] Missing required sheet 'Visits'. "
                f"Found sheet(s): {found_sheets}. "
                "Rename the data sheet to 'Visits' before import."
            )
        ], []

    try:
        df_header = pd.read_excel(xlsx_path, sheet_name="Visits", nrows=0)
    except (OSError, ValueError, KeyError, RuntimeError) as exc:
        return [f"[{file_name}] Could not inspect the Visits sheet: {exc}"], []

    actual_fields = [str(column).strip() for column in df_header.columns]
    missing_fields = [field for field in REQUIRED_FIELDS if field not in actual_fields]
    extraneous_fields = [field for field in actual_fields if field not in ALLOWED_FIELDS]

    if missing_fields:
        errors.append(
            f"[{file_name}] Visits sheet is missing required field(s): "
            f"{', '.join(missing_fields)}"
        )
    if extraneous_fields:
        errors.append(
            f"[{file_name}] Visits sheet contains extraneous/repeat field(s): "
            f"{', '.join(extraneous_fields)}"
        )

    return errors, warnings


def _clear_preview_datasets(active_map) -> None:
    names = (
        "preview_visits_update",
        "preview_visits_insert",
    )
    if active_map is None:
        return
    for layer in active_map.listLayers():
        if layer.name in names:
            active_map.removeLayer(layer)
    for table in active_map.listTables():
        if table.name in names:
            active_map.removeTable(table)
    for name in names:
        path = f"memory\\{name}"
        if arcpy.Exists(path):
            arcpy.management.Delete(path)


def _refresh_visits_existing(con: duckdb.DuckDBPyConnection, token: str) -> None:
    df_visits = featureservice_to_df(
        f"{URL_BIOMON_EDIT_FS}/{LAYERS['visits']}",
        out_fields=["GlobalID", "STATION", "VISIT_TYPE", "VISIT_DATE", "DATA_NOTES"],
        token=token,
    )
    if df_visits.empty:
        con.execute("""
            CREATE OR REPLACE TABLE visits_existing (
                GlobalID VARCHAR,
                STATION VARCHAR,
                VISIT_TYPE VARCHAR,
                VISIT_DATE TIMESTAMP,
                DATA_NOTES VARCHAR,
                geom GEOMETRY
            );
        """)
        return

    con.register("df_visits", df_visits)
    con.execute("""
        CREATE OR REPLACE TABLE visits_existing AS
        SELECT
            * EXCLUDE (GEOMWKB, VISIT_DATE)
            , CAST(epoch_ms(VISIT_DATE::BIGINT)::DATE AS TIMESTAMP) + INTERVAL 12 HOUR AS VISIT_DATE
            , ST_GeomFromWKB(GEOMWKB) AS geom
        FROM df_visits;
    """)


def _execute_duckdb(
    con: duckdb.DuckDBPyConnection,
    stage: str,
    sql: str,
) -> None:
    """Execute SQL and add an import-stage label to parser/binder errors.

    Args:
        con: Active in-memory DuckDB connection.
        stage: Human-readable description of the operation.
        sql: SQL statement to execute.

    Raises:
        ValueError: With the stage and original DuckDB error message.
    """
    try:
        con.execute(sql)
    except duckdb.Error as exc:
        statement_preview = " ".join(sql.strip().split())
        if len(statement_preview) > 1500:
            statement_preview = statement_preview[:1500] + "..."
        raise ValueError(
            f"DuckDB failed during {stage}: {exc}\nGenerated SQL: {statement_preview}"
        ) from exc


def _quote_sql_identifier(field: str) -> str:
    """Return a DuckDB double-quoted SQL identifier."""
    return '"' + field.replace('"', '""') + '"'


def bulk_upload_data_notes_sql() -> str:
    """Build SQL that appends the Import Visits bulk-upload watermark.

    Returns:
        SQL expression that preserves existing text before an earlier bulk
        upload marker, includes supplied workbook text, and appends the current
        date watermark. The expression is only executed when DATA_NOTES was
        included in the workbook.
    """
    return """
        CASE
            WHEN "_IMPORT_FIELD_DATA_NOTES" THEN
                CONCAT_WS(
                    ' ',
                    NULLIF(
                        TRIM(
                            SPLIT_PART(
                                COALESCE(ve.DATA_NOTES, ''),
                                'Bulk upload as of',
                                1
                            )
                        ),
                        ''
                    ),
                    NULLIF(TRIM(COALESCE(r.DATA_NOTES, '')), ''),
                    'Bulk upload as of ' || CURRENT_DATE || '.'
                )
            ELSE r.DATA_NOTES
        END
    """


def _import_field_flag(field: str) -> str:
    """Return the internal per-row flag name for an imported workbook field."""
    return "_IMPORT_FIELD_" + field


def _get_imported_fields(
    con: duckdb.DuckDBPyConnection,
    table: str,
    where_clause: str,
) -> list[str]:
    """Return imported Survey123 fields present in matching rows."""
    imported: list[str] = []
    for field in SURVEY_FORM_FIELD_ORDER:
        flag = _import_field_flag(field)
        if flag not in {
            str(row[1])
            for row in con.execute(
                f"PRAGMA table_info('{table}')"
            ).fetchall()
        }:
            continue
        count = con.execute(
            f"SELECT COUNT(*) FROM {table} "
            f"WHERE ({where_clause}) AND \"{flag}\""
        ).fetchone()
        if count and count[0] > 0:
            imported.append(field)
    return imported


def _build_visit_projection(
    imported_fields: list[str],
    include_status: bool = False,
    include_global_id: bool = False,
) -> str:
    """Build a Survey123-ordered Visit projection."""
    columns = [
        '"SOURCE_FILE"',
        '"IMPORT_STATUS"',
        '"IMPORT_MESSAGE"',
        '"STATION"',
        '"VISIT_DATE"',
        '"VISIT_TYPE"',
    ]
    if include_status:
        columns = [
            '"SOURCE_FILE"',
            '"IMPORT_STATUS"',
            '"IMPORT_MESSAGE"',
            '"STATION"',
            '"VISIT_DATE"',
            '"VISIT_TYPE"',
        ]
    if include_global_id:
        columns.insert(3, '"GlobalID"')
    columns.extend(
        _quote_sql_identifier(field)
        for field in imported_fields
        if field not in {"STATION", "VISIT_DATE", "VISIT_TYPE"}
    )
    return ", ".join(columns)


def _build_upload_projection(
    imported_fields: list[str],
    include_global_id: bool,
) -> str:
    """Build a non-duplicated, form-ordered Visit applyEdits projection."""
    columns: list[str] = []
    if include_global_id:
        columns.append('"GlobalID"')
    columns.extend(['"STATION"', '"VISIT_DATE"', '"VISIT_TYPE"'])
    for field in SURVEY_FORM_FIELD_ORDER:
        if field in {"STATION", "VISIT_DATE", "VISIT_TYPE"}:
            continue
        if field in imported_fields:
            columns.append(_quote_sql_identifier(field))
            flag = _import_field_flag(field)
            columns.append(_quote_sql_identifier(flag))
    columns.append('"GEOM"')
    columns.append('"x"')
    columns.append('"y"')
    return ", ".join(columns)


def _strip_unimported_visit_attributes(
    features: list[dict],
    df: pd.DataFrame,
) -> list[dict]:
    """Remove omitted optional fields from each applyEdits feature."""
    for feature, (_, row) in zip(features, df.iterrows()):
        attributes = feature.get("attributes", {})
        for field in SURVEY_FORM_FIELD_ORDER:
            flag = _import_field_flag(field)
            if flag in df.columns:
                imported = bool(row.get(flag, False))
                if not imported:
                    attributes.pop(field, None)
    return features


class ImportVisits:
    def __init__(self):
        self.label = "Import Visits"
        self.description = (
            "Uploads one or more Survey123-style Visits sheets to the "
            "Biological Monitoring Visits feature layer."
        )
        self.canRunInBackground = False

    def getParameterInfo(self):
        in_xlsx = arcpy.Parameter(
            displayName="Input Biological Monitoring Visits Excel File(s) (.xlsx)",
            name="in_excel_files",
            datatype="DEFile",
            parameterType="Required",
            direction="Input",
            multiValue=True,
        )
        in_xlsx.filter.list = ["xlsx"]

        validate_only = arcpy.Parameter(
            displayName="Validate Only (Preview Inserts/Updates)",
            name="validate_only",
            datatype="GPBoolean",
            parameterType="Optional",
            direction="Input",
        )
        validate_only.value = True

        preview_output = arcpy.Parameter(
            displayName="Preview Datasets",
            name="out_preview_datasets",
            datatype=["GPFeatureLayer", "GPTableView"],
            parameterType="Derived",
            direction="Output",
            multiValue=True,
        )
        return [in_xlsx, validate_only, preview_output]

    def isLicensed(self):
        return True

    def updateParameters(self, parameters):
        return

    def updateMessages(self, parameters):
        param_xlsx = parameters[0]
        param_xlsx.clearMessage()
        file_list = _get_excel_file_list(param_xlsx)
        if not file_list:
            return

        errors: list[str] = []
        warnings: list[str] = []
        for path in file_list:
            if not os.path.exists(path):
                errors.append(f"[{os.path.basename(path)}] File does not exist.")
            elif not path.lower().endswith(".xlsx"):
                errors.append(f"[{os.path.basename(path)}] Input must be an .xlsx workbook.")
            else:
                file_errors, file_warnings = validate_visits_excel_schema(path)
                errors.extend(file_errors)
                warnings.extend(file_warnings)

        if errors:
            param_xlsx.setErrorMessage(
                "Excel Schema Validation Failed:\n - " + "\n - ".join(errors)
            )
        elif warnings:
            param_xlsx.setWarningMessage(
                "Excel Schema Warning:\n - " + "\n - ".join(warnings)
            )

    def execute(self, parameters, messages):
        if not logger.handlers and not logging.getLogger().handlers:
            setup_arcgis_logging(logging.DEBUG, "biomon_tools")
        else:
            logger.handlers.clear()
            setup_arcgis_logging(logging.DEBUG, "biomon_tools")

        arcpy.env.overwriteOutput = True
        file_list = _get_excel_file_list(parameters[0])
        validate_only = bool(parameters[1].value)

        arcpy.SetProgressor(
            "step",
            "Starting Visits import...",
            0,
            6,
            1,
        )

        active_map = None
        try:
            active_map = arcpy.mp.ArcGISProject("CURRENT").activeMap
            _clear_preview_datasets(active_map)
        except OSError:
            active_map = None

        all_errors: list[str] = []
        arcpy.SetProgressorLabel("Validating workbook sheets and fields...")
        for path in file_list:
            errors, warnings = validate_visits_excel_schema(path)
            all_errors.extend(errors)
            for warning in warnings:
                logger.warning(warning)
        if all_errors:
            for error in all_errors:
                logger.error(error)
            raise arcpy.ExecuteError(
                "Execution halted due to missing or extraneous Visits data fields."
            )

        arcpy.SetProgressorPosition(2)
        con = duckdb.connect(database=":memory:")
        con.execute("INSTALL spatial; LOAD spatial;")

        try:
            arcpy.SetProgressorLabel("Retrieving stations and existing visits...")
            token = get_portal_token()
            df_stations = featureservice_to_df(
                URL_BIOMON_STATIONS,
                out_fields=["STATION"],
                token=token,
            )
            if df_stations.empty:
                raise ValueError("Failed to retrieve station records.")

            con.register("df_stations", df_stations)
            con.execute("""
                CREATE OR REPLACE TABLE stations AS
                SELECT
                    * EXCLUDE (GEOMWKB)
                    , ST_GeomFromWKB(GEOMWKB) AS geom
                FROM df_stations;
            """)
            _refresh_visits_existing(con, token)

            raw_columns = [
                "SOURCE_FILE VARCHAR",
                "STATION VARCHAR",
                "VISIT_DATE TIMESTAMP",
                "VISIT_TYPE VARCHAR",
            ]
            for field in sorted(ALLOWED_FIELDS - set(REQUIRED_FIELDS)):
                if field in INTEGER_FIELDS:
                    raw_columns.append(f'"{field}" INTEGER')
                elif field in FLOAT_FIELDS:
                    raw_columns.append(f'"{field}" DOUBLE')
                elif field in DATETIME_FIELDS:
                    raw_columns.append(f'"{field}" TIMESTAMP')
                else:
                    raw_columns.append(f'"{field}" VARCHAR')
                raw_columns.append(
                    f'"{_import_field_flag(field)}" BOOLEAN'
                )
            _execute_duckdb(
                con,
                "creating the raw Visits table",
                "CREATE OR REPLACE TABLE raw_visits ("
                + ", ".join(raw_columns)
                + ");",
            )

            arcpy.SetProgressorPosition(3)
            for target_file in file_list:
                base_name = os.path.basename(target_file)
                arcpy.SetProgressorLabel(f"Reading Visits sheet: {base_name}")
                safe_target_file = target_file.replace("\\", "/")
                _execute_duckdb(
                    con,
                    f"reading the Visits sheet from {base_name}",
                    f"""
                        CREATE OR REPLACE TEMP TABLE _stg_visits AS
                        SELECT * FROM read_xlsx(
                            '{safe_target_file}',
                            sheet='Visits',
                            all_varchar=true
                        );
                    """,
                )

                stg_columns = {
                    str(row[1]).upper()
                    for row in con.execute("PRAGMA table_info('_stg_visits')").fetchall()
                }
                for field in REQUIRED_FIELDS:
                    if field not in stg_columns:
                        raise ValueError(f"Visits sheet is missing required field '{field}'.")

                base_name_sql = base_name.replace("'", "''")
                select_items = [
                    f"'{base_name_sql}' AS SOURCE_FILE",
                    "TRIM(STATION::VARCHAR) AS STATION",
                    """
                    COALESCE(
                        TRY_CAST(VISIT_DATE AS TIMESTAMP),
                        TRY_CAST(
                            TRY_STRPTIME(
                                TRIM(VISIT_DATE::VARCHAR),
                                '%m/%d/%Y'
                            ) AS TIMESTAMP
                        ),
                        TRY_CAST(
                            TRY_STRPTIME(
                                TRIM(VISIT_DATE::VARCHAR),
                                '%Y-%m-%d %H:%M:%S'
                            ) AS TIMESTAMP
                        ),
                        TRY_CAST(
                            CAST('1899-12-30' AS DATE)
                            + TRY_CAST(
                                FLOOR(TRY_CAST(VISIT_DATE AS DOUBLE))
                                AS INTEGER
                            ) AS TIMESTAMP
                        )
                    ) + INTERVAL 12 HOUR AS VISIT_DATE
                    """,
                    "UPPER(TRIM(VISIT_TYPE::VARCHAR)) AS VISIT_TYPE",
                ]
                for field in sorted(ALLOWED_FIELDS - set(REQUIRED_FIELDS)):
                    if field not in stg_columns:
                        select_items.append(f"NULL AS \"{field}\"")
                        select_items.append(
                            f"FALSE AS \"{_import_field_flag(field)}\""
                        )
                    elif field == "SAMPLEABLE":
                        sampleable_cases = "\n".join(
                            f"WHEN LOWER(TRIM(\"SAMPLEABLE\"::VARCHAR)) = '{label.replace(chr(39), chr(39) * 2)}' "
                            f"THEN '{code}'"
                            for label, code in SAMPLEABLE_LABEL_TO_CODE.items()
                        )
                        select_items.append(
                            "CASE "
                            + sampleable_cases
                            + " ELSE NULLIF(TRIM(\"SAMPLEABLE\"::VARCHAR), '') END AS \"SAMPLEABLE\""
                        )
                        select_items.append(
                            f"TRUE AS \"{_import_field_flag(field)}\""
                        )
                    elif field in INTEGER_FIELDS:
                        select_items.append(
                            "TRY_CAST(NULLIF(TRIM("
                            + _quote_sql_identifier(field)
                            + "::VARCHAR), '') AS INTEGER) AS "
                            + _quote_sql_identifier(field)
                        )
                        select_items.append(
                            f"TRUE AS \"{_import_field_flag(field)}\""
                        )
                    elif field in FLOAT_FIELDS:
                        select_items.append(
                            "TRY_CAST(NULLIF(TRIM("
                            + _quote_sql_identifier(field)
                            + "::VARCHAR), '') AS DOUBLE) AS "
                            + _quote_sql_identifier(field)
                        )
                        select_items.append(
                            f"TRUE AS \"{_import_field_flag(field)}\""
                        )
                    elif field in DATETIME_FIELDS:
                        select_items.append(
                            "TRY_CAST(NULLIF(TRIM("
                            + _quote_sql_identifier(field)
                            + "::VARCHAR), '') AS TIMESTAMP) AS "
                            + _quote_sql_identifier(field)
                        )
                        select_items.append(
                            f"TRUE AS \"{_import_field_flag(field)}\""
                        )
                    else:
                        select_items.append(
                            "NULLIF(TRIM("
                            + _quote_sql_identifier(field)
                            + "::VARCHAR), '') AS "
                            + _quote_sql_identifier(field)
                        )
                        select_items.append(
                            f"TRUE AS \"{_import_field_flag(field)}\""
                        )

                _execute_duckdb(
                    con,
                    f"transforming the Visits sheet from {base_name}",
                    "INSERT INTO raw_visits\nSELECT "
                    + ",\n".join(select_items)
                    + "\nFROM _stg_visits;",
                )

            arcpy.SetProgressorPosition(4)
            arcpy.SetProgressorLabel("Joining visits to stations and existing records...")
            _execute_duckdb(
                con,
                "joining Visit rows to stations and existing visits",
                """
                    CREATE OR REPLACE TABLE visits AS
                    SELECT
                        r.* EXCLUDE (DATA_NOTES)
                        , """ + bulk_upload_data_notes_sql() + """ AS DATA_NOTES
                        , ve.GlobalID
                        , COALESCE(ve.geom, s.geom) AS GEOM
                        , ST_X(COALESCE(ve.geom, s.geom)) AS x
                        , ST_Y(COALESCE(ve.geom, s.geom)) AS y
                    FROM raw_visits r
                    LEFT JOIN visits_existing ve
                        ON r.STATION = ve.STATION
                        AND r.VISIT_TYPE = ve.VISIT_TYPE
                        AND DATE(r.VISIT_DATE) = DATE(ve.VISIT_DATE)
                    LEFT JOIN stations s
                        ON r.STATION = s.STATION;
                """,
            )

            arcpy.SetProgressorPosition(5)
            arcpy.SetProgressorLabel("Applying Survey123 validation rules...")
            con.execute("""
                ALTER TABLE visits
                    ADD COLUMN IMPORT_STATUS VARCHAR DEFAULT 'OK';
                ALTER TABLE visits
                    ADD COLUMN IMPORT_MESSAGE VARCHAR DEFAULT '';

                UPDATE visits
                SET IMPORT_STATUS = 'ERROR',
                    IMPORT_MESSAGE = CONCAT_WS(
                        ' | ',
                        NULLIF(IMPORT_MESSAGE, ''),
                        'Unknown station'
                    )
                WHERE STATION NOT IN (SELECT STATION FROM stations);

                UPDATE visits
                SET IMPORT_STATUS = 'ERROR',
                    IMPORT_MESSAGE = CONCAT_WS(
                        ' | ',
                        NULLIF(IMPORT_MESSAGE, ''),
                        'Invalid VISIT_TYPE'
                    )
                WHERE VISIT_TYPE NOT IN ('BIB', 'BIF', 'HAB', 'OTH', 'NSA');

                UPDATE visits
                SET IMPORT_STATUS = 'ERROR',
                    IMPORT_MESSAGE = CONCAT_WS(
                        ' | ',
                        NULLIF(IMPORT_MESSAGE, ''),
                        'Invalid or missing VISIT_DATE'
                    )
                WHERE VISIT_DATE IS NULL;
            """)

            con.execute("""
                UPDATE visits
                SET IMPORT_STATUS = 'ERROR',
                    IMPORT_MESSAGE = CONCAT_WS(
                        ' | ',
                        NULLIF(IMPORT_MESSAGE, ''),
                        'Invalid PC_PH (Must be 0-14)'
                    )
                WHERE PC_PH IS NOT NULL AND (PC_PH < 0 OR PC_PH > 14);

                UPDATE visits
                SET IMPORT_STATUS = CASE
                        WHEN IMPORT_STATUS = 'ERROR' THEN 'ERROR'
                        ELSE 'WARNING'
                    END,
                    IMPORT_MESSAGE = CONCAT_WS(
                        ' | ',
                        NULLIF(IMPORT_MESSAGE, ''),
                        'Invalid PC_TURB (Must be 0-10)'
                    )
                WHERE PC_TURB IS NOT NULL AND (PC_TURB < 0 OR PC_TURB > 10);

                UPDATE visits
                SET IMPORT_STATUS = 'ERROR',
                    IMPORT_MESSAGE = CONCAT_WS(
                        ' | ',
                        NULLIF(IMPORT_MESSAGE, ''),
                        'Invalid PC_TIME (Must be HHMM)'
                    )
                WHERE PC_TIME IS NOT NULL
                  AND (
                        LENGTH(PC_TIME) != 4
                        OR TRY_CAST(SUBSTR(PC_TIME, 1, 2) AS INTEGER) >= 24
                        OR TRY_CAST(SUBSTR(PC_TIME, 3, 2) AS INTEGER) >= 60
                  );
            """)

            for field in RANGE_FIELDS_20:
                _execute_duckdb(
                    con,
                    f"validating {field}",
                    f"""
                        UPDATE visits
                        SET IMPORT_STATUS = 'ERROR',
                            IMPORT_MESSAGE = CONCAT_WS(
                                ' | ',
                                NULLIF(IMPORT_MESSAGE, ''),
                                'Invalid {field} (Must be 0-20)'
                            )
                        WHERE "{field}" IS NOT NULL
                          AND ("{field}" < 0 OR "{field}" > 20);
                    """,
                )

            range_fields_10 = (
                "RHAB_STABILITY_LB",
                "RHAB_STABILITY_RB",
                "RHAB_BUFFER_LB",
                "RHAB_BUFFER_RB",
            )
            for field in range_fields_10:
                _execute_duckdb(
                    con,
                    f"validating {field}",
                    f"""
                        UPDATE visits
                        SET IMPORT_STATUS = 'ERROR',
                            IMPORT_MESSAGE = CONCAT_WS(
                                ' | ',
                                NULLIF(IMPORT_MESSAGE, ''),
                                'Invalid {field} (Must be 0-10)'
                            )
                        WHERE "{field}" IS NOT NULL
                          AND ("{field}" < 0 OR "{field}" > 10);
                    """,
                )

            for field, allowed_values in CHOICE_FIELDS.items():
                escaped_values = ", ".join(
                    "'" + str(value).replace("'", "''") + "'"
                    for value in sorted(allowed_values)
                )
                _execute_duckdb(
                    con,
                    f"validating the {field} choice",
                    f"""
                        UPDATE visits
                        SET IMPORT_STATUS = 'ERROR',
                            IMPORT_MESSAGE = CONCAT_WS(
                                ' | ',
                                NULLIF(IMPORT_MESSAGE, ''),
                                'Invalid {field}: ' || COALESCE(NULLIF(TRIM("{field}"::VARCHAR), ''), '<blank>')
                            )
                        WHERE "{field}" IS NOT NULL
                          AND TRIM("{field}"::VARCHAR) NOT IN ({escaped_values});
                    """,
                )

            con.execute("""
                UPDATE visits
                SET IMPORT_STATUS = 'ERROR',
                    IMPORT_MESSAGE = CONCAT_WS(
                        ' | ',
                        NULLIF(IMPORT_MESSAGE, ''),
                        'SAMPLE_STATUS is invalid for VISIT_TYPE: '
                        || COALESCE(NULLIF(TRIM(SAMPLE_STATUS), ''), '<blank>')
                        || ' (VISIT_TYPE: '
                        || COALESCE(NULLIF(TRIM(VISIT_TYPE), ''), '<blank>')
                        || ')'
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
            """)

            for field in ("PC_PH",):
                con.execute(f"""
                    UPDATE visits
                    SET IMPORT_STATUS = 'ERROR',
                        IMPORT_MESSAGE = CONCAT_WS(
                            ' | ',
                            NULLIF(IMPORT_MESSAGE, ''),
                            'Enter a valid PH value (0-14) with one decimal place.'
                        )
                    WHERE "{field}" IS NOT NULL
                      AND NOT (
                        REGEXP_FULL_MATCH(CAST("{field}" AS VARCHAR), '^[0-9](\\.[0-9])?$')
                        AND "{field}" >= 0
                        AND "{field}" <= 14
                      );
                """)

            for field in ("BIOMASS_1", "BIOMASS_2", "BIOMASS_3"):
                con.execute(f"""
                    UPDATE visits
                    SET IMPORT_STATUS = 'ERROR',
                        IMPORT_MESSAGE = CONCAT_WS(
                            ' | ',
                            NULLIF(IMPORT_MESSAGE, ''),
                            'Invalid {field}: use a number with up to 3 decimal places.'
                        )
                    WHERE "{field}" IS NOT NULL
                      AND NOT REGEXP_FULL_MATCH(
                        CAST("{field}" AS VARCHAR),
                        '^[0-9]+(\\.[0-9]{{1,3}})?$'
                      );
                """)

            wetted_width_fields = (
                "DTM_WETTEDWIDTH_0M",
                "DTM_WETTEDWIDTH_25M",
                "DTM_WETTEDWIDTH_50M",
                "DTM_WETTEDWIDTH_75M",
                "DTM_WETTEDWIDTH_MAX",
            )
            for field in wetted_width_fields:
                con.execute(f"""
                    UPDATE visits
                    SET IMPORT_STATUS = 'ERROR',
                        IMPORT_MESSAGE = CONCAT_WS(
                            ' | ',
                            NULLIF(IMPORT_MESSAGE, ''),
                            'Check the decimal precision of {field}; use one decimal place.'
                        )
                    WHERE "{field}" IS NOT NULL
                      AND NOT REGEXP_FULL_MATCH(
                        CAST("{field}" AS VARCHAR),
                        '^\\d+(\\.\\d)?$'
                      );
                """)

            for field in ("SUHA_EMBEDDEDNESS", "SUHA_SHADING"):
                con.execute(f"""
                    UPDATE visits
                    SET IMPORT_STATUS = 'ERROR',
                        IMPORT_MESSAGE = CONCAT_WS(
                            ' | ',
                            NULLIF(IMPORT_MESSAGE, ''),
                            'Value out of integer 0 to 100'
                        )
                    WHERE "{field}" IS NOT NULL
                      AND ("{field}" < 0 OR "{field}" > 100);
                """)

            con.execute("""
                UPDATE visits
                SET IMPORT_STATUS = 'ERROR',
                    IMPORT_MESSAGE = CONCAT_WS(
                        ' | ',
                        NULLIF(IMPORT_MESSAGE, ''),
                        'Invalid! Eroded Extent must equal 0 if Severity is 0 - None.'
                    )
                WHERE (
                        BE_SEVERITY_LB = '0' AND BE_EXTENT_LB IS DISTINCT FROM 0
                    )
                   OR (
                        BE_SEVERITY_RB = '0' AND BE_EXTENT_RB IS DISTINCT FROM 0
                    );

                UPDATE visits
                SET IMPORT_STATUS = 'ERROR',
                    IMPORT_MESSAGE = CONCAT_WS(
                        ' | ',
                        NULLIF(IMPORT_MESSAGE, ''),
                        'Invalid! Eroded Avg. Height must equal 0 if Severity is 0 - None.'
                    )
                WHERE (
                        BE_SEVERITY_LB = '0' AND BE_AVGHEIGHT_LB IS DISTINCT FROM 0
                    )
                   OR (
                        BE_SEVERITY_RB = '0' AND BE_AVGHEIGHT_RB IS DISTINCT FROM 0
                    );

                UPDATE visits
                SET IMPORT_STATUS = 'ERROR',
                    IMPORT_MESSAGE = CONCAT_WS(
                        ' | ',
                        NULLIF(IMPORT_MESSAGE, ''),
                        'Invalid! Cobble, Gravel, Sand, and Silt/Clay cannot be Yes if Severity is 0 - None.'
                    )
                WHERE BFS_SEVERITY = '0'
                  AND (
                    LOWER(BFS_COBBLE) = 'yes'
                    OR LOWER(BFS_GRAVEL) = 'yes'
                    OR LOWER(BFS_SAND) = 'yes'
                    OR LOWER(BFS_SILTCLAY) = 'yes'
                  );
            """)

            update_imported_fields = _get_imported_fields(
                con,
                "visits",
                "GlobalID IS NOT NULL AND IMPORT_STATUS != 'ERROR'",
            )
            insert_imported_fields = _get_imported_fields(
                con,
                "visits",
                "GlobalID IS NULL AND IMPORT_STATUS != 'ERROR'",
            )

            df_visits_update = con.sql(
                "SELECT "
                + _build_upload_projection(update_imported_fields, True)
                + " FROM visits "
                + "WHERE GlobalID IS NOT NULL "
                + "AND IMPORT_STATUS != 'ERROR'"
            ).df()
            df_visits_insert = con.sql(
                "SELECT "
                + _build_upload_projection(insert_imported_fields, False)
                + " FROM visits "
                + "WHERE GlobalID IS NULL "
                + "AND IMPORT_STATUS != 'ERROR'"
            ).df()

            validation_errors = con.execute(
                "SELECT COUNT(*) FROM visits WHERE IMPORT_STATUS = 'ERROR'"
            ).fetchone()[0]
            if validation_errors > 0:
                validate_only = True

            arcpy.SetProgressorPosition(6)
            arcpy.SetProgressorLabel(
                "Creating previews..." if validate_only else "Upserting Visits records..."
            )
            preview_outputs: list[str] = []
            if validate_only:
                exclude_cols = {"x", "y"}

                update_imported_fields = _get_imported_fields(
                    con,
                    "visits",
                    "GlobalID IS NOT NULL",
                )
                insert_imported_fields = _get_imported_fields(
                    con,
                    "visits",
                    "GlobalID IS NULL",
                )

                update_query = (
                    "SELECT "
                    + _build_visit_projection(update_imported_fields)
                    + ", GEOM, x, y FROM visits "
                    + "WHERE GlobalID IS NOT NULL"
                )
                insert_query = (
                    "SELECT "
                    + _build_visit_projection(insert_imported_fields)
                    + ", GEOM, x, y FROM visits "
                    + "WHERE GlobalID IS NULL"
                )

                path_update = duckdb_to_memory(
                    con,
                    update_query,
                    "preview_visits_update",
                    DEFAULT_WKID,
                    active_map,
                    exclude_cols=exclude_cols,
                )
                if path_update:
                    preview_outputs.append(path_update)

                path_insert = duckdb_to_memory(
                    con,
                    insert_query,
                    "preview_visits_insert",
                    DEFAULT_WKID,
                    active_map,
                    exclude_cols=exclude_cols,
                )
                if path_insert:
                    preview_outputs.append(path_insert)
            else:
                if len(df_visits_update) > 0:
                    update_features = df_to_esri_features(
                        df_visits_update,
                        True,
                        True,
                        "GlobalID",
                        DEFAULT_WKID,
                    )
                    update_features = _strip_unimported_visit_attributes(
                        update_features,
                        df_visits_update,
                    )
                    run_apply_edits(
                        URL_BIOMON_EDIT_FS,
                        LAYERS["visits"],
                        update_features,
                        token,
                        True,
                    )
                if len(df_visits_insert) > 0:
                    insert_features = df_to_esri_features(
                        df_visits_insert,
                        True,
                        False,
                        "GlobalID",
                        DEFAULT_WKID,
                    )
                    insert_features = _strip_unimported_visit_attributes(
                        insert_features,
                        df_visits_insert,
                    )
                    run_apply_edits(
                        URL_BIOMON_EDIT_FS,
                        LAYERS["visits"],
                        insert_features,
                        token,
                        False,
                    )

                logger.info("Biological Monitoring Visits import completed successfully.")

            if preview_outputs:
                parameters[2].value = preview_outputs

        except (duckdb.Error, ValueError, arcpy.ExecuteError) as exc:
            logger.error(f"Execution Error encountered: {exc}")
            arcpy.AddError(f"Import failed: {exc}")
        except Exception as exc:  # noqa: BLE001
            logger.error(
                f"Unexpected Execution Error encountered: {exc}\n"
                f"{traceback.format_exc()}"
            )
            arcpy.AddError(f"Import failed: {exc}")

    def postExecute(self, parameters):
        return
