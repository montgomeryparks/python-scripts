from types import SimpleNamespace

import pandas as pd
import pytest

from src.utils import data_conversion, sql
from src.utils.batch_value_replace.crosswalk import (
    build_name_mapping,
    load_crosswalk,
    validate_crosswalk,
)
from src.utils.batch_value_replace.discovery import (
    classify_error,
    determine_edit_permission,
)
from src.utils.batch_value_replace.models import BatchValueReplaceConfig
from src.utils.batch_value_replace.validation import validate_configuration


def test_crosswalk_load_aliases_and_ambiguity(tmp_path):
    csv_path = tmp_path / "crosswalk.csv"
    csv_path.write_text(
        "PREV_PARK_NAME,PARK_NAME\n"
        "Old Park,New Park\n"
        "Old Ambiguous,Choice A\n"
        "Old Ambiguous,Choice B\n",
        encoding="utf-8",
    )

    frame = load_crosswalk(csv_path)
    mapping, ambiguous = build_name_mapping(frame)

    assert frame["OLD"].tolist() == [
        "Old Park",
        "Old Ambiguous",
        "Old Ambiguous",
    ]
    assert mapping["Old Park"] == "New Park"
    assert "Old Ambiguous" not in mapping
    assert set(ambiguous["Old Ambiguous"]) == {"Choice A", "Choice B"}
    assert validate_crosswalk(frame) == []
    assert validate_crosswalk(pd.DataFrame()) == ["Crosswalk CSV is empty."]


def test_validate_configuration_reports_invalid_inputs(tmp_path):
    config = BatchValueReplaceConfig(
        mode="update",
        csv_path=tmp_path / "missing.csv",
        output_path=tmp_path / "wrong.txt",
        candidate_layer_limit=0,
        query_batch_size=0,
        edit_batch_size=0,
        profile=None,
        portal_url="portal.example.test",
    )

    errors = validate_configuration(config)

    assert any("Crosswalk" in error for error in errors)
    assert any(".xlsx" in error for error in errors)
    assert any("Candidate" in error for error in errors)
    assert any("Query batch" in error for error in errors)
    assert any("Portal URL" in error for error in errors)
    assert any("reviewed update workbook" in error for error in errors)


@pytest.mark.parametrize(
    ("exception", "status"),
    [
        (TimeoutError("request timed out"), "CONNECTION_FAILED"),
        (RuntimeError("HTTP 404 not found"), "NOT_FOUND"),
        (RuntimeError("HTTP 403 forbidden"), "ACCESS_DENIED"),
        (RuntimeError("HTTP 500 service not started"), "SERVICE_NOT_STARTED"),
        (RuntimeError("authentication token required"), "AUTHENTICATION_REQUIRED"),
    ],
)
def test_classify_error_maps_common_failures(exception, status):
    assert classify_error(exception)[0] == status


def test_determine_edit_permission_rejects_external_service(monkeypatch):
    gis = SimpleNamespace(
        url="https://portal.example.test",
        users=SimpleNamespace(me=SimpleNamespace(role="viewer")),
        properties={"user": {"role": "viewer"}},
    )
    item = SimpleNamespace(url="https://utility.arcgis.com/rest")
    resource = SimpleNamespace(
        url="https://utility.arcgis.com/rest/FeatureServer/0",
        properties={"capabilities": "Update"},
    )

    monkeypatch.setattr(
        "src.utils.batch_value_replace.discovery.is_user_admin",
        lambda _gis: False,
    )
    result = determine_edit_permission(gis, item, resource)

    assert result == (
        "No",
        "ACCESS_DENIED",
        "Service belongs to an outside portal or utility server and cannot be edited via admin override.",
    )


def test_sql_referenced_fields_and_pushdown():
    fields = [
        SimpleNamespace(name="PARK_NAME", type="String"),
        SimpleNamespace(name="OBJECTID", type="OID"),
    ]

    assert sql.get_referenced_fields("SELECT PARK_NAME FROM Parks", fields) == ["PARK_NAME"]
    assert sql.get_referenced_fields("SELECT * FROM Parks", fields) == [
        "PARK_NAME",
        "OBJECTID",
    ]

    pushdown = sql.extract_where_clauses(
        "SELECT PARK_NAME FROM Parks WHERE PARK_NAME = 'Test'",
        {"Parks": fields},
    )

    assert "PARK_NAME" in pushdown["Parks"]


def test_sql_sanitize_where_clause(monkeypatch):
    monkeypatch.setattr(
        sql.arcpy,
        "ListFields",
        lambda _layer: [SimpleNamespace(name="PARK_NAME")],
    )

    assert (
        sql.sanitize_where_clause(
            "PARK_NAME = 'Test'",
            "PARK_NAME = 'Test'",
        )
        == "[PARK_NAME] = 'Test'"
    )


def test_norm_and_dtype_mapping():
    frame = pd.DataFrame({"PARK_NAME": ["", "Test"], "COUNT": [1, 2]})

    result = data_conversion._norm(frame, ["PARK_NAME"])

    assert pd.isna(result.loc[0, "PARK_NAME"])
    assert data_conversion.map_pandas_dtype_to_arcpy(pd.Series([1, 2]).dtype) == "LONG"
    assert data_conversion.map_pandas_dtype_to_arcpy(pd.Series([1.0, 2.0]).dtype) == "DOUBLE"
    assert data_conversion.map_pandas_dtype_to_arcpy(pd.Series(["A"]).dtype) == "TEXT"
