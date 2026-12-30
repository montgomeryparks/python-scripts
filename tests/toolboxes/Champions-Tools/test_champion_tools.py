import pytest

pytestmark = pytest.mark.unit


def test_execute_duckdb_sql_contract(execute_duckdb_tool, sample_sql_file):
    tool = execute_duckdb_tool.ExecuteDuckDBSQL()
    parameters = tool.getParameterInfo()

    assert tool.label == "Execute DuckDB Spatial SQL"
    assert tool.canRunInBackground is False
    assert tool.isLicensed() is True
    assert [parameter.name for parameter in parameters] == [
        "sql_query",
        "sql_file",
        "output_name",
        "out_dataset",
    ]
    assert parameters[1].filter.list == ["sql", "txt"]

    parameters[0].value = None
    parameters[1].value = str(sample_sql_file)
    tool.updateMessages(parameters)
    assert parameters[0].error is None
    assert parameters[1].error is None


def test_execute_duckdb_sql_rejects_query_and_file(
    execute_duckdb_tool,
    sample_sql_file,
):
    tool = execute_duckdb_tool.ExecuteDuckDBSQL()
    parameters = tool.getParameterInfo()
    parameters[0].value = "SELECT 1"
    parameters[1].value = str(sample_sql_file)

    tool.updateMessages(parameters)

    assert "not both" in parameters[0].error
    assert "not both" in parameters[1].error


def test_prompt_duckdb_sql_contract(prompt_duckdb_tool, tmp_path):
    tool = prompt_duckdb_tool.PromptDuckDBSQL()
    parameters = tool.getParameterInfo()

    assert tool.label == "Prompt DuckDB SQL"
    assert tool.canRunInBackground is False
    assert tool.isLicensed() is True
    assert [parameter.name for parameter in parameters] == [
        "output_file",
        "max_distinct",
    ]

    field = type(
        "Field",
        (),
        {"type": "String"},
    )()
    assert tool._get_arcpy_type(field) == "TEXT"

    rows = [["Alpha"], ["Alpha"], [None], ["Beta"]]
    assert tool._sample_distinct(["Name"], rows, "Name", 2) == [
        "Alpha",
        "Beta",
    ]

    parameters[1].value = 0
    tool.updateMessages(parameters)
    assert "between 1 and 10000" in parameters[1].error
