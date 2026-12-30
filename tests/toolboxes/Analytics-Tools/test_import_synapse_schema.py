import pytest

pytestmark = pytest.mark.unit


def test_import_synapse_schema_contract(import_synapse_tool):
    tool = import_synapse_tool.ImportSynapseSchema()

    assert tool.label
    assert tool.canRunInBackground is False
    assert tool.isLicensed() is True

    parameters = tool.getParameterInfo()

    assert [parameter.name for parameter in parameters] == [
        "in_csv",
        "target_gdb",
        "out_name",
        "action",
        "geometry_type",
        "spatial_reference",
        "exclude_names",
        "exclude_prefixes",
        "exclude_suffixes",
    ]
    assert parameters[3].filter.list == ["Overwrite", "Add Fields"]
    assert parameters[4].filter.list == [
        "POINT",
        "MULTIPOINT",
        "POLYLINE",
        "POLYGON",
        "Null",
    ]
    assert parameters[6].multiValue is True
    assert parameters[7].multiValue is True
    assert parameters[8].multiValue is True
