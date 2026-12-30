import pytest

pytestmark = pytest.mark.unit


@pytest.mark.parametrize(
    ("module_name", "class_name", "parameter_names"),
    [
        (
            "add_geographic_fields",
            "AddGeographicFields",
            [
                "in_layers",
                "add_park_code",
                "add_park_name",
                "add_loc_code",
                "add_loc_name",
                "add_mgmt_area",
                "add_mgmt_region",
                "add_trail_name",
            ],
        ),
        (
            "batch_calculate_field",
            "BatchCalculateField",
            [
                "in_layers",
                "field_name",
                "expression",
                "expression_type",
                "code_block",
            ],
        ),
        (
            "match_field_aliases",
            "MatchFieldAliases",
            ["in_source", "in_target"],
        ),
        (
            "find_web_maps",
            "FindWebMapsUsingServices",
            ["in_services", "out_excel"],
        ),
        (
            "update_geographic_fields",
            "UpdateGeographicFields",
            [
                "in_layers",
                "target_park_code",
                "target_park_name",
                "target_loc_code",
                "target_loc_name",
                "target_mgmt_area",
                "target_mgmt_region",
                "target_trail_name",
                "def_query",
            ],
        ),
    ],
)
def test_gis_tool_contract(
    gis_tool_modules,
    module_name,
    class_name,
    parameter_names,
):
    module = gis_tool_modules[module_name]
    tool = getattr(module, class_name)()

    assert tool.label
    assert hasattr(tool, "canRunInBackground")
    assert tool.isLicensed() is True

    parameters = tool.getParameterInfo()
    assert [parameter.name for parameter in parameters] == parameter_names


def test_find_web_maps_analyze_matching_map(gis_tool_modules):
    tool = gis_tool_modules["find_web_maps"].FindWebMapsUsingServices()

    class WebMap:
        title = "Test Map"
        id = "item-123"
        owner = "tester"
        homepage = "https://example.test/maps/item-123"
        numViews = 42

        @staticmethod
        def get_data(_include_data):
            return {"url": "https://services.example.test/feature"}

    result = tool._analyze_map(
        WebMap(),
        r"https://services\.example\.test",
        "https://example.test",
    )

    assert result["map_id"] == "item-123"
    assert result["map_owner"] == "tester"
    assert result["item_details_url"].endswith("id=item-123")


def test_find_web_maps_ignores_nonmatching_map(gis_tool_modules):
    tool = gis_tool_modules["find_web_maps"].FindWebMapsUsingServices()

    class WebMap:
        title = "Other Map"
        id = "item-456"

        @staticmethod
        def get_data(_include_data):
            return {"name": "No target URL"}

    assert (
        tool._analyze_map(
            WebMap(),
            r"https://services\.example\.test",
            "https://example.test",
        )
        is None
    )
