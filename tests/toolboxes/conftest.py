import importlib.util
from pathlib import Path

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
