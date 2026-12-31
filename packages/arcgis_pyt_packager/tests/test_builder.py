from pathlib import Path

import pytest
from arcgis_pyt_packager import BuildConfig, BuildError, build_toolboxes


def create_repository(tmp_path: Path) -> tuple[Path, BuildConfig]:
    source_dir = tmp_path / "src"
    toolbox_dir = source_dir / "toolboxes" / "Example-Tools"
    utils_dir = source_dir / "utils"
    toolbox_dir.mkdir(parents=True)
    utils_dir.mkdir(parents=True)
    return tmp_path, BuildConfig(
        source_dir=source_dir,
        dist_dir=tmp_path / "dist",
    )


def test_builds_deterministic_standalone_toolbox(tmp_path):
    repository, config = create_repository(tmp_path)
    toolbox_dir = repository / "src" / "toolboxes" / "Example-Tools"
    utils_dir = repository / "src" / "utils"

    (toolbox_dir / "ExampleTool.py").write_text(
        """
import os
from src.utils import helper

class ExampleTool(object):
    def __init__(self):
        self.label = "Example"
""",
        encoding="utf-8",
    )
    (utils_dir / "helper.py").write_text(
        """
def helper_value():
    return "ok"
""",
        encoding="utf-8",
    )

    outputs = build_toolboxes(config)

    assert outputs == [config.dist_dir / "Example-Tools.pyt"]
    assembled = outputs[0].read_text(encoding="utf-8")
    assert "import os" in assembled
    assert "from src.utils" not in assembled
    assert "def helper_value" in assembled
    assert "self.tools = [ExampleTool]" in assembled
    compile(assembled, str(outputs[0]), "exec")


def test_missing_utility_is_a_build_error(tmp_path):
    repository, config = create_repository(tmp_path)
    toolbox_dir = repository / "src" / "toolboxes" / "Example-Tools"
    (toolbox_dir / "ExampleTool.py").write_text(
        """
from src.utils import missing_helper

class ExampleTool(object):
    pass
""",
        encoding="utf-8",
    )

    with pytest.raises(BuildError, match="missing_helper"):
        build_toolboxes(config)


def test_package_utilities_are_emitted_in_deterministic_order(tmp_path):
    repository, config = create_repository(tmp_path)
    toolbox_dir = repository / "src" / "toolboxes" / "Example-Tools"
    utils_dir = repository / "src" / "utils"

    (toolbox_dir / "ExampleTool.py").write_text(
        "from src.utils import zeta, alpha\n\nclass ExampleTool(object):\n    pass\n",
        encoding="utf-8",
    )
    (utils_dir / "zeta.py").write_text(
        "ZETA = 'zeta'\n",
        encoding="utf-8",
    )
    (utils_dir / "alpha.py").write_text(
        "ALPHA = 'alpha'\n",
        encoding="utf-8",
    )

    output = build_toolboxes(config)[0]
    assembled = output.read_text(encoding="utf-8")

    assert assembled.index("src/utils/alpha.py") < assembled.index("src/utils/zeta.py")


def test_package_relative_imports_are_safe_in_standalone_toolbox(tmp_path):
    repository, config = create_repository(tmp_path)
    toolbox_dir = repository / "src" / "toolboxes" / "Example-Tools"
    package_dir = repository / "src" / "utils" / "example_package"
    package_dir.mkdir()

    (toolbox_dir / "ExampleTool.py").write_text(
        "from src.utils.example_package import make_value\n\n"
        "class ExampleTool(object):\n"
        "    def __init__(self):\n"
        "        self.label = 'Example'\n",
        encoding="utf-8",
    )
    (repository / "src" / "utils" / "example_package" / "__init__.py").write_text(
        "from .config import make_value\n",
        encoding="utf-8",
    )
    (package_dir / "models.py").write_text(
        "class PackageValue:\n    pass\n",
        encoding="utf-8",
    )
    (package_dir / "config.py").write_text(
        "from .models import PackageValue\n\ndef make_value():\n    return PackageValue()\n",
        encoding="utf-8",
    )

    output = build_toolboxes(config)[0]
    assembled = output.read_text(encoding="utf-8")

    assert "from .models" not in assembled
    assert "from .config" not in assembled
    compile(assembled, str(output), "exec")
