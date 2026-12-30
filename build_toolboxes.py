import sys
from pathlib import Path

try:
    from arcgis_pyt_packager import BuildConfig, build_toolboxes
except ModuleNotFoundError:
    package_src = (
        Path(__file__).resolve().parent
        / "packages"
        / "arcgis_pyt_packager"
        / "src"
    )
    sys.path.insert(0, str(package_src))
    from arcgis_pyt_packager import BuildConfig, build_toolboxes


def build():
    root = Path(__file__).resolve().parent
    build_toolboxes(BuildConfig.for_repository(root))


if __name__ == "__main__":
    build()
