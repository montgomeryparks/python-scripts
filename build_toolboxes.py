from pathlib import Path

from arcgis_pyt_packager import BuildConfig, build_toolboxes


def build():
    root = Path(__file__).resolve().parent
    build_toolboxes(BuildConfig.for_repository(root))


if __name__ == "__main__":
    build()
