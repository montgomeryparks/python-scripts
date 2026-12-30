import ast
import heapq
from dataclasses import dataclass
from pathlib import Path


class BuildError(RuntimeError):
    pass


@dataclass(frozen=True)
class BuildConfig:
    source_dir: Path
    dist_dir: Path

    @classmethod
    def for_repository(cls, repository_root: Path) -> "BuildConfig":
        return cls(
            source_dir=repository_root / "src",
            dist_dir=repository_root / "dist",
        )


def extract_tool_classes(source_code: str) -> list[str]:
    try:
        tree = ast.parse(source_code)
    except SyntaxError as exc:
        raise BuildError(f"Syntax error in toolbox source: {exc}") from exc

    return [node.name for node in tree.body if isinstance(node, ast.ClassDef)]


def process_code_and_imports(source_code: str) -> tuple[str, set[str], set[str]]:
    try:
        tree = ast.parse(source_code)
    except SyntaxError as exc:
        raise BuildError(f"Syntax error in source: {exc}") from exc

    lines = source_code.splitlines()
    lines_to_remove: set[int] = set()
    extracted_imports: set[str] = set()
    required_utils: set[str] = set()

    for node in tree.body:
        if not isinstance(node, (ast.Import, ast.ImportFrom)):
            continue

        end_lineno = node.end_lineno or node.lineno
        lines_to_remove.update(range(node.lineno - 1, end_lineno))

        is_local = False
        if isinstance(node, ast.ImportFrom):
            if node.level and node.level > 0:
                is_local = True
            elif node.module == "src.utils":
                is_local = True
                required_utils.update(alias.name for alias in node.names)
            elif node.module and node.module.startswith("src.utils."):
                is_local = True
                parts = node.module.split(".")
                if len(parts) >= 3:
                    required_utils.add(parts[2])
        else:
            for alias in node.names:
                if alias.name.startswith("src.utils."):
                    is_local = True
                    parts = alias.name.split(".")
                    if len(parts) >= 3:
                        required_utils.add(parts[2])

        if not is_local:
            end = node.end_lineno or node.lineno
            extracted_imports.add("\n".join(lines[node.lineno - 1 : end]))

    cleaned_lines = [
        line for index, line in enumerate(lines) if index not in lines_to_remove
    ]
    return "\n".join(cleaned_lines).strip(), extracted_imports, required_utils


def _resolve_utilities(
    utils_dir: Path,
    initial_utils: set[str],
    toolbox_imports: set[str],
) -> tuple[list[str], set[str]]:
    resolved_utils: set[str] = set()
    utils_code_blocks: list[str] = []
    utils_queue = sorted(initial_utils)
    heapq.heapify(utils_queue)

    while utils_queue:
        util_name = heapq.heappop(utils_queue)
        if util_name in resolved_utils:
            continue

        resolved_utils.add(util_name)
        util_path = utils_dir / util_name
        util_file = utils_dir / f"{util_name}.py"

        if util_path.is_dir():
            package_files = sorted(
                util_path.glob("*.py"),
                key=lambda path: (
                    0 if path.name == "models.py" else 2 if path.name == "__init__.py" else 1,
                    path.name,
                ),
            )
            for package_file in package_files:
                if package_file.name == "cli.py":
                    continue
                package_code = package_file.read_text(encoding="utf-8")
                cleaned, imports, dependencies = process_code_and_imports(package_code)
                toolbox_imports.update(imports)
                for dependency in sorted(dependencies - resolved_utils):
                    heapq.heappush(utils_queue, dependency)
                utils_code_blocks.append(
                    f"# --- src/utils/{util_name}/{package_file.name} ---\n{cleaned}"
                )
        elif util_file.exists():
            util_code = util_file.read_text(encoding="utf-8")
            cleaned, imports, dependencies = process_code_and_imports(util_code)
            toolbox_imports.update(imports)
            for dependency in sorted(dependencies - resolved_utils):
                heapq.heappush(utils_queue, dependency)
            utils_code_blocks.append(f"# --- src/utils/{util_name}.py ---\n{cleaned}")
        else:
            raise BuildError(
                f"Utility '{util_name}' imported but not found as "
                f"{util_file} or package directory"
            )

    return utils_code_blocks, resolved_utils


def build_toolboxes(config: BuildConfig) -> list[Path]:
    toolboxes_dir = config.source_dir / "toolboxes"
    utils_dir = config.source_dir / "utils"

    if not toolboxes_dir.is_dir():
        raise BuildError(f"Toolboxes directory '{toolboxes_dir}' not found")

    config.dist_dir.mkdir(parents=True, exist_ok=True)
    output_paths: list[Path] = []

    for toolbox_dir in sorted(path for path in toolboxes_dir.iterdir() if path.is_dir()):
        py_files = sorted(toolbox_dir.glob("*.py"), key=lambda path: path.name)
        if not py_files:
            continue

        tool_code_blocks: list[str] = []
        all_tool_classes: list[str] = []
        toolbox_imports = {"import arcpy", "import os", "import sys"}
        required_utils: set[str] = set()

        for py_file in py_files:
            source_code = py_file.read_text(encoding="utf-8")
            all_tool_classes.extend(extract_tool_classes(source_code))
            cleaned, imports, dependencies = process_code_and_imports(source_code)
            tool_code_blocks.append(cleaned)
            toolbox_imports.update(imports)
            required_utils.update(dependencies)

        if not all_tool_classes:
            raise BuildError(f"No toolbox classes found in '{toolbox_dir}'")

        utils_code_blocks, resolved_utils = _resolve_utilities(
            utils_dir,
            required_utils,
            toolbox_imports,
        )

        imports_header = "\n".join(sorted(toolbox_imports))
        combined_utils_code = "\n\n".join(utils_code_blocks)
        combined_tools_code = "\n\n# --- NEXT TOOL ---\n\n".join(tool_code_blocks)
        alias = toolbox_dir.name.lower().replace(" ", "").replace("_", "").replace("-", "")
        classes_list = ", ".join(all_tool_classes)
        toolbox_wrapper = f"""
# --- DYNAMIC TOOLBOX WRAPPER ---
class Toolbox(object):
    def __init__(self):
        self.label = "{toolbox_dir.name}"
        self.alias = "{alias}"
        self.tools = [{classes_list}]
"""
        assembled = (
            f"{imports_header}\n\n"
            f"{combined_utils_code}\n\n"
            f"{combined_tools_code}\n"
            f"{toolbox_wrapper}"
        )
        compile(assembled, f"{toolbox_dir.name}.pyt", "exec")

        output_path = config.dist_dir / f"{toolbox_dir.name}.pyt"
        output_path.write_text(assembled, encoding="utf-8")
        output_paths.append(output_path)
        print(
            f"Successfully built: {output_path} | "
            f"Utilities injected: {sorted(resolved_utils)}"
        )

    return output_paths
