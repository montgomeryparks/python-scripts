import importlib.util
from pathlib import Path

import pandas as pd

toolbox_py = Path("src/toolboxes/BioMon-Tools/ImportDEPData.py")
spec = importlib.util.spec_from_file_location("ImportDEPData", toolbox_py)
import_dep_data_mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(import_dep_data_mod)


def test_missing_seasonal_sheets_are_allowed(tmp_path):
    xlsx_path = tmp_path / "spring_only.xlsx"

    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as writer:
        pd.DataFrame(columns=[
            "STATION",
            "SAMPLE_DATE",
            "AIRTEMP",
            "H2OTEMP_C",
            "PH",
            "DISOXY",
            "%_SAT",
            "CONDUCT",
            "Turbidity",
            "MonitoringTime",
            "COMMENTS",
        ]).to_excel(writer, sheet_name="PhysChem", index=False)
        pd.DataFrame(columns=[
            "STATION",
            "SAMPLE_DATE",
            "INSTR_COVER",
            "EPI_SUBSTR",
            "EMBEDD",
            "CH_ALTER",
            "SED_DEPOSIT",
            "RIFFLE_FREQ",
            "CHAN_FLOW",
            "LB_BANKVEG",
            "RB_BANKVEG",
            "LB_BANKSTAB",
            "RB_BANKSTAB",
            "LB_BUFFER",
            "RB_BUFFER",
            "COMMENTS",
        ]).to_excel(writer, sheet_name="Rhab", index=False)

    errors, _warnings = import_dep_data_mod.validate_excel_schema(str(xlsx_path))

    assert not errors
