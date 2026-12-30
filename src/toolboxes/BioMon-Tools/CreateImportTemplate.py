import os

import arcpy
import pandas as pd
from openpyxl import load_workbook
from openpyxl.comments import Comment
from openpyxl.styles import Alignment, Font, PatternFill

DEP_TEMPLATE_SHEETS: dict[str, tuple[str, ...]] = {
    "Benthics": (
        "STATION",
        "DATE",
        "TAXA",
        "#INDVS",
        "trays",
        "#GRIDS",
    ),
    "Fish": (
        "STATION",
        "SAMPLE_DATE",
        "SPECIES",
        "PASS1",
        "PASS2",
        "ANOMALIES",
        "ANOMALIES_TYPE",
    ),
    "PhysChem": (
        "STATION",
        "SAMPLE_DATE",
        "MON_TYPE",
        "AIRTEMP",
        "H2OTEMP_C",
        "PH",
        "DISOXY",
        "%_SAT",
        "CONDUCT",
        "Turbidity",
        "MonitoringTime",
        "COMMENTS",
    ),
    "Rhab": (
        "STATION",
        "SAMPLE_DATE",
        "MON_TYPE",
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
    ),
}

DEP_REQUIRED_FIELDS = {
    "Benthics": {
        "STATION",
        "DATE",
        "TAXA",
        "#INDVS",
        "trays",
        "#GRIDS",
    },
    "Fish": {
        "STATION",
        "SAMPLE_DATE",
        "SPECIES",
        "PASS1",
        "PASS2",
        "ANOMALIES",
        "ANOMALIES_TYPE",
    },
    "PhysChem": {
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
    },
    "Rhab": {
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
    },
}

DEP_OPTIONAL_SHEETS = {"Benthics", "Fish"}

VISITS_TEMPLATE_FIELDS = (
    "STATION",
    "VISIT_DATE",
    "VISIT_TYPE",
    "SAMPLE_STATUS",
    "SAMPLEABLE",
    "CREW",
    "CREW_COUNT",
    "FISH_LEADER1",
    "FISH_LEADER2",
    "BEN_SAMPLER",
    "BEN_SUBSAMPLER",
    "BEN_TAXONOMIST1",
    "BEN_TAXONOMIST2",
    "FISH_TAXONOMIST1",
    "FISH_TAXONOMIST2",
    "HAB_ASSESSOR",
    "HAB_ASSESSOR2",
    "PC_TIME",
    "PC_DO_SAT",
    "PC_AIRTEMP_F",
    "PC_AIRTEMP_C",
    "PC_DO_CONC",
    "PC_WATERTEMP_C",
    "PC_COND",
    "PC_PH",
    "PC_CONDRAW",
    "PC_TURB",
    "PC_NOTES",
    "PC_AIRTEMP_QUAL",
    "PC_WATERTEMP_QUAL",
    "PC_PH_QUAL",
    "PC_DO_CONC_QUAL",
    "PC_DO_SAT_QUAL",
    "PC_COND_QUAL",
    "PC_TURB_QUAL",
    "SHOCK_TIME",
    "SHOCK_COUNT",
    "BIOMASS_1",
    "BIOMASS_2",
    "BIOMASS_3",
    "BIOMASS_TOTAL_KG",
    "RHAB_INSTREAMCOVER",
    "RHAB_EPISUBSTRATE",
    "RHAB_EMBEDDEDNESS",
    "RHAB_CHANNELALT",
    "RHAB_SEDDEPOSIT",
    "RHAB_RIFFLEFREQ",
    "RHAB_CHANNELFLOWSTATUS",
    "RHAB_VEG_LB",
    "RHAB_VEG_RB",
    "RHAB_STABILITY_LB",
    "RHAB_STABILITY_RB",
    "RHAB_BUFFER_LB",
    "RHAB_BUFFER_RB",
    "RHAB_NOTES",
    "BE_SEVERITY_LB",
    "BE_SEVERITY_RB",
    "BE_EXTENT_LB",
    "BE_EXTENT_RB",
    "BE_AVGHEIGHT_LB",
    "BE_AVGHEIGHT_RB",
    "BFS_SEVERITY",
    "BFS_COBBLE",
    "BFS_GRAVEL",
    "BFS_SAND",
    "BFS_SILTCLAY",
    "WD_INSTREAM_WD",
    "WD_DEWATERED_WD",
    "WD_INSTREAM_RW",
    "WD_DEWATERED_RW",
    "DTM_WETTEDWIDTH_0M",
    "DTM_THALWEGDEPTH_0M",
    "DTM_WETTEDWIDTH_25M",
    "DTM_THALWEGDEPTH_25M",
    "DTM_WETTEDWIDTH_50M",
    "DTM_THALWEGDEPTH_50M",
    "DTM_WETTEDWIDTH_75M",
    "DTM_THALWEGDEPTH_75M",
    "DTM_DEPTH_MAX",
    "DTM_WETTEDWIDTH_MAX",
    "SC_RIFFLE",
    "SC_BEDROCK",
    "SC_BEAVERPOND",
    "SC_RUNGLIDE",
    "SC_BOULDER_LG",
    "SC_CRAYFISHBURROW",
    "SC_SHALLOWPOOL",
    "SC_BOULDER_SM",
    "SC_ORANGEFLOC",
    "SC_DEEPPOOL",
    "SC_COBBLE",
    "SC_FILALGAE",
    "SC_UNDERCUTBANK",
    "SC_GRAVEL",
    "SC_OVERHEADCOVER",
    "SC_SAND",
    "SC_BRAIDED",
    "SC_SILTCLAY",
    "SUHA_INSTREAMCOVER_MBSS",
    "SUHA_RIFFLERUN_QUALITY",
    "SUHA_EPIFAUNAL_MBSS",
    "SUHA_RIFFLERUN_EXTENT",
    "SUHA_VELDEPDIVERSITY",
    "SUHA_EMBEDDEDNESS",
    "SUHA_POOLGLIDEEDDY_QUALITY",
    "SUHA_SHADING",
    "SUHA_POOLGLIDEEDDY_EXTENT",
    "SUHA_NOTES",
    "EP_PLANTS",
    "AV_SUBMERGED",
    "AV_EMERGENT",
    "AV_FLOATING",
    "AV_NNI",
    "AV_NOTES",
    "DATA_ENTERER",
    "DATA_ENTER_DATE",
    "DATA_REVIEWER",
    "DATA_REVIEW_DATE",
    "DATA_NOTES",
)

VISITS_REQUIRED_FIELDS = ("STATION", "VISIT_DATE", "VISIT_TYPE")


def create_import_template(
    template_type: str,
    output_path: str,
) -> str:
    """Create a standardized Biological Monitoring workbook.

    Args:
        template_type: Import tool name to build a template for.
        output_path: Destination .xlsx path.

    Returns:
        The absolute output path.

    Raises:
        ValueError: If template_type is not supported.
    """
    if template_type == "Import DEP Data":
        sheets = DEP_TEMPLATE_SHEETS
        required_fields = DEP_REQUIRED_FIELDS
        optional_sheets = DEP_OPTIONAL_SHEETS
    elif template_type == "Import Visits":
        sheets = {"Visits": tuple(VISITS_TEMPLATE_FIELDS)}
        required_fields = {"Visits": set(VISITS_REQUIRED_FIELDS)}
        optional_sheets = set()
    else:
        raise ValueError(f"Unsupported import tool: {template_type}")

    output_path = os.path.abspath(output_path)
    output_dir = os.path.dirname(output_path)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    if not output_path.lower().endswith(".xlsx"):
        raise ValueError("Output file must use the .xlsx extension.")

    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        for sheet_name, fields in sheets.items():
            pd.DataFrame(columns=list(fields)).to_excel(
                writer,
                sheet_name=sheet_name,
                index=False,
            )

    workbook = load_workbook(output_path)
    required_fill = PatternFill(
        fill_type="solid",
        fgColor="BDD7EE",
    )
    optional_fill = PatternFill(
        fill_type="solid",
        fgColor="E2F0D9",
    )

    for sheet_name in workbook.sheetnames:
        worksheet = workbook[sheet_name]
        worksheet.freeze_panes = "A2"
        worksheet.auto_filter.ref = worksheet.dimensions

        sheet_is_optional = sheet_name in optional_sheets
        for cell in worksheet[1]:
            field_name = str(cell.value)
            is_required = field_name in required_fields.get(sheet_name, set())
            if sheet_is_optional:
                cell.fill = optional_fill
                cell.comment = Comment(
                    "Optional seasonal sheet. Include this sheet only when "
                    "the applicable season data is available.",
                    "BioMon Tools",
                )
            elif is_required:
                cell.fill = required_fill
                cell.comment = Comment(
                    "Required field for the Import tool.",
                    "BioMon Tools",
                )
            else:
                cell.fill = optional_fill
                cell.comment = Comment(
                    "Optional field. Include only if data is available.",
                    "BioMon Tools",
                )
            cell.font = Font(bold=True)
            cell.alignment = Alignment(horizontal="center", vertical="center")

            column_width = max(12, min(32, len(field_name) + 4))
            worksheet.column_dimensions[cell.column_letter].width = column_width

    workbook.save(output_path)
    return output_path


class CreateImportTemplate:
    def __init__(self):
        self.label = "Create Import Template"
        self.description = (
            "Creates a standardized .xlsx template for Import DEP Data "
            "or Import Visits."
        )
        self.canRunInBackground = False

    def getParameterInfo(self):
        import_type = arcpy.Parameter(
            displayName="Import Tool",
            name="import_tool",
            datatype="GPString",
            parameterType="Required",
            direction="Input",
        )
        import_type.filter.type = "ValueList"
        import_type.filter.list = ["Import DEP Data", "Import Visits"]
        import_type.value = "Import DEP Data"

        output_workbook = arcpy.Parameter(
            displayName="Output Excel Workbook",
            name="out_xlsx",
            datatype="DEFile",
            parameterType="Required",
            direction="Output",
        )
        output_workbook.filter.list = ["xlsx"]

        return [import_type, output_workbook]

    def isLicensed(self):
        return True

    def updateParameters(self, parameters):
        return

    def updateMessages(self, parameters):
        return

    def execute(self, parameters, messages):
        template_type = str(parameters[0].valueAsText)
        output_path = str(parameters[1].valueAsText)

        arcpy.SetProgressor(
            "step",
            "Creating standardized import template...",
            0,
            2,
            1,
        )
        arcpy.SetProgressorLabel("Writing workbook sheets and fields...")

        try:
            created_path = create_import_template(template_type, output_path)
            parameters[1].value = created_path
            arcpy.SetProgressorPosition(2)
            arcpy.AddMessage(f"Created import template: {created_path}")
        except (OSError, ValueError, RuntimeError) as exc:
            arcpy.AddError(f"Could not create import template: {exc}")
            raise arcpy.ExecuteError(str(exc)) from exc

    def postExecute(self, parameters):
        return
