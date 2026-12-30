import os
import sys
import types


class _Filter:
    def __init__(self):
        self.type = None
        self.list = None


class _Parameter:
    def __init__(self, **kwargs):
        self.displayName = kwargs.get("displayName")
        self.name = kwargs.get("name")
        self.datatype = kwargs.get("datatype")
        self.parameterType = kwargs.get("parameterType")
        self.direction = kwargs.get("direction")
        self.filter = _Filter()
        self._value = kwargs.get("value")
        self.values = None
        self.multiValue = kwargs.get("multiValue", False)
        self.enabled = True
        self.error = None
        self.altered = False

    @property
    def value(self):
        return self._value

    @value.setter
    def value(self, new_value):
        self._value = new_value

    @property
    def valueAsText(self):
        if self._value is None:
            return None
        return str(self._value)

    def setErrorMessage(self, message):
        self.error = message

    def setWarningMessage(self, message):
        self.warning = message

    def clearMessage(self):
        self.error = None
        if hasattr(self, "warning"):
            del self.warning


def _install_arcpy_stub():
    arcpy = types.ModuleType("arcpy")
    arcpy.Parameter = _Parameter
    arcpy.AddMessage = lambda message: None
    arcpy.AddWarning = lambda message: None
    arcpy.AddError = lambda message: None
    arcpy.GetSigninToken = lambda: None
    arcpy.SetProgressor = lambda *args, **kwargs: None
    arcpy.ResetProgressor = lambda: None
    arcpy.SetProgressorLabel = lambda *args, **kwargs: None
    arcpy.SetProgressorPosition = lambda *args, **kwargs: None
    arcpy.Exists = lambda path: path is not None
    arcpy.GetMessages = lambda severity=0: ""
    arcpy.env = types.SimpleNamespace(
        workspace=None,
        scratchFolder=None,
        overwriteOutput=False,
    )
    arcpy.SpatialReference = lambda wkid: types.SimpleNamespace(wkid=wkid)
    arcpy.management = types.SimpleNamespace()
    arcpy.mp = types.SimpleNamespace(
        ArcGISProject=lambda _name: types.SimpleNamespace(activeMap=None)
    )
    arcpy.ListFields = lambda _layer: []
    arcpy.AddFieldDelimiters = lambda _layer, field: f"[{field}]"
    arcpy.ExecuteError = type("ExecuteError", (Exception,), {})
    arcpy.da = types.SimpleNamespace(
        InsertCursor=lambda *args, **kwargs: None,
        UpdateCursor=lambda *args, **kwargs: None,
        SearchCursor=lambda *args, **kwargs: None,
    )
    sys.modules["arcpy"] = arcpy


def _install_arcgis_stub():
    arcgis = types.ModuleType("arcgis")
    gis = types.ModuleType("arcgis.gis")
    gis.GIS = object
    arcgis.gis = gis
    sys.modules["arcgis"] = arcgis
    sys.modules["arcgis.gis"] = gis


ARCGIS_INTEGRATION = os.environ.get("ARCGIS_INTEGRATION") == "1"


if not ARCGIS_INTEGRATION:
    _install_arcpy_stub()

if not ARCGIS_INTEGRATION:
    _install_arcgis_stub()
