from typing import Protocol


class MessageHandler(Protocol):
    def info(self, message: str) -> None: ...

    def warning(self, message: str) -> None: ...

    def error(self, message: str) -> None: ...


class ArcPyMessageHandler:
    def __init__(self, arcpy_module=None):
        if arcpy_module is None:
            import arcpy

            arcpy_module = arcpy
        self._arcpy = arcpy_module

    def info(self, message: str) -> None:
        self._arcpy.AddMessage(message)

    def warning(self, message: str) -> None:
        self._arcpy.AddWarning(message)

    def error(self, message: str) -> None:
        self._arcpy.AddError(message)
