import logging

import arcpy
from arcgis.gis import GIS

from src.utils.auth import get_portal_token_status

from .models import BatchValueReplaceConfig

logger = logging.getLogger("batch_value_replace.connection")


def connect_gis(config: BatchValueReplaceConfig) -> GIS:
    portal_url = ""
    try:
        portal_url = arcpy.GetActivePortalURL() or ""
    except (AttributeError, RuntimeError, OSError) as exc:
        logger.debug("Could not retrieve the active ArcGIS portal URL: %s", exc)

    token_result = get_portal_token_status()
    token = token_result.token
    if token_result.status != "SIGNED_IN":
        logger.info(
            "ArcGIS Pro portal token status: %s (%s)",
            token_result.status,
            token_result.detail,
        )

    logger.info(f"Connecting to active portal URL: {portal_url or 'pro'}")
    try:
        if portal_url:
            gis = (
                GIS(url=portal_url, token=token)
                if token
                else GIS(url=portal_url)
            )
        else:
            gis = GIS("pro")
        logger.info(f"Successfully connected to active portal: {gis.url}")
        return gis
    except Exception as e:
        logger.error(f"Failed to connect to active portal '{portal_url}': {e}")
        raise ConnectionError(
            f"Failed to connect to active portal '{portal_url}': {e}"
        ) from e
