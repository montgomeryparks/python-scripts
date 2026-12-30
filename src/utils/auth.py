from dataclasses import dataclass

import arcpy


@dataclass(frozen=True)
class PortalTokenResult:
    token: str
    status: str
    detail: str


def get_portal_token_status() -> PortalTokenResult:
    """Get the active ArcGIS Pro sign-in token with explicit status."""
    try:
        t = arcpy.GetSigninToken()
    except AttributeError as exc:
        return PortalTokenResult("", "UNAVAILABLE", f"ArcPy sign-in API unavailable: {exc}")
    except (RuntimeError, OSError) as exc:
        return PortalTokenResult("", "ERROR", f"ArcPy sign-in token retrieval failed: {exc}")

    if not isinstance(t, dict):
        return PortalTokenResult("", "NOT_SIGNED_IN", "ArcPy returned no sign-in token")

    token = t.get("token")
    if not isinstance(token, str) or not token:
        return PortalTokenResult("", "NOT_SIGNED_IN", "ArcGIS Pro has no active portal token")

    return PortalTokenResult(token, "SIGNED_IN", "ArcGIS Pro portal token available")


def get_portal_token():
    return get_portal_token_status().token
