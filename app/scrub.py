"""Compatibility alias for :mod:`app.inspection` ("scrub" naming)."""

from .inspection import *  # noqa: F401,F403
from .inspection import (  # noqa: F401
    InspectionNotFoundError,
    InspectionRun,
    InspectionService,
    Verdict,
)

ScrubService = InspectionService
Scrubber = InspectionService
ScrubRun = InspectionRun

__all__ = [
    "InspectionService",
    "ScrubService",
    "Scrubber",
    "InspectionRun",
    "ScrubRun",
    "Verdict",
    "InspectionNotFoundError",
]
