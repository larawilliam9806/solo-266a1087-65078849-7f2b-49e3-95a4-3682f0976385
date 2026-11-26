"""Compatibility alias for :mod:`app.inspection` (action naming)."""

from .inspection import (  # noqa: F401
    InspectionNotFoundError,
    InspectionRun,
    InspectionService,
    Verdict,
)

Inspector = InspectionService

__all__ = [
    "InspectionService",
    "Inspector",
    "InspectionRun",
    "Verdict",
    "InspectionNotFoundError",
]
