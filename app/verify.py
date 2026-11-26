"""Compatibility alias for :mod:`app.inspection` ("verify" naming)."""

from .inspection import (  # noqa: F401
    InspectionNotFoundError,
    InspectionRun,
    InspectionService,
    Verdict,
)

VerificationService = InspectionService
Verifier = InspectionService
VerifyRun = InspectionRun

__all__ = [
    "InspectionService",
    "VerificationService",
    "Verifier",
    "InspectionRun",
    "VerifyRun",
    "Verdict",
    "InspectionNotFoundError",
]
