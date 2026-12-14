"""Minimal ownership-uncertainty signal for the public Collector runtime."""


class SourceOwnershipUncertain(PermissionError):
    """Raised when the host gate signals uncertain local source ownership."""
