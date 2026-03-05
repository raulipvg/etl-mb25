from __future__ import annotations

from ....adapters.sap.client import ExtractResult, extract_mb25_records
from ....core.settings import Settings


def run_extract(settings: Settings) -> ExtractResult:
    return extract_mb25_records(settings)
