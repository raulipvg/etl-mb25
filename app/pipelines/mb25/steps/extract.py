from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from ....adapters.sap.client import iter_mb25_pages
from ....core.settings import Settings


def run_extract_pages(settings: Settings) -> Iterator[list[dict[str, Any]]]:
    return iter_mb25_pages(settings)
