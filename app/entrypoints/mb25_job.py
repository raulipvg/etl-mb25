from __future__ import annotations

from ..core.settings import Settings
from ..pipelines.mb25.pipeline import run_pipeline


def run() -> None:
    settings = Settings.from_env()
    run_pipeline(settings)


if __name__ == "__main__":
    run()
