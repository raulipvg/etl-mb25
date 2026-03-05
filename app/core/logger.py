from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def log_event(level: str, event: str, run_id: str, **kwargs: Any) -> None:
    payload: dict[str, Any] = {
        "timestamp": utc_now().isoformat(),
        "level": level,
        "event": event,
        "run_id": run_id,
    }
    payload.update(kwargs)
    print(json.dumps(payload), flush=True)
