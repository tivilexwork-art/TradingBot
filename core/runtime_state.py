from __future__ import annotations

import json
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any, Dict


class RuntimeStateStore:
    """
    Persist snapshots atomically so the UI can read without partial writes.
    """

    def __init__(self, path: str = "data/runtime_state.json") -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, snapshot: Dict[str, Any]) -> None:
        payload = dict(snapshot)
        with NamedTemporaryFile("w", delete=False, encoding="utf-8", dir=str(self.path.parent)) as tmp:
            json.dump(payload, tmp, ensure_ascii=False, default=str)
            tmp.flush()
            temp_name = tmp.name
        Path(temp_name).replace(self.path)

