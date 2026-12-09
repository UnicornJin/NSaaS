"""Project-declared command templates (``run.cmd`` / ``build_cmd``).

Adapters resolve *value* placeholders (``{SEED}``, ``{param_x}``) and leave the
*path* placeholders (``{WORKSPACE}``, ``{SLOT_DIR}``, ``{ARTIFACT_DIR}``,
``{JOBS}``) for the worker, which knows the real paths on that node.
"""

from __future__ import annotations

import shlex
from typing import Any

# Path/job placeholders are resolved later by the worker; quoting them would
# turn "-j {JOBS}" into "-j '{JOBS}'" and confuse the substitution.
_DEFERRED = ("{JOBS}", "{WORKSPACE}", "{SLOT_DIR}", "{ARTIFACT_DIR}")


def join_cmd(cmd: list[Any]) -> str:
    parts = []
    for item in cmd:
        text = str(item)
        if any(token in text for token in _DEFERRED):
            parts.append(text)
        else:
            parts.append(shlex.quote(text))
    return " ".join(parts)


def render_argv(cmd: list[Any], *, params: dict[str, Any], seed: int) -> list[str]:
    out: list[str] = []
    for part in cmd:
        text = str(part).replace("{SEED}", str(seed))
        for key, value in params.items():
            text = text.replace(f"{{param_{key}}}", str(value))
        out.append(text)
    return out


def render_string(value: str, *, params: dict[str, Any], seed: int) -> str:
    text = value.replace("{SEED}", str(seed))
    for key, item in params.items():
        text = text.replace(f"{{param_{key}}}", str(item))
    return text
