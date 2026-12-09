"""Guards that keep the agent-facing entry points usable and in sync.

`AGENTS.md` and the repo-local skill are the first thing a coding agent reads.
They rot silently if a command, path or skill stops existing, so the checks
below fail loudly instead.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
AGENTS = ROOT / "AGENTS.md"
SKILL_DIR = ROOT / ".opencode" / "skills" / "nsaas"
SKILL = SKILL_DIR / "SKILL.md"
MAKEFILE = ROOT / "Makefile"

# Public docs/steps that AGENTS.md points at; keeping this explicit catches a
# rename that would otherwise leave a dangling instruction.
REFERENCED = [
    "AGENTS.md",
    "README.md",
    "Makefile",
    "docs/multi_seat.md",
    "docs/cluster_probe.example.md",
    ".opencode/skills/nsaas/SKILL.md",
    "scripts/restore_docs.sh",
]

MAKE_TARGET = re.compile(r"^([a-zA-Z0-9_-]+):(?!=)", re.MULTILINE)


def _frontmatter(text: str) -> dict[str, str]:
    if not text.startswith("---\n"):
        return {}
    head = text.split("---\n", 2)[1]
    fields: dict[str, str] = {}
    for line in head.splitlines():
        if ":" in line:
            key, value = line.split(":", 1)
            fields[key.strip()] = value.strip()
    return fields


def test_agents_md_is_the_entry_point() -> None:
    text = AGENTS.read_text(encoding="utf-8")
    assert "Reading order" in text
    assert "Architectural invariants" in text
    assert "Definition of done" in text
    assert ".opencode/skills/nsaas" in text  # points at the skill


def test_referenced_paths_exist() -> None:
    missing = [rel for rel in REFERENCED if not (ROOT / rel).exists()]
    assert not missing, f"AGENTS.md points at missing paths: {missing}"


def test_skill_has_frontmatter_description() -> None:
    text = SKILL.read_text(encoding="utf-8")
    fields = _frontmatter(text)
    assert fields.get("name"), "skill needs a display name"
    assert len(fields.get("description", "")) > 20, "skill needs a discoverable description"
    assert SKILL_DIR.name == "nsaas"


def test_skill_reference_files_exist() -> None:
    skill = SKILL.read_text(encoding="utf-8")
    for rel in re.findall(r"\]\(([^)]+\.md)\)", skill):
        assert (SKILL_DIR / rel).is_file(), f"SKILL.md links a missing file: {rel}"


@pytest.mark.parametrize("compat", [".claude/skills/nsaas", ".agents/skills/nsaas"])
def test_skill_is_available_to_other_agent_harnesses(compat: str) -> None:
    path = ROOT / compat / "SKILL.md"
    assert path.exists(), f"{compat} does not resolve to a SKILL.md"
    assert path.resolve() == SKILL.resolve()


def test_documented_make_targets_exist() -> None:
    declared = set(MAKE_TARGET.findall(MAKEFILE.read_text(encoding="utf-8")))
    mentioned: set[str] = set()
    for path in (AGENTS, SKILL):
        text = path.read_text(encoding="utf-8")
        mentioned.update(re.findall(r"(?m)^\s*make ([a-z][a-z0-9-]*)", text))
        mentioned.update(re.findall(r"`make ([a-z][a-z0-9-]*)`", text))
    missing = sorted(mentioned - declared)
    assert not missing, f"docs mention undefined make targets: {missing}"
