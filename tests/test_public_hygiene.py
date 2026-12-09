"""Guard rails for publishing this repository.

The public tree must not contain deployment-specific data: real hostnames,
overlay/private addresses, operator accounts, hardware serials or the identities
of the machines the reference cluster ran on.

Two layers:

* generic patterns that are always wrong in a public repo (CGNAT ranges, absolute
  personal home directories, private keys);
* an optional local denylist (``.public-denylist`` at the repo root, git-ignored)
  holding the exact identifiers of your own deployment. Keep that file on the
  machines that must not leak them; CI without it still enforces the generic rules.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

# Overlay meshes typically use the carrier-grade NAT range; a public repo must
# not embed real addresses from it.
CGNAT = re.compile(r"\b100\.(6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b")
# Absolute personal home directories. A handful of generic names are allowed in
# documentation examples.
HOME = re.compile(r"(?<![\w./-])/(?:Users|home)/([A-Za-z0-9._-]+)")
ALLOWED_HOME = {"dev", "user", "runner", "nsaas", "example", "build"}
# A private key that slipped into the tree.
PRIVATE_KEY = re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----")
# Probe reports and handoff logs are machine-specific by nature. The full
# architecture spec and the milestone/handoff log are local-only working docs:
# they remain in git history but must never be tracked again (AGENTS.md §6).
FORBIDDEN_TRACKED = {
    "docs/cluster_probe.md",
    "docs/cluster_probe_raw.txt",
    "cluster.yaml",
    "ARCHITECTURE.md",
    "PROGRESS.md",
}

TEXT_SUFFIXES = {
    ".md", ".py", ".go", ".sh", ".yaml", ".yml", ".toml", ".txt", ".json",
    ".html", ".css", ".js", ".mod", ".sum", ".cfg", ".ini", ".example",
}


def tracked_files() -> list[str]:
    import subprocess

    out = subprocess.run(
        ["git", "ls-files"], cwd=ROOT, capture_output=True, text=True, check=True
    )
    return [line for line in out.stdout.splitlines() if line.strip()]


# This module documents the patterns it forbids, so it is not scanned itself.
SELF = "tests/test_public_hygiene.py"


def text_files() -> list[Path]:
    paths = []
    for rel in tracked_files():
        if rel == SELF:
            continue
        path = ROOT / rel
        if path.suffix.lower() in TEXT_SUFFIXES or path.name in {"LICENSE", ".gitignore"}:
            paths.append(path)
    return paths


def local_denylist() -> list[str]:
    path = ROOT / ".public-denylist"
    if not path.is_file():
        return []
    return [
        line.strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.startswith("#")
    ]


def test_no_deployment_specific_files_are_tracked() -> None:
    offenders = sorted(FORBIDDEN_TRACKED & set(tracked_files()))
    assert not offenders, f"machine-specific files must stay private: {offenders}"


def test_no_cgnat_addresses() -> None:
    hits = []
    for path in text_files():
        text = path.read_text(encoding="utf-8", errors="ignore")
        for match in CGNAT.finditer(text):
            hits.append(f"{path.relative_to(ROOT)}: {match.group(0)}")
    assert not hits, "overlay (CGNAT) addresses leaked:\n" + "\n".join(hits[:20])


def test_no_personal_home_directories() -> None:
    hits = []
    for path in text_files():
        text = path.read_text(encoding="utf-8", errors="ignore")
        for match in HOME.finditer(text):
            if match.group(1).lower() not in ALLOWED_HOME:
                hits.append(f"{path.relative_to(ROOT)}: {match.group(0)}")
    assert not hits, "absolute personal paths leaked:\n" + "\n".join(hits[:20])


def test_no_private_keys() -> None:
    hits = [str(p.relative_to(ROOT)) for p in text_files() if PRIVATE_KEY.search(p.read_text(errors="ignore"))]
    assert not hits, f"private key material found: {hits}"


def test_local_denylist_does_not_appear() -> None:
    needles = local_denylist()
    if not needles:
        pytest.skip("no .public-denylist on this machine")
    hits = []
    for path in text_files():
        text = path.read_text(encoding="utf-8", errors="ignore")
        lowered = text.lower()
        for needle in needles:
            if needle.lower() in lowered:
                hits.append(f"{path.relative_to(ROOT)}: {needle}")
    assert not hits, "deployment identifiers leaked:\n" + "\n".join(hits[:20])


def test_docs_keep_private_reports_out_of_git() -> None:
    ignore = (ROOT / ".gitignore").read_text(encoding="utf-8")
    assert "docs/private/" in ignore
    assert "docs/cluster_probe_raw.txt" in ignore
    assert "/ARCHITECTURE.md" in ignore
    assert "/PROGRESS.md" in ignore
