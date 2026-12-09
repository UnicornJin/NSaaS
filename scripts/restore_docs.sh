#!/usr/bin/env bash
# Restore the local-only working docs (ARCHITECTURE.md, PROGRESS.md).
#
# Those files are intentionally untracked (see AGENTS.md §6) so they are never
# published, but they remain in git history. A fresh clone or a new seat can
# recover the newest version that ever existed on any ref with this script:
#
#   make docs
#   bash scripts/restore_docs.sh
#
# Existing files are never overwritten.
set -euo pipefail

cd "$(dirname "$0")/.."

docs=(ARCHITECTURE.md PROGRESS.md)

for file in "${docs[@]}"; do
    if [ -f "$file" ]; then
        printf 'keep    %s (already present)\n' "$file"
        continue
    fi
    if ! git rev-parse --git-dir >/dev/null 2>&1; then
        printf 'error   %s: not a git checkout\n' "$file" >&2
        exit 1
    fi

    # Newest commit, on any ref, that still contains the file. The commit that
    # deleted it from the index does not contain it, so walk history instead of
    # trusting `git log -1`.
    rev=""
    while IFS= read -r commit; do
        if git cat-file -e "${commit}:${file}" 2>/dev/null; then
            rev="$commit"
            break
        fi
    done < <(git rev-list --all -- "$file" 2>/dev/null || true)

    if [ -z "$rev" ]; then
        printf 'missing %s (not in git history; copy it from a seat that has it)\n' "$file" >&2
        continue
    fi

    git show "${rev}:${file}" > "$file"
    printf 'restore %s (from %s)\n' "$file" "${rev:0:10}"
done
