#!/usr/bin/env bash
# Backwards-compatible wrapper: Milestone 4 moved deployment into the CLI so
# `nsaas cluster deploy` can enforce the fast-forward guard and roll workers
# node by node. This script only forwards its arguments.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
exec uv run nsaas cluster deploy "$@"
