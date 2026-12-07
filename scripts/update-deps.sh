#!/bin/bash

# Upgrade and lock dependencies for each workload.
set -euo pipefail
shopt -s nullglob

cd "$(dirname "${BASH_SOURCE[0]}")/.."

for project in */pyproject.toml; do
  directory=$(dirname "$project")
  echo "Updating dependencies in $directory"
  uv lock --upgrade --directory "$directory"
done
