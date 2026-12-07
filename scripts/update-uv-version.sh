#!/bin/bash

# Update Dockerfile uv image tags to the latest published uv release.

# Bash "strict mode", to help catch problems and bugs in the shell script.
# Every bash script you write should include this. See
# http://redsymbol.net/articles/unofficial-bash-strict-mode/ for details.
set -euo pipefail

# Expand non-matching globs to the empty list instead of the glob so that
# packages that don't have one of the affected files can silently skip the
# uv version rewrite rule that doesn't apply.
shopt -s nullglob

# Work from the repository root, regardless of the current directory.
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# Determine the current uv release version.
uv_version=$(echo uv |
  uv pip compile - --quiet --no-header --no-annotate --no-config |
  sed -n 's/^uv==//p')

# Refuse to rewrite files if version resolution returned no valid release.
if [[ ! "$uv_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "Could not determine the latest uv version: $uv_version" >&2
  exit 1
fi

# Replace the version in any Dockerfiles.
for f in Dockerfile* */Dockerfile*; do
  sed -E "s|ghcr\\.io/astral-sh/uv:[0-9]+\\.[0-9]+\\.[0-9]+|ghcr.io/astral-sh/uv:$uv_version|g" "$f" >"${f}.n"
  if ! cmp -s "$f" "${f}.n"; then
    echo "Updating uv container version to $uv_version in $f"
    mv "${f}.n" "$f"
  else
    rm "${f}.n"
  fi
done
