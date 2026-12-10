#!/bin/bash
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
cd /app/huey
git apply --verbose "$here/golden.patch"
cp "$here/HANDOFF.md" /app/huey/HANDOFF.md
