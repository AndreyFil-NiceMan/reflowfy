#!/usr/bin/env bash
# Build the web console (ui/) into reflowfy/ui_dist, where the wheel picks it up as package
# data and the API serves it at /ui (reflowfy/api/ui.py). Run it before `python -m build`:
# a wheel built without it has no /ui. reflowfy/ui_dist is build output (.gitignore).
#
#   ./scripts/build_ui.sh            # npm ci + npm run build, then copy
#   ./scripts/build_ui.sh --no-install   # reuse ui/node_modules
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
UI="$ROOT/ui"
OUT="$ROOT/reflowfy/ui_dist"

if ! command -v npm >/dev/null 2>&1; then
    echo "build_ui: npm not found; the console needs Node 20.19+ or 22.12+ to build" >&2
    exit 1
fi

cd "$UI"
if [[ "${1:-}" != "--no-install" ]]; then
    # Exactly package-lock.json; no install scripts run.
    npm ci --ignore-scripts --no-audit --no-fund
fi
npm run build

rm -rf "$OUT"
cp -r "$UI/dist" "$OUT"
echo "build_ui: $(find "$OUT" -type f | wc -l) files in reflowfy/ui_dist"
