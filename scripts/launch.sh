#!/usr/bin/env bash
# One-time setup + start: creates the runner repo, the two releases, the DATA_KEY secret,
# uploads the input chunks and starts both workflows.
# Usage: REPO=<owner>/medspa-atlas-runner VIS=public|private bash runner/scripts/launch.sh
set -euo pipefail
cd "$(dirname "$0")/../.."           # medspa-atlas root
: "${REPO:?set REPO=owner/name}"; VIS="${VIS:-private}"

# Encryption key for results: made once, kept in .env, never printed.
if ! grep -q '^DATA_KEY=' .env; then
    echo "DATA_KEY=$(openssl rand -hex 32)" >> .env
fi
DATA_KEY="$(grep '^DATA_KEY=' .env | cut -d= -f2-)"

if ! gh repo view "$REPO" >/dev/null 2>&1; then
    (cd runner && git init -q && git add -A && git commit -qm 'runner: gmaps and crawl workflows' \
        && gh repo create "$REPO" "--$VIS" --source . --push)
fi
printf '%s' "$DATA_KEY" | gh secret set DATA_KEY -R "$REPO"

gh release view inputs -R "$REPO" >/dev/null 2>&1 || gh release create inputs -R "$REPO" -t inputs -n 'query and site chunks'
gh release view results -R "$REPO" >/dev/null 2>&1 || gh release create results -R "$REPO" -t results -n 'encrypted outputs'
gh release upload inputs -R "$REPO" --clobber data/gmaps_inputs/gq_*.txt data/crawl_inputs/sites_*.csv

gh workflow run gmaps.yml -R "$REPO"
gh workflow run crawl.yml -R "$REPO"
echo "started. watch: gh run list -R $REPO"
