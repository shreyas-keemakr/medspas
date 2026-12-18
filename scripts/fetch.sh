#!/usr/bin/env bash
# Downloads every finished result from the `results` release and decrypts it into data/.
# Safe to re-run: it only overwrites with the newest upload.
# Usage: REPO=<owner>/medspa-atlas-runner bash runner/scripts/fetch.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${REPO:?set REPO=owner/name}"
DATA_KEY="$(grep '^DATA_KEY=' .env | cut -d= -f2-)"; export DATA_KEY
mkdir -p data/_enc data/gmaps data/crawl
gh release download results -R "$REPO" -D data/_enc --clobber
for f in data/_enc/*.enc; do
    base="$(basename "${f%.enc}")"
    case "$base" in gmaps_*) dest=data/gmaps ;; *) dest=data/crawl ;; esac
    openssl enc -d -aes-256-cbc -pbkdf2 -pass env:DATA_KEY -in "$f" -out "$dest/$base"
done
ls -la data/gmaps data/crawl
