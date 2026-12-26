#!/usr/bin/env bash
# Encrypts local input files and uploads them to the `inputs` release. Nothing readable leaves this machine.
# Query lists get an .enc ending, site lists keep their name because the crawl workflow asks for it.
# Usage: ENV_DIR=<folder with .env> REPO=owner/name bash scripts/put.sh file...
set -euo pipefail
: "${REPO:?}" "${ENV_DIR:?}"
DATA_KEY="$(grep '^DATA_KEY=' "$ENV_DIR/.env" | cut -d= -f2-)"; export DATA_KEY
t=$(mktemp -d); trap 'rm -rf "$t"' EXIT
for f in "$@"; do
    o=$(basename "$f")
    [[ "$o" == sites_* ]] || o="$o.enc"
    openssl enc -aes-256-cbc -pbkdf2 -salt -pass env:DATA_KEY -in "$f" -out "$t/$o"
done
gh release upload inputs -R "$REPO" --clobber "$t"/*
