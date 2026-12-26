#!/usr/bin/env bash
# Downloads and decrypts the results matching a pattern into one folder.
# Usage: ENV_DIR=<folder with .env> REPO=owner/name bash scripts/get.sh 'reread_t1_*' <folder>
set -euo pipefail
: "${REPO:?}" "${ENV_DIR:?}"
DATA_KEY="$(grep '^DATA_KEY=' "$ENV_DIR/.env" | cut -d= -f2-)"; export DATA_KEY
t=$(mktemp -d); trap 'rm -rf "$t"' EXIT
mkdir -p "$2"
gh release download results -R "$REPO" -p "$1" -D "$t"
for f in "$t"/*.enc; do openssl enc -d -aes-256-cbc -pbkdf2 -pass env:DATA_KEY -in "$f" -out "$2/$(basename "${f%.enc}")"; done
