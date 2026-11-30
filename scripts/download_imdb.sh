#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p data/raw

BASE_URL="https://datasets.imdbws.com"
FILES="name.basics title.akas title.basics title.crew title.episode title.principals title.ratings"

for name in $FILES; do
  target="data/raw/${name}.tsv.gz"
  if [ -s "$target" ] && gzip -t "$target" 2>/dev/null; then
    echo "already downloaded: $target"
  else
    echo "downloading: $target"
    curl -sSfL -A "ece-bdp-gr02-project" -o "$target" "${BASE_URL}/${name}.tsv.gz"
    gzip -t "$target"
  fi
done

ls -lh data/raw
