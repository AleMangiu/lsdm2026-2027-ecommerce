#!/usr/bin/env bash
# Downloads the 6 raw files (3 categories x reviews/meta) of Amazon Reviews 2023 (McAuley Lab, UCSD).
# Each file is downloaded to *.part and renamed only when complete; every file is then checked
# with `gzip -t`, and a corrupted/truncated file is deleted and downloaded again.
set -euo pipefail
cd "$(dirname "$0")/.."
BASE="https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw"
mkdir -p data/reviews data/meta

fetch() {  # fetch URL DEST
  local url=$1 dest=$2
  if [ -s "$dest" ]; then
    echo "checking $dest ..."
    if gzip -t "$dest" 2>/dev/null; then echo "  ok"; return; fi
    echo "  CORRUPTED/INCOMPLETE -> downloading again"; rm -f "$dest"
  fi
  curl -fL --retry 5 -C - -o "$dest.part" "$url"
  gzip -t "$dest.part"
  mv "$dest.part" "$dest"
}

for cat in All_Beauty Appliances Amazon_Fashion; do
  fetch "${BASE}/review_categories/${cat}.jsonl.gz" "data/reviews/${cat}.jsonl.gz"
  fetch "${BASE}/meta_categories/meta_${cat}.jsonl.gz" "data/meta/meta_${cat}.jsonl.gz"
done
ls -lh data/reviews data/meta
