#!/usr/bin/env bash
# Crawls every site chunk on this machine, a few chunks at a time.
cd "$(dirname "$0")/../.."
mkdir -p data/crawl logs
P="${P:-5}"
for f in data/crawl_inputs/sites_*.csv; do
    n=$(basename "$f" .csv); n=${n#sites_}
    [ -s "data/crawl/crawl_$n.done" ] && continue
    while [ "$(jobs -rp | wc -l)" -ge "$P" ]; do sleep 5; done
    ( runner/crawl/.venv/bin/python runner/crawl/crawl.py "$f" "data/crawl/crawl_$n.jsonl.gz" --pages 15 --concurrency 100 --pw-pool 4 > "logs/crawl_$n.log" 2>&1
      echo "$(date +%H:%M) exit $?" > "data/crawl/crawl_$n.done"; echo "chunk $n done $(date +%H:%M)" ) &
done
wait
echo all done
