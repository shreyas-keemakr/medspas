"""Split the master list into N balanced crawl chunks, one site never split across chunks.

Usage: python split_sites.py [--chunks 20] [--src ...] [--out ...]
"""

import argparse
import csv
import heapq
import os
import sys
from collections import Counter, defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from sitekeys import site_key  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..'))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument('--chunks', type=int, default=20)
    ap.add_argument('--src', default=os.path.join(ROOT, 'data', 'raw', 'overture_medspas_usa.csv'))
    ap.add_argument('--out', default=os.path.join(ROOT, 'data', 'crawl_inputs'))
    args = ap.parse_args()

    csv.field_size_limit(10**9)
    groups: dict[str, list[tuple[str, str]]] = defaultdict(list)
    modes: Counter = Counter()
    rows_with_site = 0
    skipped = 0
    with open(args.src, newline='', encoding='utf-8') as f:
        for row in csv.DictReader(f):
            website = (row.get('website') or '').strip()
            if not website:
                continue
            rows_with_site += 1
            k = site_key(website)
            if not k:
                skipped += 1
                continue
            key, mode, _ = k
            if mode == 'skip':
                modes['skip'] += 1
                continue
            if key not in groups:
                modes[mode] += 1
            groups[key].append((row['place_id'], website))

    # Weight by pages we will fetch: a full site costs ~15 pages, a single shared page ~1.
    def weight(key: str) -> int:
        return 1 if '/' in key else 15

    bins = [(0, i) for i in range(args.chunks)]
    heapq.heapify(bins)
    assigned: list[list[str]] = [[] for _ in range(args.chunks)]
    for key in sorted(groups, key=weight, reverse=True):
        load, i = heapq.heappop(bins)
        assigned[i].append(key)
        heapq.heappush(bins, (load + weight(key), i))

    os.makedirs(args.out, exist_ok=True)
    for i, keys in enumerate(assigned):
        path = os.path.join(args.out, f'sites_{i:02d}.csv')
        n = 0
        with open(path, 'w', newline='', encoding='utf-8') as f:
            w = csv.writer(f)
            w.writerow(['place_id', 'website'])
            for key in keys:
                for pid, site in groups[key]:
                    w.writerow([pid, site])
                    n += 1
        print(f'{path}: {len(keys)} sites, {n} rows')
    print(f'rows with website {rows_with_site}, unparseable {skipped}, social/aggregator rows skipped {modes["skip"]}')
    print(f'unique sites {len(groups)} (full sites {modes["site"]}, single shared pages {modes["single"]})')


if __name__ == '__main__':
    main()
