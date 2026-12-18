"""Build Google Maps search queries per city from the Overture list, split into balanced chunks.

Bigger markets get more keywords and deeper scrolling, since one Maps search stops at ~120 results.
Each line carries an input_id (state|city|keyword) so every result traces back to its query.
"""
import collections
import csv
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / 'data/raw/overture_medspas_usa.csv'
OUT = ROOT / 'data/gmaps_inputs'

BIG = ['med spa', 'medical spa', 'aesthetics clinic', 'botox', 'laser hair removal', 'skin clinic', 'body contouring', 'cosmetic dermatology']
MID = ['med spa', 'medical spa', 'aesthetics clinic', 'botox']
SMALL = ['med spa', 'medical spa']


def main(n_chunks: int = 20) -> None:
    csv.field_size_limit(sys.maxsize)
    cities = collections.Counter()
    with SRC.open(encoding='utf-8') as f:
        for r in csv.DictReader(f):
            city, st = r['city'].strip().title(), r['state_code'].strip().upper()
            if city and st:
                cities[(st, city)] += 1

    # (cost, depth, query line); cost approximates scrolls so chunks finish together
    jobs = []
    for (st, city), n in cities.items():
        words, depth = (BIG, 4) if n >= 10 else (MID, 2) if n >= 3 else (SMALL, 1)
        for w in words:
            jobs.append((depth, f'{w} in {city}, {st} #!#{st}|{city}|{w}'))

    # Arizona leads chunk 00 so it lands first, the rest is balanced greedily by cost
    by_depth = collections.defaultdict(list)
    for depth, line in jobs:
        by_depth[depth].append(line)
    OUT.mkdir(parents=True, exist_ok=True)
    for depth, lines in by_depth.items():
        lines.sort(key=lambda l: (not l.split('#!#')[1].startswith('AZ|'), l.split('#!#')[1]))
        k = max(1, round(n_chunks * len(lines) * depth / sum(len(v) * d for d, v in by_depth.items())))
        size = -(-len(lines) // k)
        for i in range(k):
            part = lines[i * size:(i + 1) * size]
            if part:
                (OUT / f'q_d{depth}_{i:02d}.txt').write_text('\n'.join(part) + '\n')
    for p in sorted(OUT.glob('q_*.txt')):
        print(p.name, sum(1 for _ in p.open()))
    print('cities', len(cities), 'queries', len(jobs))


if __name__ == '__main__':
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 20)
