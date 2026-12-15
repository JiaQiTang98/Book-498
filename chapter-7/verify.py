"""Run the case in a fresh ClickHouse session. Requires Python 3.8+ and setup.sh."""
import re
import subprocess
from itertools import permutations
from pathlib import Path
from statistics import median

root = Path(__file__).resolve().parent
source = (root / 'sql/case.sql').read_text(encoding='utf-8')
blocks = dict(re.findall(r'^-- 7\.(\d+)  [^\n]+\n(.*?)(?=^-- 7\.|\Z)', source, re.M | re.S))
if list(blocks) != [str(i) for i in range(2, 18)]:
    raise SystemExit('Expected listings 7.2 to 7.17 in order.')
blocks['order'] = """SELECT log_comment FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query = 1
AND query_start_time_microseconds >= (SELECT since FROM lab_start)
AND log_comment IN ('ch7-mt', 'ch7-small', 'ch7-compact')
ORDER BY query_start_time_microseconds, query_id;"""
blocks['proof'] = (root / 'sql/row_counts.sql').read_text(encoding='utf-8')
script = '\n'.join("SELECT '__step_" + n + "__' FORMAT TSV;\n" + s for n, s in blocks.items())
p = subprocess.run(['docker', 'compose', 'exec', '-T', 'coordinator', 'clickhouse-client',
                    '--multiquery', '-d', 'chapter7'], cwd=root, check=True,
                   input=script, text=True, stdout=subprocess.PIPE)
data = dict(re.findall(r'^__step_(\w+)__\n(.*?)(?=^__step_|\Z)', p.stdout, re.M | re.S))


def rows(k):
    return [line.split('\t') for line in data[str(k)].strip().splitlines()]


def check(ok, msg):
    if not ok:
        raise SystemExit('Check failed: ' + msg)


check(rows(2) == [['MergeTree','5','2','57344','57344','3'],
                  ['Iceberg','5','19','50000','50000','3']], '7.2 history')
check(int(rows(3)[-1][1]) >= 140 and 'ExpressionTransform' in data['4'], '7.3–4 probe')
check(rows(5)[0][1:3] == ['50000','0.295'] and float(rows(5)[1][2]) == .31, '7.5 aggregation')
check([r[1] for r in rows(6)] == ['0.303','10.614'], '7.6 analysis')
check(rows(7)[0][1:] == ['19','2','10','445389'] and rows(7)[-1] == ['15.913'], '7.7 timeline')
check(rows(8) == [['0','6','2','10','0','23'],['1','6','2','3','7','13']], '7.8 cache')
check(rows(9)[0] == ['0','45','45'] and rows(9)[-1] == ['1','1'], '7.9 report equality')
check('Granules: 7/37' in data['10'] and 'ReadFromMergeTree' in data['11'], '7.10–11 local plan')
check(all('ReadFromObjectStorage' in data[n] for n in ['12','13']), '7.12–13 Iceberg plan')
check(rows(14) == [['compact','2','25000','25000','50000'],['small','25','2000','2000','50000']], '7.14 layouts')
tags = {'ch7-mt':('57344','0'),'ch7-small':('50000','25'),'ch7-compact':('50000','2')}
check([x[0] for x in rows('order')] == [t for triplet in permutations(tags) for t in triplet],
      '7.15 order or concurrent timed requests')
check(len(rows(16)) == 3 and {r[0] for r in rows(16)} == set(tags), '7.16 groups')
check(len(rows(17)) == 18 and len({r[1] for r in rows(17)}) == 18, '7.17 ID prefixes')
for tag, runs, ms, lo, hi, fmin, fmax, size in rows(16):
    sample = [r for r in rows(17) if r[0] == tag]
    check(len(sample) == int(runs) == 6, '7.16 rounds for ' + tag)
    check(lo == hi and fmin == fmax and (lo, fmin) == tags[tag], '7.16 files or scans')
    check(median(int(r[2]) for r in sample) == float(ms), '7.16 elapsed time')
    check(all(r[3] == fmin and r[6] == '50000' for r in sample), '7.17 output or files')
    if tag != 'ch7-mt':
        check(all(int(r[5]) > 0 for r in sample), '7.17 warm metadata')
proof = rows('proof')[-3:]
check([r[0] for r in proof] == ['proof-report','proof-short','proof-long'], 'optional plan tags')
check(proof[0][1:] == ['50000','1000','100000','25'], 'optional report')
for _, read, lines, selected, opened in proof[1:]:
    check(int(read)-int(lines)==50000 and int(selected)-int(lines)==100000 and opened=='25',
          'optional plan counts')
print('Verified 10 historical queries, 6 cache pairs, 3 equal reports and 18 timed requests.')
print('run\truns\tmedian_ms\tlo\thi\tmin_files\tmax_files\tbytes_s3')
print(data['16'].strip())
print('Optional row counts:')
print('\n'.join('\t'.join(r) for r in proof))
