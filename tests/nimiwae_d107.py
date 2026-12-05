"""D107: the two-seed comparison (`nimiwae70_cv.py --compare107`) on made-up runs whose answers are known by construction.

Four run folders (base and arm, seed 0 and seed 1), each with the D93 ruler's instance rows and age rows. Every instance of a benchmark
carries the same loss within a run, so every difference is known exactly:
  F1  the numbers: the seed-by-seed differences, the averaged difference, the spread, and the units (the size error as a ratio)
  F2  a gain beyond the spread on the size error                              -> adopt
  F3  the same gain inside the spread (the base's two seeds differ by more)   -> no_gain
  F4  the two seeds disagree in sign                                          -> not shown, no_gain
  F5  a worsening beyond the spread and above the bar                         -> not_adopted
  F6  a worsening beyond the spread and under the bar (E1 +0.001)             -> no harm
  F7  an interval that includes 0 (the difference changes sign across plots)  -> not shown
  F8  a run that is not rescored, or a run named twice                        -> refused

  python -I tests/nimiwae_d107.py REPO"""
import json, os, shutil, sys, tempfile
import numpy as np, pandas as pd

repo = os.path.abspath(sys.argv[1]) if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, repo)
from nimiwae import compare
from nimiwae.constants import TREE_KEY

EPOCH, PLOTS, TREES = 60, 60, 4
BASE = dict(E1=0.045, E2=0.082, E3=0.024, size=0.127, G1=8.0)


def write_run(out, name, losses, tilt=None):
    """a run folder with one loss a benchmark (tilt: per benchmark, an amount added on even plots and taken off odd ones: the mean is kept)"""
    folder = f'{out}/{name}/f0_age1'; os.makedirs(folder)
    keys = pd.DataFrame([dict(statecd=1, unitcd=1, countycd=1, plot=p, subp=1, tree=t, invyr=2010) for p in range(PLOTS) for t in range(TREES)])
    keys['plot_key'] = keys[TREE_KEY[:4]].astype(str).agg('_'.join, axis=1)
    sign = np.where(keys['plot'] % 2 == 0, 1.0, -1.0)
    rows = pd.concat([keys.assign(bench=b, loss=losses[b] + sign * (tilt or {}).get(b, 0.0), seed=s, val=keys['plot'] % 3 == 0, fire=0.0, nbgone=0.0, yrs_back=5.0, yrs_next=5.0)
                      for b in ('E1', 'E2', 'E3', 'size') for s in (0, 1, 2)])
    rows.to_parquet(f'{folder}/rows93_e{EPOCH}.parquet')
    keys[TREE_KEY + ['invyr']].assign(truth=40.0, q50=40.0 + losses['G1']).to_parquet(f'{folder}/g1_e{EPOCH}.parquet')


def case(label, base_1, arm_0, arm_1, tilt=None):
    """base at seed 0 is BASE; the other three as multipliers or shifts of it -> the comparison's result"""
    out = tempfile.mkdtemp(prefix='d107_')
    try:
        made = lambda change: {b: BASE[b] * change.get(b, 1.0) if b in ('size', 'G1') else BASE[b] + change.get(b, 0.0) for b in BASE}
        write_run(out, 'base', BASE); write_run(out, 'base_s1', made(base_1)); write_run(out, 'arm', made(arm_0), tilt); write_run(out, 'arm_s1', made(arm_1), tilt)
        stdout, sys.stdout = sys.stdout, open(os.devnull, 'w')
        try: compare.compare107(out, 'base,base_s1', 'arm,arm_s1', EPOCH, 'd107_test_compare.json')
        finally: sys.stdout.close(); sys.stdout = stdout
        return json.load(open(f'{out}/d107_test_compare.json'))
    finally: shutil.rmtree(out)


near = lambda a, b: abs(a - b) < 1e-9
passed = []


def check(name, ok, said):
    passed.append(bool(ok)); print('PASS' if ok else 'FAIL', name + ':', said, flush=True)


# F1, F2: the arm's size error 10 % under the base's at both seeds; the base's seeds 2 % apart, the arm's 2 % apart
r = case('gain', dict(size=1.02), dict(size=0.90), dict(size=0.918), None)
s = r['readings']['size']
check('F1 the numbers', near(s['seed_0'], -0.10) and near(s['seed_1'], 0.918 / 1.02 - 1) and near(s['averaged'], (0.90 + 0.918) / (1 + 1.02) - 1) and near(s['spread_base'], 0.02)
      and near(s['spread_arm'], 0.02) and near(s['spread'], 0.02) and s['unit'] == 'ratio' and r['readings']['E1']['unit'] == 'Brier' and near(r['readings']['E1']['averaged'], 0.0)
      and r['instances_all_four'] == r['instances_base'] == PLOTS * TREES * 4,
      f"size: seed 0 {s['seed_0']:+.4f}, seed 1 {s['seed_1']:+.4f}, averaged {s['averaged']:+.4f}, spread {s['spread']:.4f}")
check('F2 a gain beyond the spread', s['shown'] and s['better'] and r['gains'] == ['size'] and not r['harm'] and r['verdict'] == 'adopt' and r['adopt'] == 'arm', f"verdict {r['verdict']}, gains {r['gains']}")
# F3: the same arm, the base's two seeds 15 % apart
r = case('inside the spread', dict(size=1.15), dict(size=0.90), dict(size=0.918 * 1.15 / 1.02), None)
s = r['readings']['size']
check('F3 the same gain inside the spread', not s['shown'] and r['verdict'] == 'no_gain' and r['adopt'] == 'base' and near(s['spread'], 0.15), f"averaged {s['averaged']:+.4f}, spread {s['spread']:.4f}, verdict {r['verdict']}")
# F4: better at seed 0, worse at seed 1
r = case('signs disagree', dict(size=1.0), dict(size=0.80), dict(size=1.05), None)
s = r['readings']['size']
check('F4 the seeds disagree in sign', not s['shown'] and s['seed_0'] < 0 < s['seed_1'] and r['verdict'] == 'no_gain', f"seed 0 {s['seed_0']:+.3f}, seed 1 {s['seed_1']:+.3f}, verdict {r['verdict']}")
# F5: E1 worse by 0.004 at both seeds (bar 0.002), the seeds 0.0005 apart
r = case('harm', dict(E1=0.0005), dict(E1=0.004), dict(E1=0.0045), None)
e = r['readings']['E1']
check('F5 a worsening beyond the spread and above the bar', e['shown'] and e['worse'] and e['harm'] and r['harm'] == ['E1'] and r['verdict'] == 'not_adopted' and r['adopt'] == 'base', f"E1 averaged {e['averaged']:+.4f}, spread {e['spread']:.4f}, verdict {r['verdict']}")
# F6: E1 worse by 0.001 at both seeds: shown, under the bar
r = case('under the bar', dict(E1=0.0002), dict(E1=0.001), dict(E1=0.0012), None)
e = r['readings']['E1']
check('F6 a worsening beyond the spread, under the bar', e['shown'] and e['worse'] and not e['harm'] and r['verdict'] == 'no_gain', f"E1 averaged {e['averaged']:+.4f} against the bar {e['bar']}, verdict {r['verdict']}")
# F7: the arm's size error 1 % under on average, by +30 % on even plots and -32 % on odd ones: the plots' interval includes 0
r = case('interval across 0', dict(size=1.001), dict(size=0.99), dict(size=0.99), dict(size=0.127 * 0.31))
s = r['readings']['size']
check('F7 an interval that includes 0', not s['shown'] and s['averaged_p05'] < 0 < s['averaged_p95'] and abs(s['averaged']) > s['spread'] and s['seed_0'] * s['seed_1'] > 0,
      f"averaged {s['averaged']:+.4f} ({s['averaged_p05']:+.4f} to {s['averaged_p95']:+.4f}), spread {s['spread']:.4f}")
# F8: refusals
refused = []
out = tempfile.mkdtemp(prefix='d107_')
try:
    for run in ('base', 'base_s1', 'arm'): write_run(out, run, BASE)
    for bases, arms in (('base,base_s1', 'arm,arm_s1'), ('base,base_s1', 'arm,arm'), ('base', 'arm,arm_s1')):
        try: compare.compare107(out, bases, arms, EPOCH, 'x.json'); refused.append(False)
        except AssertionError: refused.append(True)
finally: shutil.rmtree(out)
check('F8 refusals', all(refused), 'a run not rescored, a run named twice, one base alone')
print(f'D107 CHECKS: {"the two-seed comparison reads as registered" if all(passed) else "FAILED"} ({sum(passed)} of {len(passed)})')
sys.exit(0 if all(passed) else 1)
