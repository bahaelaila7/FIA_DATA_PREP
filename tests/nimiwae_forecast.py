"""D102, the checks before any reading of the forecasting test.
  C1  nothing of a hidden record reaches the model: with the hidden records' own values replaced, every forecast is identical; and the
      check can see a change: with the last VISIBLE record's diameter changed, the forecasts move.
  C2  the reference lines on a made-up frame with known growth: B0 and B1 exact; the instances' own columns as constructed.
  C3  the comparison stops when a run's instances are not those of the reference lines, and reads a run that is.
  python -I tests/nimiwae_forecast.py DATA REPO RUNS [run names]      RUNS: a folder with <run>/f0_age1/model_e<epoch>.pt (the stub runs)"""
import json, os, sys, tempfile; sys.path.insert(0, sys.argv[2])
import numpy as np, pandas as pd, torch
from nimiwae import forecast, records, scoring
from nimiwae.constants import TREE_KEY
from nimiwae.posterior import predictions
data, runs_folder, bad = sys.argv[1], sys.argv[3], 0
visit = TREE_KEY + ['invyr']


def check(label, ok, detail=''):
    global bad
    bad += not ok
    print(('PASS ' if ok else 'FAIL ') + label + (f': {detail}' if detail else ''), flush=True)


# ---- C2: a made-up frame. Tree t grows by 0.1 (t + 1) in a year from 4 in, measured every 5 years; trees 0-2 have 2, 3, 4 records ...
made = []
for t in range(12):
    for v in range(2 + t % 4):
        made.append(dict(statecd=1, unitcd=1, countycd=1, plot=t // 3, subp=1, tree=t, invyr=2000 + 5 * v, plot_key=f'1_1_1_{t // 3}', slot_kind='real', measdate=pd.Timestamp(2000 + 5 * v, 6, 15),
                         dia=4.0 + 0.1 * (t + 1) * 5 * v, ht=30.0, cr=40.0, cclcd=3.0, canopy_pct=60.0, epa_l3='65', spgrpcd=1.0, major_spgrpcd=1.0, stdorgcd=0.0, siteclcd=3.0, physclcd=21.0,
                         slope=5.0, nb_inc_plt=0.02, nb_inc_sub=0.02, nb_n_plt=5.0, nb_n_sub=2.0, tm_anom=0.0, pp_anom=0.0, vp_anom=0.0, trt_s10=0.0, dst_s30=0.0))
made = pd.DataFrame(made)
for hide, least in ((1, 3), (2, 4)):
    table = forecast.instances(forecast.forecast_benchmark(made, hide))
    lines = forecast.reference_lines(table, table, hide)
    counts = made.groupby('tree').size()
    years = 5 * hide * 365.25                                   # the dates are five calendar years apart: leap days make it 5.0007 or 4.9993 years
    expected_b0 = np.log(table.last_dia + 0.1 * (table.tree + 1) * 5 * hide) - np.log(table.last_dia)
    check(f'C2, hide {hide}: the lineages with at least {least} records, the last visible record and the tree\'s own rate as made; B0 and B1 exact',
          sorted(table.tree) == sorted(counts[counts >= least].index) and np.allclose(table.own_inches, 0.1 * (table.tree + 1), rtol=2e-3) and np.allclose(table.visible, counts[table.tree].to_numpy() - hide)
          and np.allclose(table.years_ahead, 5 * hide, atol=0.01) and np.allclose(lines.loss_b0, expected_b0, atol=1e-9) and float(lines.loss_b1.max()) < 2e-3,
          f'{len(table)} forecasts; B0 largest error against the made growth {float((lines.loss_b0 - expected_b0).abs().max()):.1e}; B1 largest loss {float(lines.loss_b1.max()):.1e} (leap days)')

# ---- C3: the comparison
with tempfile.TemporaryDirectory() as out:
    both = pd.concat([forecast.reference_lines(forecast.instances(forecast.forecast_benchmark(made, hide)), forecast.instances(forecast.forecast_benchmark(made, hide)), hide) for hide in (1, 2)])
    both.to_parquet(f'{out}/lines.parquet')
    for run, column in (('same_as_b3', 'loss_b3'), ('same_as_b0', 'loss_b0')):
        os.makedirs(f'{out}/{run}/f0_age1')
        pd.concat([both[forecast.INSTANCE + ['hide']].assign(seed=seed, loss=both[column]) for seed in (0, 1, 2)]).to_parquet(f'{out}/{run}/f0_age1/rows102_e60.parquet')
    result = forecast.compare(out, f'{out}/lines.parquet', ['same_as_b3', 'same_as_b0', 'not_there'], reference='same_as_b3')
    a, b = result['runs']['same_as_b3']['hide_1'], result['runs']['same_as_b0']['hide_1']
    check('C3: a run with the lines\' instances is read: its F is the line it copies, the difference to that line 0, the criteria as they must be',
          list(result['runs']) == ['same_as_b3', 'same_as_b0'] and abs(a['F'] - result['lines_F']['hide_1']['b3']) < 1e-12 and a['against']['b3']['diff'] == 0 and a['as_the_open_reference']
          and abs(b['against']['b0']['diff']) < 1e-12 and not b['carries_the_tree'] and abs(b['against_run']['diff'] - (b['F'] - a['F'])) < 1e-12, f'F {a["F"]:.4f} and {b["F"]:.4f}')
    whole = pd.read_parquet(f'{out}/same_as_b0/f0_age1/rows102_e60.parquet')
    def refused(rows, why):
        rows.to_parquet(f'{out}/same_as_b0/f0_age1/rows102_e60.parquet')
        try: forecast.compare(out, f'{out}/lines.parquet', ['same_as_b0']); return False
        except AssertionError as error: return why in str(error)
    check('C3: a run that lacks an instance of the lines, or a scoring seed of one, stops the comparison',
          refused(whole[whole.tree != whole.tree.iloc[0]], 'not those of the reference lines') and refused(whole.iloc[1:], 'lacks a scoring seed'))
    broken = whole.copy(); broken.loc[broken.index[:2], 'loss'] = np.nan
    broken.to_parquet(f'{out}/same_as_b0/f0_age1/rows102_e60.parquet')
    result = forecast.compare(out, f'{out}/lines.parquet', ['same_as_b3', 'same_as_b0'], reference='same_as_b3')
    check('C3: a run with a forecast that is not a number is reported as not scoreable, and the other run is read',
          list(result['runs']['same_as_b0']) == ['not_scoreable'] and 'hide_1' in result['runs']['same_as_b3'], result['runs']['same_as_b0']['not_scoreable'])

# ---- C1: on real trees, with saved models
rows = pd.read_parquet(f'{data}/seq.parquet', filters=[('split', '==', 'train')]).merge(pd.read_parquet(f'{data}/ht_refs.parquet'), on=visit, how='left')
plots = pd.Series(sorted(rows.plot_key.unique())).sample(60, random_state=0)
held = rows[rows.plot_key.isin(set(plots))]
records.set_record_table(held)
copy = forecast.forecast_benchmark(held)
print(f'{copy[TREE_KEY].drop_duplicates().shape[0]} lineages of 60 plots with a hidden last record; {int(copy.hidden.sum())} hidden records')
other = copy.copy()
at = other.hidden.to_numpy()
other.loc[at, 'dia'] *= 1.7; other.loc[at, 'ht'] = other.loc[at, 'ht'] * 1.4 + 3; other.loc[at, 'cr'] = 95.0 - other.loc[at, 'cr'].fillna(40); other.loc[at, 'cclcd'] = 1.0
other.loc[at, ['dmg1', 'dmg2', 'dmg3']] = 25000.0; other.loc[at, 'actualht'] = other.loc[at, 'ht'] * 0.5; other.loc[at, 'treeclcd'] = 3.0
assert all(not other.loc[at, c].equals(copy.loc[at, c]) for c in forecast.OWN), 'a column of the hidden records was not changed'
moved = copy.copy()
real = moved[(moved.slot_kind == 'real') & ~moved.hidden].sort_values(TREE_KEY + ['measdate']).groupby(TREE_KEY, sort=False).tail(1).index
moved.loc[real, 'dia'] *= 1.2                                  # the last VISIBLE record
for run in sys.argv[4:] or ['d92_cft', 'd98_hir']:
    folder = f'{runs_folder}/{run}/f0_age1'
    name = sorted(f for f in os.listdir(folder) if f.startswith('model_e'))[-1]
    model, _ = scoring.load_model(folder, name)
    def forecasts(frame):
        torch.manual_seed(0)
        with torch.no_grad(): out = predictions(model, frame)[0]
        return out[out.hidden].sort_values(visit).nim_lD.to_numpy()
    first, replaced, shifted = forecasts(copy), forecasts(other), forecasts(moved)
    check(f'C1, {run} ({name}): with every hidden record\'s own values replaced, the forecasts are identical; with the last visible diameter changed they move',
          len(first) == int(at.sum()) and np.array_equal(first, replaced) and float(np.abs(first - shifted).mean()) > 0.05,
          f'{len(first)} forecasts; largest difference {float(np.abs(first - replaced).max()):.1e}; mean move with the visible record changed by 20 %: {float(np.abs(first - shifted).mean()):.3f} in log')
print('D102 CHECKS:', 'the forecasting test hides what it says and its lines are right' if not bad else f'{bad} FAILED')
sys.exit(1 if bad else 0)
