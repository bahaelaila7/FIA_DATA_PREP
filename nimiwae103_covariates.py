"""D103, an audit in the open: which covariates move the forecast and the back-cast, and which of them the forms see?

Forecast (the D102 instances, one visit ahead): the line B3 (a boosted regression on the conditions, the last visible record, the visit
and the tree's two last rates) refitted, then refitted without one group of its inputs, and with one group added that no line and no
form reads so far:
    history   more of the tree's own past: the last interval's length and inches, a third rate back, its height growth, the change of
              its crown ratio, its crown class before, its first diameter, the years it has been seen
    state     the last visible record's tree class, broken top (actual over total height) and damage groups
    standing  where the tree stands among the others at the last visible visit: the basal area of larger trees on its subplot and on
              its plot, the others' basal area and number, its diameter over theirs
    now       the other trees at the hidden visit (nothing of the tree itself): their number, basal area and mean diameter on the
              subplot and the plot, and the neighbours' fates
    site      aspect, forest type, site index, climate normals, soil, planted, the species (not only its group)
B4: all of them. Every refit is read against B3 by the paired plot bootstrap.

Back-cast (the size benchmark's hidden records): the line K3 of nimiwae103_back.py refitted, and with groups added:
    first     the first visible record's own height, crown ratio, crown class, tree class
    same      the other trees of the SAME species on the subplot at the hidden visit (number, mean diameter), and of the plot
    stand     the subplot's and the plot's other trees at the hidden visit as basal area; the canopy cover; the forest type; planted
    later     the tree's own rate after its first visible reading (where it has one)
K4: all of them.

A network on B3's inputs (--only network): is what a form's rate network can make of the same inputs the boosted regression's? A
perceptron of the form's size (two layers of 64) and a larger one (three of 256), fitted on B3's inputs and B3's target with the absolute
error (numbers standardised, a flag for a missing one, the codes one-hot), read against B3.

The tree's history as plain inputs (--only history): a form fits every interval, not the last one alone, and tra feeds a tree's
past through a level and a share. Here every interval of the fit plots is an example: the inputs of the open population (the
conditions, the interval's start, the visit) and the tree's two measured rates before it (missing where it has none), fitted with the
absolute error by the boosted regression and by a perceptron of the form's size, and read on the D102 instances (the last interval of a
lineage with at least three records). Without the two rates: what the population alone gives when fitted that way.

  python -I nimiwae103_covariates.py DATA [--fold 0] [--json FILE] [--only forecast | back | network | history]
  python -I nimiwae103_covariates.py --selftest"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd
from nimiwae import forecast
from nimiwae.benchmarks import size_benchmark
from nimiwae.compare import bootstrap
from nimiwae.constants import TREE_KEY, SOIL_COLUMNS, NEIGHBOUR_FATE_COLUMNS
from nimiwae.folds import split_plots

VISIT_KEY = TREE_KEY + ['invyr']
SUBPLOT, PLOT = TREE_KEY[:5] + ['invyr'], TREE_KEY[:4] + ['invyr']
OTHERS = ['bal_sub', 'ba_others_sub', 'n_others_sub', 'mean_dia_others_sub', 'bal_plt', 'ba_others_plt', 'n_others_plt', 'mean_dia_others_plt',
          'n_same_sub', 'mean_dia_same_sub', 'n_same_plt', 'mean_dia_same_plt']
LOAD = (TREE_KEY + ['invyr', 'plot_key', 'split', 'slot_kind', 'measdate', 'dia', 'ht', 'cr', 'cclcd', 'canopy_pct', 'epa_l3', 'thr_subp', 'thr_in', 'thr_micro', 'rcd0', 'forest_micrcond_prop',
                    'treeclcd', 'actualht', 'dmg1', 'dmg2', 'dmg3', 'tpa', 'sub_ba', 'sub_tpa', 'aspect', 'fortypcd', 'sicond', 'tm_n', 'pp_n', 'vp_n', 'planted', 'spcd']
        + forecast.CONDITIONS + forecast.VISIT + SOIL_COLUMNS + NEIGHBOUR_FATE_COLUMNS)


def others(rows):
    """per measured record: the other trees of its subplot and of its plot at that visit. bal: the basal area (ft2 / acre, 0.005454 dia^2
    tpa) of the larger ones; ba / n / mean_dia: of all the others; same: of those of its species"""
    real = rows.loc[(rows.slot_kind == 'real') & rows.dia.notna(), TREE_KEY + ['invyr', 'dia', 'tpa', 'spcd']].copy()
    real['ba'] = 0.005454 * real.dia ** 2 * real.tpa.fillna(real.tpa.median())
    for level, key in (('sub', SUBPLOT), ('plt', PLOT)):
        real = real.sort_values(key + ['dia'], ascending=[True] * len(key) + [False])
        by = real.groupby(key, sort=False)
        real[f'bal_{level}'] = by.ba.cumsum() - real.ba                                  # of the larger ones (ties: the order of the sort)
        n, total, dia_total = by.dia.transform('size'), by.ba.transform('sum'), by.dia.transform('sum')
        real[f'n_others_{level}'], real[f'ba_others_{level}'] = n - 1, total - real.ba
        real[f'mean_dia_others_{level}'] = np.where(n > 1, (dia_total - real.dia) / (n - 1).clip(lower=1), np.nan)
        same = real.groupby(key + ['spcd'], sort=False).dia
        n_same = same.transform('size')
        real[f'n_same_{level}'] = n_same - 1
        real[f'mean_dia_same_{level}'] = np.where(n_same > 1, (same.transform('sum') - real.dia) / (n_same - 1).clip(lower=1), np.nan)
    return real[VISIT_KEY + OTHERS]


def _own(records):
    """a record's own state beyond the lines': tree class, broken top, damage groups"""
    out = records[VISIT_KEY].copy()
    out['treeclcd'], out['broken'] = records.treeclcd.to_numpy(float), (records.actualht / records.ht).to_numpy(float)
    for name in ('dmg1', 'dmg2', 'dmg3'): out[name + '_group'] = (records[name] // 10000).to_numpy(float)
    return out


def site(first_rows):
    out = first_rows[TREE_KEY].copy()
    out['aspect_cos'], out['aspect_sin'] = np.cos(np.radians(first_rows.aspect.to_numpy(float))), np.sin(np.radians(first_rows.aspect.to_numpy(float)))
    for name in ['fortypcd', 'sicond', 'tm_n', 'pp_n', 'vp_n', 'spcd'] + SOIL_COLUMNS: out[name] = first_rows[name].to_numpy(float)
    out['planted'] = first_rows.planted.fillna(False).to_numpy(float)
    return out


def forecast_table(rows, standing):
    """the D102 instances (hide 1) of `rows` with the lines' inputs and every added group -> table, {group: its columns}"""
    copy = forecast.forecast_benchmark(rows, 1)
    table = forecast.instances(copy)
    records = copy[copy.slot_kind == 'real'].assign(_date=pd.to_datetime(copy.measdate)).sort_values(TREE_KEY + ['_date'])
    visible = records[~records.hidden]
    by_tree = visible.groupby(TREE_KEY, sort=False)
    last, before, earlier, first = (by_tree.nth(i).set_index(TREE_KEY) for i in (-1, -2, -3, 0))
    years = lambda later, sooner: (later._date - sooner._date.reindex(later.index)).dt.days / 365.25
    history = pd.DataFrame(index=last.index)
    history['last_years'] = years(last, before)
    history['own_inches_before'] = ((before.dia - earlier.dia.reindex(before.index)) / years(before, earlier)).reindex(last.index)
    fourth = by_tree.nth(-4).set_index(TREE_KEY)
    history['own_rate_earlier'] = ((np.log(earlier.dia) - np.log(fourth.dia.reindex(earlier.index))) / years(earlier, fourth)).reindex(last.index)
    history['ht_rate'] = (np.log(last.ht) - np.log(before.ht.reindex(last.index))) / history.last_years
    history['cr_change'], history['cclcd_before'] = last.cr - before.cr.reindex(last.index), before.cclcd.reindex(last.index)
    history['first_dia'], history['years_seen'] = first.dia.reindex(last.index), years(last, first)
    groups = dict(history=list(history.columns) + ['own_inches'])                        # the last interval's inches a year are among the instances' columns already
    table = table.merge(history.reset_index(), on=TREE_KEY, validate='one_to_one')
    state = _own(last.reset_index()).drop(columns=['invyr']).add_prefix('last_').rename(columns={'last_' + k: k for k in TREE_KEY})
    groups['state'] = [c for c in state.columns if c not in TREE_KEY]
    table = table.merge(state, on=TREE_KEY, validate='one_to_one')
    then = last.reset_index()[VISIT_KEY + ['sub_ba', 'sub_tpa', 'dia']].merge(standing, on=VISIT_KEY, how='left')
    then['rel_dia_sub'], then['rel_dia_plt'] = then.dia / then.mean_dia_others_sub, then.dia / then.mean_dia_others_plt
    then = then.drop(columns=['invyr', 'dia']).add_prefix('last_').rename(columns={'last_' + k: k for k in TREE_KEY})
    groups['standing'] = [c for c in then.columns if c not in TREE_KEY]
    table = table.merge(then, on=TREE_KEY, validate='one_to_one')
    now_columns = [c for c in OTHERS if not c.startswith('bal_')]                         # nothing that reads the hidden diameter
    now = table[VISIT_KEY].merge(standing[VISIT_KEY + now_columns], on=VISIT_KEY, how='left').merge(copy.loc[copy.hidden, VISIT_KEY + NEIGHBOUR_FATE_COLUMNS], on=VISIT_KEY, how='left')
    now = now.rename(columns={c: 'now_' + c for c in now_columns})
    groups['now'] = ['now_' + c for c in now_columns] + NEIGHBOUR_FATE_COLUMNS
    table = table.merge(now, on=VISIT_KEY, validate='one_to_one')
    where = site(first.reset_index())
    groups['site'] = [c for c in where.columns if c not in TREE_KEY]
    return table.merge(where, on=TREE_KEY, validate='one_to_one'), groups


def back_table(rows, standing):
    """the size benchmark's hidden records on `rows` with K3's inputs and every added group -> table, {group: its columns}"""
    copy = size_benchmark(rows)
    records = copy[copy.slot_kind == 'real'].assign(_date=pd.to_datetime(copy.measdate)).sort_values(TREE_KEY + ['_date'])
    visible = records[~records.hidden].groupby(TREE_KEY, sort=False)
    first, second = visible.nth(0).set_index(TREE_KEY), visible.nth(1).set_index(TREE_KEY)
    events = [c for c in rows.columns if c.startswith(('trt_s', 'dst_s'))]
    table = records[records.hidden][VISIT_KEY + ['plot_key', 'dia', '_date', 'epa_l3', 'canopy_pct'] + forecast.CONDITIONS + forecast.VISIT + events].rename(columns={'canopy_pct': 'hidden_canopy'})
    at_first = first.reset_index()[TREE_KEY + ['dia', '_date', 'ht', 'cr', 'cclcd', 'treeclcd', 'fortypcd', 'planted']].rename(
        columns=dict(dia='first_dia', _date='first_date', ht='first_ht', cr='first_cr', cclcd='first_cclcd', treeclcd='first_treeclcd'))
    at_first['planted'] = at_first.planted.fillna(False).astype(float)
    later = ((np.log(second.dia) - np.log(first.dia.reindex(second.index))) / ((second._date - first._date.reindex(second.index)).dt.days / 365.25)).rename('later_rate').reset_index()
    table = table.merge(at_first, on=TREE_KEY).merge(later, on=TREE_KEY, how='left')
    table['years_back'] = (table.first_date - table._date).dt.days / 365.25
    table = table.merge(standing[VISIT_KEY + [c for c in OTHERS if not c.startswith('bal_')]], on=VISIT_KEY, how='left', validate='one_to_one')
    groups = dict(k3=['n_others_sub', 'mean_dia_others_sub'], first=['first_ht', 'first_cr', 'first_cclcd', 'first_treeclcd'], same=['n_same_sub', 'mean_dia_same_sub', 'n_same_plt', 'mean_dia_same_plt'],
                  stand=['ba_others_sub', 'ba_others_plt', 'n_others_plt', 'mean_dia_others_plt', 'hidden_canopy', 'fortypcd', 'planted'], later=['later_rate'])
    return table, groups


def fit_lines(fit, held, base, variants, target, loss_of, categories=forecast.CATEGORIES):
    """variants: {name: columns} -> {name: loss per held instance}; target(table) -> what is regressed, loss_of(table, prediction) -> the loss"""
    from sklearn.ensemble import HistGradientBoostingRegressor
    raw = 'epa_l3' if 'epa_l3' in fit else 'l3'                             # the back-cast's table keeps the frame's name, the forecast's instances call it l3
    codes = {v: i for i, v in enumerate(sorted(set(fit[raw].dropna()) | set(held[raw].dropna())))}
    fit, held = (t.assign(l3=t[raw].map(codes)) for t in (fit, held))
    out = {}
    for name, columns in variants.items():
        model = HistGradientBoostingRegressor(loss='absolute_error', max_iter=300, learning_rate=0.1, categorical_features=[columns.index(c) for c in categories if c in columns], random_state=0)
        model.fit(fit[columns].to_numpy(float), target(fit).to_numpy(float))
        out[name] = loss_of(held, model.predict(held[columns].to_numpy(float)))
        print(f'  fitted: {name} ({len(columns)} inputs) {out[name].mean():.4f}', flush=True)
    return out


def network_lines(fit, held, columns, target, loss_of, sizes=((64, 64), (256, 256, 256)), epochs=40, seed=0):
    """perceptrons on the columns -> {name: loss per held instance}"""
    import torch
    torch.manual_seed(seed)
    raw = 'epa_l3' if 'epa_l3' in fit else 'l3'
    codes = {v: i for i, v in enumerate(sorted(set(fit[raw].dropna()) | set(held[raw].dropna())))}
    fit, held = (t.assign(l3=t[raw].map(codes)) for t in (fit, held))
    categorical = [c for c in forecast.CATEGORIES if c in columns]
    numbers = [c for c in columns if c not in categorical]
    mean, sd = fit[numbers].mean(), fit[numbers].std().replace(0, 1).fillna(1)
    levels = {c: sorted(set(fit[c].dropna())) for c in categorical}
    def inputs(table):
        x = (table[numbers] - mean) / sd
        parts = [x.fillna(0).to_numpy(np.float32), x.isna().to_numpy(np.float32)] + [(table[c].to_numpy()[:, None] == np.asarray(levels[c])[None]).astype(np.float32) for c in categorical]
        return torch.as_tensor(np.concatenate(parts, 1))
    x, x_held, scale = inputs(fit), inputs(held), float(target(fit).abs().mean())
    y = torch.as_tensor(target(fit).to_numpy(np.float32)) / scale
    out = {}
    for size in sizes:
        layers, width = [], x.shape[1]
        for hidden in size: layers += [torch.nn.Linear(width, hidden), torch.nn.GELU()]; width = hidden
        net = torch.nn.Sequential(*layers, torch.nn.Linear(width, 1))
        optimizer = torch.optim.AdamW(net.parameters(), lr=2e-3, weight_decay=1e-5)
        steps = epochs * (len(x) // 2048 + 1)
        schedule = torch.optim.lr_scheduler.OneCycleLR(optimizer, max_lr=2e-3, total_steps=steps)
        for epoch in range(epochs):
            order = torch.randperm(len(x))
            for first in range(0, len(x), 2048):
                rows = order[first:first + 2048]
                loss = (net(x[rows])[:, 0] - y[rows]).abs().mean()
                optimizer.zero_grad(); loss.backward(); optimizer.step(); schedule.step()
        with torch.no_grad(): prediction = net(x_held)[:, 0].numpy() * scale
        name = f'a perceptron, {len(size)} layers of {size[0]}, on B3\'s inputs'
        out[name] = loss_of(held, prediction)
        print(f'  fitted: {name} ({x.shape[1]} inputs after coding) {out[name].mean():.4f}', flush=True)
    return out


def report(losses, reference, plot_key, rng):
    """every line against `reference` by the paired plot bootstrap -> {name: F, ratio, its 5 / 95 %}"""
    out = {}
    for name, loss in losses.items():
        b = bootstrap(pd.DataFrame(dict(plot_key=plot_key, la=losses[reference], lb=loss)), rng) if name != reference else dict(ratio=0.0, ratio_p05=0.0, ratio_p95=0.0)
        out[name] = dict(loss=float(loss.mean()), against=reference, ratio=b['ratio'], ratio_p05=b['ratio_p05'], ratio_p95=b['ratio_p95'])
        print(f'{name:58s} {loss.mean():.4f}  {100 * b["ratio"]:+5.1f} % ({100 * b["ratio_p05"]:+.1f} to {100 * b["ratio_p95"]:+.1f}) against {reference}')
    return out


def selftest():
    rows = pd.DataFrame(dict(statecd=1, unitcd=1, countycd=1, plot=1, subp=[1, 1, 1, 2], tree=[1, 2, 3, 1], invyr=2000, slot_kind='real', dia=[4.0, 8.0, 6.0, 10.0], tpa=6.0, spcd=[131, 131, 802, 131]))
    got = others(rows).set_index(['subp', 'tree'])
    ba = lambda d: 0.005454 * d ** 2 * 6.0
    assert np.isclose(got.loc[(1, 1), 'bal_sub'], ba(8) + ba(6)) and np.isclose(got.loc[(1, 2), 'bal_sub'], 0) and np.isclose(got.loc[(1, 1), 'bal_plt'], ba(8) + ba(6) + ba(10))
    assert got.loc[(1, 1), 'n_others_sub'] == 2 and np.isclose(got.loc[(1, 1), 'mean_dia_others_sub'], 7.0) and got.loc[(2, 1), 'n_others_sub'] == 0 and np.isnan(got.loc[(2, 1), 'mean_dia_others_sub'])
    assert got.loc[(1, 1), 'n_same_sub'] == 1 and np.isclose(got.loc[(1, 1), 'mean_dia_same_sub'], 8.0) and got.loc[(1, 3), 'n_same_sub'] == 0 and got.loc[(1, 1), 'n_same_plt'] == 2 and np.isclose(got.loc[(1, 1), 'mean_dia_same_plt'], 9.0)
    print('selftest: the other trees of a subplot and a plot visit (the larger ones, all, the same species) PASS')


def main():
    arguments = sys.argv[1:]
    if '--selftest' in arguments: return selftest()
    import pyarrow.parquet as pq
    option = lambda name, default: arguments[arguments.index(name) + 1] if name in arguments else default
    data, fold, only = arguments[0], int(option('--fold', 0)), option('--only', None)
    wanted = [c for c in pq.read_schema(f'{data}/seq.parquet').names if c in set(LOAD) or c.startswith(('trt_s', 'dst_s'))]
    rows = pd.read_parquet(f'{data}/seq.parquet', columns=wanted, filters=[('split', '==', 'train')])
    held_plots, _, fit_plots = split_plots(sorted(rows.plot_key.unique()), fold)
    standing, rng = others(rows), np.random.default_rng(0)
    result = json.load(open(option('--json', None))) if '--json' in arguments and os.path.exists(option('--json', None)) else {}
    part = lambda plots: rows[rows.plot_key.isin(set(plots))]
    if only in (None, 'forecast'):
        (fit, groups), (held, _) = forecast_table(part(fit_plots), standing), forecast_table(part(held_plots), standing)
        base = forecast._features(fit, True)
        drop = dict(height=['last_ht'], crown=['last_cr', 'last_cclcd'], **{'the rate before the last': ['own_rate_before'], 'both of the tree\'s rates': ['own_rate', 'own_rate_before', 'visible'],
                    'the neighbours\' increments': ['nb_inc_plt', 'nb_inc_sub', 'nb_n_plt', 'nb_n_sub'], 'the climate': ['tm_anom', 'pp_anom', 'vp_anom'], 'the events': [c for c in base if c.startswith(('trt_s', 'dst_s'))],
                    'the canopy': ['last_canopy_pct']})
        variants = {'B3': base, **{f'B3 without {name}': [c for c in base if c not in columns] for name, columns in drop.items()}, **{f'B3 with {name}': base + columns for name, columns in groups.items()},
                    'B4: B3 with every group': base + [c for columns in groups.values() for c in columns]}
        target = lambda t: (t.truth - np.log(t.last_dia)) / t.years_ahead
        loss_of = lambda t, prediction: np.abs(np.log(t.last_dia) + np.clip(prediction, 0, None) * t.years_ahead - t.truth).to_numpy()
        print(f'forecast: {len(held):,} instances on the held plots, fitted on {len(fit):,}')
        result['forecast'] = dict(n=int(len(held)), groups=groups, lines=report(fit_lines(fit, held, base, variants, target, loss_of), 'B3', held.plot_key.to_numpy(), rng))
    if only == 'network':
        (fit, groups), (held, _) = forecast_table(part(fit_plots), standing), forecast_table(part(held_plots), standing)
        base = forecast._features(fit, True)
        target = lambda t: (t.truth - np.log(t.last_dia)) / t.years_ahead
        loss_of = lambda t, prediction: np.abs(np.log(t.last_dia) + np.clip(prediction, 0, None) * t.years_ahead - t.truth).to_numpy()
        losses = dict(fit_lines(fit, held, base, {'B3': base}, target, loss_of), **network_lines(fit, held, base, target, loss_of))
        result['network'] = dict(n=int(len(held)), lines=report(losses, 'B3', held.plot_key.to_numpy(), rng))
    if only == 'history':
        import nimiwae103_open as open_form
        table = open_form.intervals(rows).sort_values(TREE_KEY + ['back'], ascending=[True] * len(TREE_KEY) + [False])       # a tree's intervals in the order of time
        table['rate'] = (np.log(table.end_dia) - np.log(table.start_dia)) / table.years
        by_tree = table.groupby(TREE_KEY, sort=False)
        table['rate_before'], table['rate_before_that'], table['intervals_before'] = by_tree.rate.shift(1), by_tree.rate.shift(2), by_tree.cumcount()
        columns = open_form.FEATURES + [c for c in table.columns if c.startswith(('trt_s', 'dst_s'))]
        with_history = columns + ['rate_before', 'rate_before_that', 'intervals_before']
        fit, held = table[table.plot_key.isin(set(fit_plots))], table[table.plot_key.isin(set(held_plots)) & (table.back == 0) & (table.intervals_before >= 1)]
        target = lambda t: t.rate
        loss_of = lambda t, prediction: np.abs(np.log(t.start_dia) + np.clip(prediction, 0, None) * t.years - np.log(t.end_dia)).to_numpy()
        print(f'history: {len(held):,} instances on the held plots (the last interval of a lineage with at least three records), fitted on {len(fit):,} intervals')
        variants = {'every interval, the population alone (boosted)': columns, 'every interval, with the tree\'s two rates before (boosted)': with_history}
        losses = fit_lines(fit, held, columns, variants, target, loss_of)
        losses.update({name.replace('on B3\'s inputs', 'every interval, with the two rates before'): loss for name, loss in network_lines(fit, held, with_history, target, loss_of, sizes=((64, 64),), epochs=12).items()})
        result['history'] = dict(n=int(len(held)), fitted_on=int(len(fit)), lines=report(losses, 'every interval, with the tree\'s two rates before (boosted)', held.plot_key.to_numpy(), rng))
    if only in (None, 'back'):
        (fit, groups), (held, _) = back_table(part(fit_plots), standing), back_table(part(held_plots), standing)
        events = [c for c in fit.columns if c.startswith(('trt_s', 'dst_s'))]
        k2 = forecast.CONDITIONS + ['l3', 'first_dia', 'years_back'] + forecast.VISIT + events
        k3 = k2 + groups['k3']
        variants = {'K2': k2, 'K3': k3, **{f'K3 with {name}': k3 + columns for name, columns in groups.items() if name != 'k3'}, 'K4: K3 with every group': k3 + [c for name, columns in groups.items() if name != 'k3' for c in columns]}
        print(f'back-cast: {len(held):,} hidden records on the held plots, fitted on {len(fit):,}')
        result['back'] = dict(n=int(len(held)), groups=groups, lines=report(fit_lines(fit, held, k3, variants, lambda t: np.log(t.dia), lambda t, prediction: np.abs(prediction - np.log(t.dia)).to_numpy()), 'K3', held.plot_key.to_numpy(), rng))
    if '--json' in arguments: json.dump(result, open(option('--json', None), 'w'), indent=1)


if __name__ == '__main__': main()
