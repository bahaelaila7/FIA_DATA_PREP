"""D103 am. 2, measured outside the model: how far back does "the first reading less the tree's growth" reach?

The size benchmark's instances on the fold's held plots (microplot lineages; the records before the first at or above the subplot limit
are hidden). From the first visible reading the diameter is worked back interval by interval: the diameter before is the one the forward
step grows into the diameter after (fixed-point steps),
    D_before + years x rate(D_before, what is known of the interval) x exp(level) = D_after,
with the rate of the open population of nimiwae103_open.py (fitted on the fit plots' intervals; the hidden start's height and crown are
not known) and the level the tree's posterior median from its visible intervals (0 without one), by the Student-t reading fitted there.
What the benchmark tells the model of a hidden record is used: it exists and is below the limit (the back-cast is kept in [1 in, limit)).
Reported: mean |log DIA error| at the hidden records, in all and by years back, for no growth, the population alone and the level.
Open reference lines for the same instances (as D102's for the forecast): a boosted regression of the hidden diameter, fitted on the
benchmark's instances of the fit plots, on  K2: the first visible reading, the years back, the conditions and what is known of the
hidden visit;  K3: K2 and the other trees of the subplot at the hidden visit (how many, their mean diameter; the same below 5 in).

  python -I nimiwae103_back.py DATA OPEN.json [--fold 0] [--json FILE] [--lines-only]      OPEN.json: nimiwae103_open.py's --json (its fitted reading)
      --lines-only: K2 and K3 alone, added to the JSON of an earlier full run
  python -I nimiwae103_back.py --selftest"""
import json, math, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd, torch
import nimiwae103_open as open_form
from nimiwae import forecast
from nimiwae.benchmarks import size_benchmark
from nimiwae.constants import TREE_KEY
from nimiwae.folds import split_plots

STEPS = 6                              # fixed-point steps of one interval
YEARS_BACK = [0, 6, 11, 16, 99]        # as the D91 ruler's size by distance


def step_back(after, years, rate, low=0.1):
    """the diameter that the forward step grows into `after`: rate(diameter) -> in / yr, by fixed-point steps from `after`"""
    before = after
    for _ in range(STEPS): before = np.maximum(after - years * rate(before), low)
    return before


SUBPLOT_VISIT = TREE_KEY[:5] + ['invyr']
NEIGHBOURS = ['nb_trees', 'nb_mean_dia', 'nb_small', 'nb_mean_small']


def neighbour_sizes(rows):
    """per measured record: the other trees of its subplot at that visit (count, mean diameter; the same for those below 5 in)"""
    real = rows.loc[rows.slot_kind == 'real', TREE_KEY + ['invyr', 'dia']].dropna(subset=['dia'])
    small = (real.dia < 5).astype(float)
    real = real.assign(_small=small, _small_dia=small * real.dia)
    totals = real.groupby(SUBPLOT_VISIT).agg(_n=('dia', 'size'), _sum=('dia', 'sum'), _n_small=('_small', 'sum'), _sum_small=('_small_dia', 'sum')).reset_index()
    out = real.merge(totals, on=SUBPLOT_VISIT)
    out['nb_trees'], out['nb_small'] = out._n - 1, out._n_small - out._small
    out['nb_mean_dia'] = np.where(out.nb_trees > 0, (out._sum - out.dia) / out.nb_trees.clip(lower=1), np.nan)
    out['nb_mean_small'] = np.where(out.nb_small > 0, (out._sum_small - out._small_dia) / out.nb_small.clip(lower=1), np.nan)
    return out[TREE_KEY + ['invyr'] + NEIGHBOURS]


def benchmark_instances(rows, neighbours):
    """one row per hidden record of the size benchmark on `rows`: its diameter, the first visible reading, the years between, the
    conditions, what is known of the hidden visit, and the other trees of the subplot at that visit"""
    copy = size_benchmark(rows)
    records = copy[copy.slot_kind == 'real'].assign(_date=pd.to_datetime(copy.measdate)).sort_values(TREE_KEY + ['_date'])
    first = records[~records.hidden].groupby(TREE_KEY, sort=False).first().reset_index()[TREE_KEY + ['dia', '_date']].rename(columns={'dia': 'first_dia', '_date': 'first_date'})
    events = [c for c in rows.columns if c.startswith(('trt_s', 'dst_s'))]
    hidden = records[records.hidden][TREE_KEY + ['invyr', 'plot_key', 'dia', '_date', 'epa_l3'] + forecast.CONDITIONS + forecast.VISIT + events].merge(first, on=TREE_KEY)
    hidden['years_back'] = (hidden.first_date - hidden._date).dt.days / 365.25
    return hidden.merge(neighbours, on=TREE_KEY + ['invyr'], how='left', validate='one_to_one')


def reference_lines(fit, held):
    """K2, K3 on the held instances -> {name: loss per instance}"""
    from sklearn.ensemble import HistGradientBoostingRegressor
    codes = {v: i for i, v in enumerate(sorted(set(fit.epa_l3.dropna()) | set(held.epa_l3.dropna())))}
    fit, held = (t.assign(l3=t.epa_l3.map(codes)) for t in (fit, held))
    events = [c for c in fit.columns if c.startswith(('trt_s', 'dst_s'))]
    base = forecast.CONDITIONS + ['l3', 'first_dia', 'years_back'] + forecast.VISIT + events
    out = {}
    for name, columns in (('K2: the first reading, the years, the conditions, the visit', base), ('K3: K2 and the other trees of the subplot at the hidden visit', base + NEIGHBOURS)):
        model = HistGradientBoostingRegressor(loss='absolute_error', max_iter=300, learning_rate=0.1, categorical_features=[columns.index(c) for c in forecast.CATEGORIES], random_state=0)
        model.fit(fit[columns].to_numpy(float), np.log(fit.dia.to_numpy(float)))
        out[name] = np.abs(model.predict(held[columns].to_numpy(float)) - np.log(held.dia.to_numpy(float)))
    return out


def add_reference_lines(rows, fit_plots, held_plots, result, expected=None):
    """K2 and K3 into result['lines'], printed; expected: the number of instances the back-cast read (they must be the same)"""
    neighbours = neighbour_sizes(rows)
    fit_instances, held_instances = (benchmark_instances(rows[rows.plot_key.isin(set(plots))], neighbours) for plots in (fit_plots, held_plots))
    assert expected is None or len(held_instances) == expected, 'the lines\' instances are not the back-cast\'s'
    for name, loss in reference_lines(fit_instances, held_instances).items():
        by = {f'[{a}, {b})': dict(n=int(((held_instances.years_back >= a) & (held_instances.years_back < b)).sum()), loss=float(loss[((held_instances.years_back >= a) & (held_instances.years_back < b)).to_numpy()].mean()))
              for a, b in zip(YEARS_BACK[:-1], YEARS_BACK[1:])}
        result['lines'][name] = dict(loss=float(loss.mean()), by_years_back=by, fitted_on=int(len(fit_instances)), n=int(len(held_instances)))
        print(f'{name:62s} mean |log DIA error| {loss.mean():.4f} | by years back: ' + ', '.join(f'{k} {v["loss"]:.4f} (n {v["n"]:,})' for k, v in by.items()) + f' | {len(held_instances):,} instances, fitted on {len(fit_instances):,}', flush=True)


def selftest():
    made = pd.DataFrame(dict(statecd=1, unitcd=1, countycd=1, plot=1, subp=1, tree=[1, 2, 3, 1], invyr=[2000, 2000, 2000, 2005], slot_kind='real', dia=[2.0, 4.0, 8.0, 3.0]))
    got = neighbour_sizes(made).set_index(['tree', 'invyr'])
    assert list(got.loc[(1, 2000), NEIGHBOURS]) == [2, 6.0, 1, 4.0] and list(got.loc[(3, 2000), NEIGHBOURS]) == [2, 3.0, 2, 3.0] and got.loc[(1, 2005), 'nb_trees'] == 0 and np.isnan(got.loc[(1, 2005), 'nb_mean_dia'])
    rate = lambda d: 0.05 * np.sqrt(d)
    start, years = np.array([1.2, 3.0, 4.6, 8.0]), np.array([5.0, 6.5, 4.8, 10.0])
    after = start + years * rate(start)
    assert np.abs(step_back(after, years, rate) - start).max() < 1e-4, step_back(after, years, rate) - start      # six steps: the error shrinks by years x the rate's slope each
    two = after + years * rate(after)                    # two intervals back
    assert np.abs(step_back(step_back(two, years, rate), years, rate) - start).max() < 1e-4
    print('selftest: a diameter worked back is the one the forward step grows into the later one; the other trees of a subplot visit PASS')


def main():
    arguments = sys.argv[1:]
    if '--selftest' in arguments: return selftest()
    from sklearn.ensemble import HistGradientBoostingRegressor
    import pyarrow.parquet as pq
    option = lambda name, default: arguments[arguments.index(name) + 1] if name in arguments else default
    data, reading, fold = arguments[0], json.load(open(arguments[1]))['exact']['student'], int(option('--fold', 0))
    keep = set(TREE_KEY + ['invyr', 'plot_key', 'split', 'slot_kind', 'measdate', 'dia', 'ht', 'cr', 'cclcd', 'canopy_pct', 'epa_l3', 'thr_subp', 'thr_in', 'thr_micro', 'rcd0',
                           'forest_micrcond_prop'] + forecast.CONDITIONS + forecast.VISIT)
    wanted = [c for c in pq.read_schema(f'{data}/seq.parquet').names if c in keep or c.startswith(('trt_s', 'dst_s'))]
    rows = pd.read_parquet(f'{data}/seq.parquet', columns=wanted, filters=[('split', '==', 'train')])
    held_plots, _, fit_plots = split_plots(sorted(rows.plot_key.unique()), fold)
    if '--lines-only' in arguments:        # the reference lines alone, added to the JSON of an earlier full run
        result = json.load(open(option('--json', None)))
        add_reference_lines(rows, fit_plots, held_plots, result, sum(v['n'] for v in result['lines']['no growth']['by_years_back'].values()))
        return json.dump(result, open(option('--json', None), 'w'), indent=1)
    table = open_form.intervals(rows)
    table['l3'] = table.l3.map({v: i for i, v in enumerate(sorted(table.l3.dropna().unique()))})
    columns = open_form.FEATURES + [c for c in table.columns if c.startswith(('trt_s', 'dst_s'))]
    is_fit = table.plot_key.isin(set(fit_plots)).to_numpy()
    model = HistGradientBoostingRegressor(loss='absolute_error', max_iter=300, learning_rate=0.1, categorical_features=[columns.index(c) for c in forecast.CATEGORIES], random_state=0)
    model.fit(table.loc[is_fit, columns].to_numpy(float), open_form.SCALES['log'][0](table[is_fit]).to_numpy(float))
    # the benchmark's trees: how many of their records are hidden (all before the first at or above the limit)
    copy = size_benchmark(rows[rows.plot_key.isin(set(held_plots))])
    records = copy[copy.slot_kind == 'real']
    trees = records.groupby(TREE_KEY).agg(n_hidden=('hidden', 'sum'), n_records=('hidden', 'size'), limit=('thr_subp', 'first'), low=('thr_micro', 'first')).reset_index()
    part = table.merge(trees, on=TREE_KEY, how='inner')
    assert (part.groupby(TREE_KEY).back.max() + 2 == part.groupby(TREE_KEY).n_records.first()).all(), 'the intervals are not the benchmark trees\' records'
    part['from_first'] = (part.n_records - 1 - part.back) - part.n_hidden            # 0: the interval that ends at the first visible reading; below: before it; above: visible
    part['tree_id'] = part.groupby(TREE_KEY).ngroup()
    n_trees = int(part.tree_id.max()) + 1
    # the level: the posterior median of the tree's effect from its visible intervals
    seen = part[part.from_first >= 1]
    tensor = lambda values: torch.tensor(np.asarray(values, dtype=float))
    parameters = {name: tensor(value) for name, value in dict(offset=reading['offset'], spread=math.log(reading['spread']), noise=math.log(reading['noise_inches']), departure=math.log(reading['departure']),
                                                              df=math.log(reading['degrees_of_freedom'] - 2)).items()}
    expected = seen.years.to_numpy() * np.exp(model.predict(seen[columns].to_numpy(float)))
    with torch.no_grad():
        weights = open_form.effect_log_weights(parameters, tensor(seen.end_dia - seen.start_dia), tensor(expected), torch.full((len(seen),), float('nan'), dtype=torch.float64), torch.as_tensor(seen.tree_id.to_numpy()), n_trees)
        median = torch.as_tensor(open_form.GRID)[(torch.softmax(weights, 1).cumsum(1) >= 0.5).float().argmax(1)].numpy()
    level = reading['spread'] * median
    level[np.bincount(seen.tree_id.to_numpy(), minlength=n_trees) == 0] = 0.0
    # backward from the first visible reading
    hidden_start = columns.index('start_dia'), [columns.index(c) for c in ('start_ht', 'start_cr', 'start_cclcd')]
    out = []
    for name, own in (('no growth', None), ('the population alone', np.zeros(n_trees)), ('the population and the tree\'s level', level)):
        after, years_back = np.full(n_trees, np.nan), np.zeros(n_trees)
        for k in range(0, int(part.from_first.min()) - 1, -1):
            at = part[part.from_first == k]
            tree = at.tree_id.to_numpy()
            end = at.end_dia.to_numpy() if k == 0 else after[tree]
            features = at[columns].to_numpy(float)
            features[:, hidden_start[1]] = np.nan                      # the hidden record's height and crown are not known
            def rate(diameter, features=features, tree=tree):
                features[:, hidden_start[0]] = diameter
                return np.exp(model.predict(features) + reading['offset'] + own[tree])
            before = end.copy() if own is None else step_back(end, at.years.to_numpy(), rate)
            before = np.clip(before, at.low.to_numpy(), at.limit.to_numpy() - 0.05)       # the benchmark says: it exists, below the limit
            after[tree], years_back[tree] = before, years_back[tree] + at.years.to_numpy()
            out.append(pd.DataFrame(dict(line=name, plot_key=at.plot_key.to_numpy(), years_back=years_back[tree], truth=at.start_dia.to_numpy(), back=before,
                                         loss=np.abs(np.log(before) - np.log(at.start_dia.to_numpy())), signed=np.log(before) - np.log(at.start_dia.to_numpy()),
                                         has_level=np.bincount(seen.tree_id.to_numpy(), minlength=n_trees)[tree] > 0)))
    out = pd.concat(out)
    result = dict(trees=n_trees, trees_with_a_visible_interval=int((np.bincount(seen.tree_id.to_numpy(), minlength=n_trees) > 0).sum()), lines={})
    print(f'{n_trees:,} benchmark trees on the held plots, {result["trees_with_a_visible_interval"]:,} with a visible interval; hidden records: {int((out.line == "no growth").sum()):,}')
    for name, lines in out.groupby('line', sort=False):
        by = {f'[{a}, {b})': dict(n=int(len(x)), loss=float(x.loss.mean()), signed=float(x.signed.mean())) for (a, b), x in ((edges, lines[(lines.years_back >= edges[0]) & (lines.years_back < edges[1])]) for edges in zip(YEARS_BACK[:-1], YEARS_BACK[1:]))}
        result['lines'][name] = dict(loss=float(lines.loss.mean()), signed=float(lines.signed.mean()), by_years_back=by, with_level=float(lines.loss[lines.has_level].mean()), without_level=float(lines.loss[~lines.has_level].mean()))
        print(f'{name:38s} mean |log DIA error| {lines.loss.mean():.4f} (mean signed {lines.signed.mean():+.3f}) | by years back: ' + ', '.join(f'{k} {v["loss"]:.4f} (n {v["n"]:,})' for k, v in by.items())
              + f' | trees with a visible interval {result["lines"][name]["with_level"]:.4f}, without {result["lines"][name]["without_level"]:.4f}', flush=True)
    add_reference_lines(rows, fit_plots, held_plots, result, int((out.line == 'no growth').sum()))
    if '--json' in arguments: json.dump(result, open(option('--json', None), 'w'), indent=1)


if __name__ == '__main__': main()
