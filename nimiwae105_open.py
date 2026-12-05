"""D105, measured in the open before any build: what do the birth date, the seedlings, the stand's age and size class and the small
trees of a tree's species tell of the time before its first record?

Size. The size benchmark's hidden records on the fold's held plots, the lines fitted on the benchmark's instances of the fit plots, as
the back-cast of nimiwae103_covariates.py: its lines K2, K3 and K4 (K3 with its four groups) refitted, then K4 with one group added:
    age       the birth date as the model's prior holds it: at the first visible record that has an age prior the median total age is
              exp(af_mu), l0 years of it below breast height. The years since breast height at the hidden visit and at the first
              visible record, their ratio, and the prior's width af_sd. (The coupling of D74 shifts the median a little; not here.)
    seed      the seedlings counted at the hidden visit on the plot's OTHER microplots, of the tree's species and of all (a mean per
              microplot), and how many microplots that is
    seed_own  the same on the tree's own microplot. A benchmark tree stood in that microplot, so the count of its species can hold the
              tree itself as a seedling; a tree first seen at the subplot level mostly stood outside it. Read apart for that reason.
    stand     the stand's age and size classes at the hidden visit, and its age and size class at the first visible record's visit
    small     the other trees under 5 in at the hidden visit: of all species and of the tree's, on its subplot and on the plot's others
              (how many, their mean diameter)
K5: K4 with every group but seed_own. Every line against K4 by the paired plot bootstrap; K4 and K5 also by the years back, by the
hidden diameter and by planted / natural, with the mean signed error.

The bare form of a size path tied to the birth date, one fitted number: the diameter at the hidden visit = the first visible diameter
x (years since breast height then / at the first visible record) ^ p, kept in [1 in, the first visible diameter] (the benchmark tells
that the tree was there, below the limit); p by the least mean absolute log error on the fit plots' instances.

Existence. The benchmark's labelled slots before the first visible record (a hidden record: there; a clean visit before the tree's
real first record: not there), a boosted classifier, the Brier score: E3 (the conditions, the first visible reading, the years back,
the visit, the other trees of the subplot), E4 (and the first visible record's own height and crown, the tree's later rate, the
canopy, the forest type, planted), then E4 with each group, and E5.

  python -I nimiwae105_open.py DATA TRUTH.duckdb [--fold 0] [--json FILE]      DATA: a frame folder (seq.parquet)
  python -I nimiwae105_open.py --selftest"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd
import nimiwae103_covariates as audit
import nimiwae105_frame as stand
from nimiwae import forecast
from nimiwae.benchmarks import size_benchmark
from nimiwae.constants import TREE_KEY
from nimiwae.folds import split_plots

VISIT_KEY, SUBPLOT = TREE_KEY + ['invyr'], TREE_KEY[:5] + ['invyr']
LOAD = audit.LOAD + ['af_mu', 'af_sd', 'l0']
YEARS_BACK, DIAMETERS = [0, 6, 11, 16, 99], [1, 2, 3, 5]
GROUPS = dict(age=['bh_years_hidden', 'bh_years_first', 'bh_ratio', 'age_prior_sd'], seed=['st_seed_same_oth', 'st_seed_all_oth', 'st_micro_oth'], seed_own=['st_seed_same_own', 'st_seed_all_own'],
              stand=['st_age', 'st_stdsz', 'st_fldsz', 'st_age_first', 'st_stdsz_first'], small=[c for c in stand.COLUMNS if c.startswith('st_small_')])
RECORDED = {'K2': 0.183, 'K3': 0.151, 'K4': 0.135}                         # nimiwae103_covariates.py on the same instances (D103, the covariates audited)


def years(later, earlier): return (later - earlier).dt.days / 365.25


def birth_columns(table, rows):
    """table: one row per instance with TREE_KEY, _date (the slot's) and first_date (the first visible record's) -> the group `age`.
    The prior is read where the model reads it: the tree's first visible record that has one (nimiwae/tensors.py)."""
    records = rows.loc[(rows.slot_kind == 'real') & rows.af_mu.notna(), TREE_KEY + ['measdate', 'af_mu', 'af_sd', 'l0']].assign(_at=lambda r: pd.to_datetime(r.measdate))
    firsts = table[TREE_KEY + ['first_date']].drop_duplicates(TREE_KEY)
    visible = records.merge(firsts, on=TREE_KEY)
    visible = visible[visible._at >= visible.first_date].sort_values(TREE_KEY + ['_at']).drop_duplicates(TREE_KEY)
    prior = table[TREE_KEY + ['_date', 'first_date']].merge(visible[TREE_KEY + ['_at', 'af_mu', 'af_sd', 'l0']], on=TREE_KEY, how='left', validate='many_to_one')
    since_breast_height = np.exp(prior.af_mu) - prior.l0                    # at the record the prior is read at
    out = pd.DataFrame(dict(bh_years_hidden=since_breast_height - years(prior._at, prior._date), bh_years_first=since_breast_height - years(prior._at, prior.first_date), age_prior_sd=prior.af_sd))
    out['bh_ratio'] = np.where(out.bh_years_first > 0, out.bh_years_hidden / out.bh_years_first.where(out.bh_years_first > 0), np.nan)
    return out.set_index(table.index)


def link_line(table, p):
    """the bare form -> the predicted log diameter: the first visible diameter x ratio ^ p in [1 in, the first visible diameter]; a tree
    without a prior, or whose prior puts the first visible record before breast height: the first visible diameter (no growth)"""
    ratio = np.clip(np.nan_to_num(table.bh_ratio.to_numpy(float), nan=1.0), 1e-6, 1.0)
    return np.clip(np.log(table.first_dia.to_numpy(float)) + p * np.log(ratio), 0.0, np.log(table.first_dia.to_numpy(float)))


def fit_exponent(table):
    grid = np.round(np.arange(0.05, 3.0001, 0.05), 2)
    errors = [np.abs(link_line(table, p) - np.log(table.dia.to_numpy(float))).mean() for p in grid]
    return float(grid[int(np.argmin(errors))])


def others_at(slots, records):
    """the other measured trees of the subplot at the slot's visit, the tree's own record left out -> n_others_sub, mean_dia_others_sub"""
    real = records.loc[records.dia.notna(), VISIT_KEY + ['dia']]
    totals = real.groupby(SUBPLOT, sort=False).dia.agg(_n='size', _sum='sum').reset_index()
    out = slots[VISIT_KEY].merge(totals, on=SUBPLOT, how='left').merge(real.rename(columns={'dia': '_own'}), on=VISIT_KEY, how='left', validate='one_to_one')
    n = out._n.fillna(0).to_numpy(float) - out._own.notna().to_numpy(float)
    return pd.DataFrame(dict(n_others_sub=n, mean_dia_others_sub=np.where(n > 0, (out._sum.fillna(0).to_numpy(float) - out._own.fillna(0).to_numpy(float)) / np.maximum(n, 1), np.nan)), index=slots.index)


def add_groups(table, rows, records, visits, seedlings):
    """the new groups for a table of instances (TREE_KEY, invyr, _date, first_date)"""
    species = rows.drop_duplicates(TREE_KEY)[TREE_KEY + ['spcd']]
    table = table.merge(species, on=TREE_KEY, how='left', validate='many_to_one')
    table = pd.concat([table, stand.stand_columns(table[VISIT_KEY + ['spcd']], records, visits, seedlings), birth_columns(table, rows)], axis=1)
    first_visit = rows.loc[rows.slot_kind == 'real', TREE_KEY + ['invyr', 'measdate']].assign(first_date=lambda r: pd.to_datetime(r.measdate)).rename(columns={'invyr': '_first_invyr'}).drop(columns='measdate')
    table = table.merge(first_visit, on=TREE_KEY + ['first_date'], how='left', validate='many_to_one')
    at_first = table[TREE_KEY[:5] + ['_first_invyr']].rename(columns={'_first_invyr': 'invyr'}).merge(visits[SUBPLOT + ['st_age', 'st_stdsz']], on=SUBPLOT, how='left', validate='many_to_one')
    table['st_age_first'], table['st_stdsz_first'] = at_first.st_age.to_numpy(float), at_first.st_stdsz.to_numpy(float)
    return table


def existence_table(rows, records):
    """the benchmark's labelled slots before the first visible record: truth 1 at a hidden record, 0 at a clean visit before the tree's
    real first record; with what E3 and E4 read"""
    copy = size_benchmark(rows)
    copy = copy.assign(_date=pd.to_datetime(copy.measdate))
    visible = copy[(copy.slot_kind == 'real') & ~copy.hidden].sort_values(TREE_KEY + ['_date']).groupby(TREE_KEY, sort=False)
    first, second = visible.nth(0).set_index(TREE_KEY), visible.nth(1).set_index(TREE_KEY)
    events = [c for c in rows.columns if c.startswith(('trt_s', 'dst_s'))]
    table = copy.loc[copy.truth_E.notna(), VISIT_KEY + ['plot_key', '_date', 'epa_l3', 'canopy_pct', 'truth_E'] + forecast.CONDITIONS + forecast.VISIT + events].rename(columns={'canopy_pct': 'hidden_canopy'})
    at_first = first.reset_index()[TREE_KEY + ['dia', '_date', 'ht', 'cr', 'cclcd', 'treeclcd', 'fortypcd', 'planted']].rename(
        columns=dict(dia='first_dia', _date='first_date', ht='first_ht', cr='first_cr', cclcd='first_cclcd', treeclcd='first_treeclcd'))
    at_first['planted'] = at_first.planted.fillna(False).astype(float)
    later = ((np.log(second.dia) - np.log(first.dia.reindex(second.index))) / years(second._date, first._date.reindex(second.index))).rename('later_rate').reset_index()
    table = table.merge(at_first, on=TREE_KEY).merge(later, on=TREE_KEY, how='left').reset_index(drop=True)
    table['years_back'] = years(table.first_date, table._date)
    return pd.concat([table, others_at(table, records)], axis=1)


def fit_predict(fit, held, variants, target, classify=False):
    """{name: columns} -> {name: the prediction per held instance} (a boosted regression with the absolute error, or a classifier's probability)"""
    from sklearn.ensemble import HistGradientBoostingRegressor, HistGradientBoostingClassifier
    codes = {v: i for i, v in enumerate(sorted(set(fit.epa_l3.dropna()) | set(held.epa_l3.dropna())))}
    fit, held = (t.assign(l3=t.epa_l3.map(codes)) for t in (fit, held))
    out = {}
    for name, columns in variants.items():
        options = dict(max_iter=300, learning_rate=0.1, categorical_features=[columns.index(c) for c in forecast.CATEGORIES if c in columns], random_state=0)
        model = HistGradientBoostingClassifier(**options) if classify else HistGradientBoostingRegressor(loss='absolute_error', **options)
        model.fit(fit[columns].to_numpy(float), target(fit).to_numpy(float))
        out[name] = model.predict_proba(held[columns].to_numpy(float))[:, 1] if classify else model.predict(held[columns].to_numpy(float))
        print(f'  fitted: {name} ({len(columns)} inputs)', flush=True)
    return out


def by_class(table, error, column, edges):
    """mean |error| and mean signed error by classes of a column"""
    values = table[column].to_numpy(float)
    return {f'[{a}, {b})': dict(n=int(((values >= a) & (values < b)).sum()), loss=float(np.abs(error[(values >= a) & (values < b)]).mean()), signed=float(error[(values >= a) & (values < b)].mean()))
            for a, b in zip(edges[:-1], edges[1:]) if ((values >= a) & (values < b)).any()}


def selftest():
    stamp = lambda text: pd.Timestamp(text)
    key = dict(statecd=1, unitcd=1, countycd=1, plot=1, subp=1)
    # a tree with records in 2010 (hidden), 2015 and 2020; the prior is read at its first VISIBLE record (2015): total age exp(af_mu) = 20, 4 of them below breast height
    rows = pd.DataFrame([dict(tree=1, slot_kind='real', measdate='2010-06-15', af_mu=np.log(99.0), af_sd=0.5, l0=4.0), dict(tree=1, slot_kind='real', measdate='2015-06-15', af_mu=np.log(20.0), af_sd=0.3, l0=4.0),
                         dict(tree=1, slot_kind='real', measdate='2020-06-15', af_mu=np.log(26.0), af_sd=0.2, l0=4.0), dict(tree=2, slot_kind='real', measdate='2015-06-15', af_mu=np.nan, af_sd=np.nan, l0=3.0)]).assign(**key)
    table = pd.DataFrame([dict(tree=1, _date=stamp('2010-06-15'), first_date=stamp('2015-06-15')), dict(tree=1, _date=stamp('2000-06-15'), first_date=stamp('2015-06-15')),
                          dict(tree=2, _date=stamp('2010-06-15'), first_date=stamp('2015-06-15'))]).assign(**key)
    got = birth_columns(table, rows)
    assert np.isclose(got.bh_years_first[0], 16.0) and np.isclose(got.bh_years_hidden[0], 16.0 - 5.0, atol=0.01) and np.isclose(got.bh_ratio[0], 11.0 / 16.0, atol=1e-3) and np.isclose(got.age_prior_sd[0], 0.3)
    assert np.isclose(got.bh_years_hidden[1], 1.0, atol=0.01) and got.iloc[2].isna().all()                # 15 years back: a year past breast height; a tree without a prior: unknown
    # the bare form: an exponent of 0.6 is found again; before breast height the form says 1 in; without a prior: the first visible diameter
    rng = np.random.default_rng(0)
    made = pd.DataFrame(dict(first_dia=rng.uniform(5, 8, 400), bh_ratio=rng.uniform(0.3, 1, 400)))
    made['dia'] = made.first_dia * made.bh_ratio ** 0.6
    assert fit_exponent(made) == 0.6 and np.isclose(link_line(pd.DataFrame(dict(first_dia=[6.0, 6.0], bh_ratio=[-0.2, np.nan])), 0.6), [0.0, np.log(6.0)]).all()
    # the other trees of the subplot at a slot: with and without a record of the tree's own
    records = pd.DataFrame([dict(tree=1, invyr=2010, dia=2.0), dict(tree=2, invyr=2010, dia=6.0), dict(tree=3, invyr=2010, dia=np.nan)]).assign(**key)
    slots = pd.DataFrame([dict(tree=1, invyr=2010), dict(tree=9, invyr=2010), dict(tree=9, invyr=2005)]).assign(**key)
    near = others_at(slots, records)
    assert list(near.n_others_sub) == [1, 2, 0] and np.isclose(near.mean_dia_others_sub[0], 6.0) and np.isclose(near.mean_dia_others_sub[1], 4.0) and np.isnan(near.mean_dia_others_sub[2])
    classes = by_class(pd.DataFrame(dict(x=[1.0, 1.5, 3.0, 9.0])), np.array([0.2, -0.4, 1.0, 5.0]), 'x', [1, 2, 5, 8])
    assert list(classes) == ['[1, 2)', '[2, 5)'] and classes['[1, 2)']['n'] == 2 and np.isclose(classes['[1, 2)']['loss'], 0.3) and np.isclose(classes['[1, 2)']['signed'], -0.1) and np.isclose(classes['[2, 5)']['signed'], 1.0)
    print('selftest: the years since breast height from the prior at the first visible record, the bare form and its exponent, the other trees at a slot, the classes PASS')


def main():
    arguments = sys.argv[1:]
    if '--selftest' in arguments: return selftest()
    import pyarrow.parquet as pq
    option = lambda name, default: arguments[arguments.index(name) + 1] if name in arguments else default
    data, truth, fold = arguments[0], arguments[1], int(option('--fold', 0))
    wanted = [c for c in pq.read_schema(f'{data}/seq.parquet').names if c in set(LOAD) or c.startswith(('trt_s', 'dst_s'))]
    rows = pd.read_parquet(f'{data}/seq.parquet', columns=wanted, filters=[('split', '==', 'train')])
    held_plots, _, fit_plots = split_plots(sorted(rows.plot_key.unique()), fold)
    standing, rng = audit.others(rows), np.random.default_rng(0)
    visits, seedlings = stand.truth_tables(truth)
    records = rows.loc[rows.slot_kind == 'real', VISIT_KEY + ['spcd', 'dia']]
    part = lambda plots: rows[rows.plot_key.isin(set(plots))]
    result = dict(frame=os.path.basename(os.path.normpath(data)), truth=os.path.basename(truth), fold=fold, groups=GROUPS)
    new = [c for name in ('age', 'seed', 'stand', 'small') for c in GROUPS[name]]

    # size
    (fit, old), (held, _) = audit.back_table(part(fit_plots), standing), audit.back_table(part(held_plots), standing)
    fit, held = (add_groups(t, rows, records, visits, seedlings) for t in (fit, held))
    events = [c for c in fit.columns if c.startswith(('trt_s', 'dst_s'))]
    k2 = forecast.CONDITIONS + ['l3', 'first_dia', 'years_back'] + forecast.VISIT + events
    k3 = k2 + old['k3']
    k4 = k3 + [c for name, columns in old.items() if name != 'k3' for c in columns]
    variants = {'K2': k2, 'K3': k3, 'K4': k4, **{f'K4 with {name}': k4 + columns for name, columns in GROUPS.items()}, 'K5: K4 with age, seed, stand, small': k4 + new, 'K5 with seed_own': k4 + new + GROUPS['seed_own']}
    print(f'size: {len(held):,} hidden records of {held[TREE_KEY].drop_duplicates().shape[0]:,} lineages on the held plots, fitted on {len(fit):,}')
    truth_size = np.log(held.dia.to_numpy(float))
    predictions = fit_predict(fit, held, variants, lambda t: np.log(t.dia))
    exponent = fit_exponent(fit[fit.bh_ratio.notna()])
    predictions[f'the bare form: the first reading x (years since breast height, then / at the first reading) ^ {exponent}'] = link_line(held, exponent)
    predictions['no growth (the first reading itself)'] = np.log(held.first_dia.to_numpy(float))
    lines = audit.report({name: np.abs(p - truth_size) for name, p in predictions.items()}, 'K4', held.plot_key.to_numpy(), rng)
    for name, p in predictions.items():
        lines[name].update(signed=float((p - truth_size).mean()), by_years_back=by_class(held, p - truth_size, 'years_back', YEARS_BACK), by_diameter=by_class(held, p - truth_size, 'dia', DIAMETERS),
                           planted=by_class(held, p - truth_size, 'planted', [0, 1, 2]))
    for name in ('K4', 'K5: K4 with age, seed, stand, small'):
        print(f'{name}: by years back ' + ', '.join(f'{k} {v["loss"]:.3f}' for k, v in lines[name]['by_years_back'].items()) + ' | by diameter (mean signed) '
              + ', '.join(f'{k} {v["loss"]:.3f} ({v["signed"]:+.2f})' for k, v in lines[name]['by_diameter'].items()) + ' | natural, planted ' + ', '.join(f'{v["loss"]:.3f}' for v in lines[name]['planted'].values()))
    for name, recorded in RECORDED.items(): print(f'{name} here {lines[name]["loss"]:.4f}, recorded {recorded}')
    result['size'] = dict(n=int(len(held)), lineages=int(held[TREE_KEY].drop_duplicates().shape[0]), fitted_on=int(len(fit)), lines=lines, exponent=exponent,
                          with_prior=float(held.bh_years_hidden.notna().mean()), prior_before_breast_height=float((held.bh_years_hidden < 0).mean()), prior_first_before_breast_height=float((held.bh_years_first <= 0).mean()),
                          known={c: float(held[c].notna().mean()) for c in new + GROUPS['seed_own']})
    print(f'the prior: on {100 * result["size"]["with_prior"]:.1f} % of the hidden records; its median puts {100 * result["size"]["prior_before_breast_height"]:.1f} % of them before breast height (the tree was there)')

    # existence
    fit, held = (add_groups(existence_table(part(plots), records), rows, records, visits, seedlings) for plots in (fit_plots, held_plots))
    e3 = k2 + ['n_others_sub', 'mean_dia_others_sub']
    e4 = e3 + ['first_ht', 'first_cr', 'first_cclcd', 'first_treeclcd', 'hidden_canopy', 'fortypcd', 'planted', 'later_rate']
    variants = {'E3': e3, 'E4': e4, **{f'E4 with {name}': e4 + columns for name, columns in GROUPS.items()}, 'E5: E4 with age, seed, stand, small': e4 + new, 'E5 with seed_own': e4 + new + GROUPS['seed_own']}
    print(f'existence: {len(held):,} labelled slots on the held plots ({100 * held.truth_E.mean():.1f} % there), fitted on {len(fit):,}')
    truth_there = held.truth_E.to_numpy(float)
    predictions = fit_predict(fit, held, variants, lambda t: t.truth_E, classify=True)
    predictions['the base rate'] = np.full(len(held), fit.truth_E.mean())
    lines = audit.report({name: (p - truth_there) ** 2 for name, p in predictions.items()}, 'E4', held.plot_key.to_numpy(), rng)
    back = held.years_back.to_numpy(float)
    for name, p in predictions.items():
        lines[name]['by_years_back'] = {f'[{a}, {b})': dict(n=int(((back >= a) & (back < b)).sum()), there=float(truth_there[(back >= a) & (back < b)].mean()), brier=float(((p - truth_there) ** 2)[(back >= a) & (back < b)].mean()))
                                        for a, b in zip(YEARS_BACK[:-1], YEARS_BACK[1:]) if ((back >= a) & (back < b)).any()}
    for name in ('E4', 'E5: E4 with age, seed, stand, small'):
        print(f'{name}: by years back ' + ', '.join(f'{k} {v["brier"]:.4f} (n {v["n"]:,}, {100 * v["there"]:.0f} % there)' for k, v in lines[name]['by_years_back'].items()))
    result['existence'] = dict(n=int(len(held)), there=float(held.truth_E.mean()), fitted_on=int(len(fit)), lines=lines)
    if '--json' in arguments: json.dump(result, open(option('--json', None), 'w'), indent=1)


if __name__ == '__main__': main()
