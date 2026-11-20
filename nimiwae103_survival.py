"""D103, in the open: does a tree's own measured growth say whether it is still there one visit on? (the instances of E2)

E2 asks, of a tree with at least two visible records, whether it exists at the next visit (a record there) or is gone (a definitive
death or cut there), with everything of the tree hidden from that visit on. In the model that probability comes from the decoder's
state alone (model.py: `end = head[..., 2:5]`): the diameter path, the tree effects and the measured history that the form `trh`
feeds to its rate do not reach it. Every form that carries the tree's growth outside the latent z has a higher E2 than `d92_cft`
(hir, hic, trm, tra, trh: +0.0018 to +0.0087). The suspicion this script tests: a tree's growth says something of its survival, a
form with the growth in z passes it on to the end's probabilities for free, and a form with the growth elsewhere does not.

The same instances are forecast in the open, without a model, by a boosted classification fitted on the fit plots and read on the held
plots with E2's measure, the squared error of P(exists):

    S0  the fit plots' share of trees that are still there (one number)
    S1  the conditions, the last visible record, the visit           (what the line B2 of D102 reads: nothing of the tree's growth)
    S2  S1 with the number of visible records                         (how long the tree has been seen, without its growth)
    S3  S2 with the tree's last measured rate
    S4  S3 with the rate before it                                    (what the line B3 of D102 reads)

each against S1 by the paired plot bootstrap. S3 or S4 below S1 by about what the tree-rate forms lose on E2 says the suspicion holds.

  python -I nimiwae103_survival.py DATA [--fold 0] [--json FILE]
  python -I nimiwae103_survival.py --selftest"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd
from nimiwae import forecast
from nimiwae.compare import bootstrap
from nimiwae.constants import TREE_KEY
from nimiwae.folds import split_plots

LOAD = TREE_KEY + ['invyr', 'plot_key', 'split', 'slot_kind', 'measdate', 'dia', 'ht', 'cr', 'cclcd', 'canopy_pct', 'epa_l3', 'dead_invyr', 'terminal_fate'] + forecast.CONDITIONS + forecast.VISIT
LINES = {'S1: the conditions, the last record, the visit': [], 'S2: S1 with the number of records seen': ['visible'], 'S3: S2 with the tree\'s last rate': ['visible', 'own_rate'],
         'S4: S3 with the rate before it': ['visible', 'own_rate', 'own_rate_before']}


def instances(rows):
    """E2's instances (benchmarks.end_benchmark's rule, without the copies): for a tree, every measured record from its third on (the
    tree is there) and its definitive death or cut where it has at least two records (it is gone) -> one row per instance: truth, the
    last visible record's values, the years since it, the tree's rates before, the conditions, what is known of the visit"""
    rows = rows.assign(_date=pd.to_datetime(rows.measdate)).sort_values(TREE_KEY + ['_date'])
    events = [c for c in rows.columns if c.startswith(('trt_s', 'dst_s'))]
    records = rows[rows.slot_kind == 'real']
    assert not records.duplicated(TREE_KEY + ['_date']).any(), 'two measured records of one tree on one date'
    by_tree = records.groupby(TREE_KEY, sort=False)
    records = records.assign(_rank=by_tree.cumcount(), _n=by_tree.dia.transform('size'))
    own = ['_date', 'dia', 'ht', 'cr', 'cclcd', 'canopy_pct']
    lagged = lambda k: records.groupby(TREE_KEY, sort=False)[own].shift(k).add_suffix(f'_{k}')
    alive = pd.concat([records, lagged(1), lagged(2), lagged(3)], axis=1)
    alive = alive[alive._rank >= 2].assign(truth=1.0, visible=lambda t: t._rank)
    gone = rows[(rows.invyr == rows.dead_invyr) & (rows.terminal_fate != 'censored_moved') & (rows.slot_kind != 'real')]
    tail = lambda k: by_tree.nth(-k).set_index(TREE_KEY)[own].add_suffix(f'_{k}')        # the tree's k-th record from its end
    counts = by_tree.size().rename('_n')
    gone = gone.join(counts, on=TREE_KEY).join(tail(1), on=TREE_KEY).join(tail(2), on=TREE_KEY).join(tail(3), on=TREE_KEY)
    gone = gone[gone._n >= 2].assign(truth=0.0, visible=lambda t: t._n)
    first = by_tree[forecast.CONDITIONS + ['epa_l3']].first().rename(columns={'epa_l3': 'l3'})
    out = pd.concat([alive, gone], ignore_index=True)
    years = lambda later, sooner: (out[later] - out[sooner]).dt.days / 365.25
    table = out[TREE_KEY + ['invyr', 'plot_key', 'truth', 'visible'] + forecast.VISIT + events].copy()
    table['years_ahead'] = years('_date', '_date_1')
    for name in ('dia', 'ht', 'cr', 'cclcd', 'canopy_pct'): table[f'last_{name}'] = out[f'{name}_1']
    table['own_rate'] = (np.log(out.dia_1) - np.log(out.dia_2)) / years('_date_1', '_date_2')
    table['own_rate_before'] = (np.log(out.dia_2) - np.log(out.dia_3)) / years('_date_2', '_date_3')
    table = table.drop(columns=[c for c in forecast.CONDITIONS if c in table]).join(first, on=TREE_KEY)
    assert table.years_ahead.gt(0).all() and table.own_rate.notna().all(), 'an instance needs two visible records before its visit'
    return table.reset_index(drop=True)


def base_columns(table):
    return forecast._features(table, False)


def fit_lines(fit, held, seed=0, iterations=300):
    """-> {line: the squared error of P(exists) at every held instance}"""
    from sklearn.ensemble import HistGradientBoostingClassifier
    codes = {v: i for i, v in enumerate(sorted(set(fit.l3.dropna()) | set(held.l3.dropna())))}
    fit, held = (t.assign(l3=t.l3.map(codes)) for t in (fit, held))
    truth = held.truth.to_numpy(float)
    losses = {'S0: the share of the fit plots': (fit.truth.mean() - truth) ** 2}
    base = base_columns(fit)
    for name, added in LINES.items():
        columns = base + added
        model = HistGradientBoostingClassifier(max_iter=iterations, learning_rate=0.1, categorical_features=[columns.index(c) for c in forecast.CATEGORIES], random_state=seed)
        model.fit(fit[columns].to_numpy(float), fit.truth.to_numpy(int))
        losses[name] = (model.predict_proba(held[columns].to_numpy(float))[:, 1] - truth) ** 2
        print(f'  fitted: {name} ({len(columns)} inputs) {losses[name].mean():.4f}', flush=True)
    return losses


def report(losses, reference, held, rng):
    """every line against `reference` by the paired plot bootstrap, and its error where the tree is there and where it is gone"""
    out, truth = {}, held.truth.to_numpy(float)
    for name, loss in losses.items():
        b = bootstrap(pd.DataFrame(dict(plot_key=held.plot_key.to_numpy(), la=losses[reference], lb=loss)), rng) if name != reference else dict(diff=0.0, diff_p05=0.0, diff_p95=0.0)
        out[name] = dict(brier=float(loss.mean()), there=float(loss[truth == 1].mean()), gone=float(loss[truth == 0].mean()), against=reference, diff=b['diff'], diff_p05=b['diff_p05'], diff_p95=b['diff_p95'])
        print(f'{name:48s} {loss.mean():.4f}  {b["diff"]:+.4f} ({b["diff_p05"]:+.4f} to {b["diff_p95"]:+.4f}) against S1;  there {out[name]["there"]:.4f}  gone {out[name]["gone"]:.4f}')
    return out


def _made_up(n_trees, rng, effect):
    """trees with four visits five years apart; a tree's chance of being gone at a visit falls with its growth rate (by `effect`)"""
    rows = []
    for t in range(n_trees):
        rate, dia, plot = float(np.exp(rng.normal(-3.6, 0.6))), float(rng.uniform(5, 15)), t % 60
        for v in range(4):
            year, common = 2000 + 5 * v, dict(statecd=1, unitcd=1, countycd=1, plot=plot, subp=1, tree=t, plot_key=f'p{plot}')
            gone = v >= 2 and rng.random() < 1 / (1 + np.exp(1.5 + effect * (np.log(rate) + 3.6)))
            rows.append(dict(common, invyr=year, measdate=f'{year}-06-15', slot_kind='gone' if gone else 'real', dia=np.nan if gone else dia, dead_invyr=year if gone else np.nan))
            if gone: break
            dia *= float(np.exp(5 * rate * np.exp(rng.normal(0, 0.1))))
    rows = pd.DataFrame(rows)
    rows['dead_invyr'] = rows.groupby('tree').dead_invyr.transform('max')
    for name, value in dict(ht=50.0, cr=40.0, cclcd=3.0, canopy_pct=80.0, epa_l3='65', terminal_fate='dead', split='train', **{c: 1.0 for c in forecast.CONDITIONS + forecast.VISIT}).items(): rows[name] = value
    return rows


def selftest():
    rows = pd.DataFrame(dict(statecd=1, unitcd=1, countycd=1, plot=1, subp=1, tree=[1, 1, 1, 1, 2, 2, 2, 3, 3, 4, 4, 4], plot_key='p',
                             invyr=[2000, 2005, 2010, 2015, 2000, 2005, 2010, 2000, 2005, 2000, 2005, 2010],
                             measdate=['2000-06-15', '2005-06-15', '2010-06-15', '2015-06-15', '2000-06-15', '2005-06-15', '2010-06-15', '2000-06-15', '2005-06-15', '2000-06-15', '2005-06-15', '2010-06-15'],
                             slot_kind=['real', 'real', 'real', 'real', 'real', 'real', 'gone', 'real', 'gone', 'real', 'real', 'gone'],
                             dia=[5.0, 6.0, 7.5, 8.0, 10.0, 11.0, np.nan, 9.0, np.nan, 4.0, 4.4, np.nan],
                             dead_invyr=[np.nan] * 4 + [2010.0] * 3 + [2005.0] * 2 + [2010.0] * 3, terminal_fate=['alive_censored'] * 4 + ['dead_natural'] * 3 + ['dead_natural'] * 2 + ['censored_moved'] * 3))
    for name, value in dict(ht=50.0, cr=40.0, cclcd=3.0, canopy_pct=80.0, epa_l3='65', **{c: 1.0 for c in forecast.CONDITIONS + forecast.VISIT}).items(): rows[name] = value
    got = instances(rows).set_index(['tree', 'invyr'])
    # tree 1: there at its third and fourth record; tree 2: gone at 2010 after two records; tree 3: one record only, no instance; tree 4: moved, no instance
    assert sorted(got.index) == [(1, 2010), (1, 2015), (2, 2010)], sorted(got.index)
    assert got.truth.to_dict() == {(1, 2010): 1.0, (1, 2015): 1.0, (2, 2010): 0.0} and got.visible.to_dict() == {(1, 2010): 2, (1, 2015): 3, (2, 2010): 2}
    assert np.isclose(got.loc[(1, 2015), 'last_dia'], 7.5) and np.isclose(got.loc[(1, 2015), 'own_rate'], np.log(7.5 / 6.0) / 5.0, atol=1e-4) and np.isclose(got.loc[(1, 2015), 'own_rate_before'], np.log(6.0 / 5.0) / 5.0, atol=1e-4)
    assert np.isclose(got.loc[(2, 2010), 'last_dia'], 11.0) and np.isclose(got.loc[(2, 2010), 'own_rate'], np.log(11.0 / 10.0) / 5.0, atol=1e-4) and np.isnan(got.loc[(2, 2010), 'own_rate_before'])
    assert np.isclose(got.loc[(1, 2010), 'years_ahead'], 5.0, atol=0.01)
    print('selftest: the instances (there from the third record on; gone after two records; a moved tree and a tree with one record give none), the last record and the rates by hand PASS')
    rng = np.random.default_rng(0)
    for effect, label in ((1.5, 'survival made to follow the growth rate'), (0.0, 'survival made the same for every tree')):
        fit, held = instances(_made_up(6000, rng, effect)), instances(_made_up(3000, rng, effect))
        losses = fit_lines(fit, held, iterations=60)
        gain = float(losses['S1: the conditions, the last record, the visit'].mean() - losses['S3: S2 with the tree\'s last rate'].mean())
        assert (gain > 0.004) if effect else (abs(gain) < 0.002), (label, gain)
        print(f'selftest: {label}: the rate lowers the squared error by {gain:+.4f} PASS')


def main():
    arguments = sys.argv[1:]
    if '--selftest' in arguments: return selftest()
    import pyarrow.parquet as pq
    option = lambda name, default: arguments[arguments.index(name) + 1] if name in arguments else default
    data, fold = arguments[0], int(option('--fold', 0))
    wanted = [c for c in pq.read_schema(f'{data}/seq.parquet').names if c in set(LOAD) or c.startswith(('trt_s', 'dst_s'))]
    rows = pd.read_parquet(f'{data}/seq.parquet', columns=wanted, filters=[('split', '==', 'train')])
    held_plots, _, fit_plots = split_plots(sorted(rows.plot_key.unique()), fold)
    fit, held = instances(rows[rows.plot_key.isin(set(fit_plots))]), instances(rows[rows.plot_key.isin(set(held_plots))])
    print(f'{len(held):,} instances on the held plots ({held.plot_key.nunique():,} plots; {100 * (1 - held.truth.mean()):.2f} % gone), fitted on {len(fit):,}', flush=True)
    reference = 'S1: the conditions, the last record, the visit'
    result = dict(n=int(len(held)), plots=int(held.plot_key.nunique()), gone_share=float(1 - held.truth.mean()), fitted_on=int(len(fit)),
                  lines=report(fit_lines(fit, held), reference, held, np.random.default_rng(0)))
    if '--json' in arguments: json.dump(result, open(option('--json', None), 'w'), indent=1)


if __name__ == '__main__': main()
