"""D102: the forecasting test, the yardstick for growth forms. A tree's last measured record is hidden with everything the tree has from
that visit on; the model is told only that the tree is alive there and gives the diameter from the tree's earlier records.

    forecast_benchmark   the copies: lineages with the last `hide` records hidden
    instances            one row per forecast: the hidden record's key and truth, and what is known without it
    forecast_rows        a model's loss per instance (|log DIA error|)
    reference_lines      the same instances forecast in the open, without a model: B0 no growth, B1 the tree's own rate, B2 a regression
                         on what is known without the tree's earlier growth, B3 the same with it
    compare              every rescored run against the reference lines and against each other: paired plot bootstrap, the two criteria

What stays known at a hidden visit is the visit: the years elapsed, the climate, the events recorded for the subplot, the other trees'
records and their growth. None of it is made from the hidden record."""
import json, os
import numpy as np, pandas as pd, torch
from .compare import bootstrap
from .constants import TREE_KEY
from .posterior import predictions

INSTANCE = TREE_KEY + ['invyr', 'plot_key']
STRATA = dict(years_ahead=[0, 4.5, 6.5, 9, 999], last_dia=[0, 5, 9, 999], visible=[2, 3, 4, 999])
LINES = dict(b0='no growth', b1='the tree\'s own rate', b2='the conditions, without the tree\'s history', b3='the conditions and the tree\'s history')
OWN = ('dia', 'ht', 'cr', 'cclcd', 'dmg1', 'dmg2', 'dmg3', 'actualht', 'treeclcd')          # what a record says of its tree (C1 replaces these at hidden records)
VISIT = ['nb_inc_plt', 'nb_inc_sub', 'nb_n_plt', 'nb_n_sub', 'tm_anom', 'pp_anom', 'vp_anom']    # known of a hidden visit; the event shares are added by name
CONDITIONS = ['spgrpcd', 'major_spgrpcd', 'stdorgcd', 'siteclcd', 'physclcd', 'slope']       # of the tree's place, from its first row
CATEGORIES = ['spgrpcd', 'major_spgrpcd', 'stdorgcd', 'physclcd', 'l3']
KNOWS_MARGIN = 0.05           # T2: at most 5 % above B3


def forecast_benchmark(rows, hide=1):
    """Lineages with at least 2 + hide measured records. Hidden: the last `hide` of them, with the tree's end. At a hidden record the
    model is told that the tree exists (e_known); nothing after the last visible record says anything of an end (end_hidden)."""
    records = rows[rows.slot_kind == 'real']
    assert not records.duplicated(TREE_KEY + ['measdate']).any(), 'two measured records of one tree on one date'
    records = records.sort_values(TREE_KEY + ['measdate'])
    by_tree = records.groupby(TREE_KEY, sort=False)
    from_end, count = by_tree.cumcount(ascending=False), by_tree.dia.transform('size')
    chosen = count >= 2 + hide
    hidden = records[chosen & (from_end < hide)][TREE_KEY + ['invyr']].assign(_hidden=1)
    copy = rows.merge(records[chosen][TREE_KEY].drop_duplicates(), on=TREE_KEY, how='inner').merge(hidden, on=TREE_KEY + ['invyr'], how='left')
    copy['hidden'] = copy._hidden == 1
    copy['e_known'], copy['end_hidden'] = copy.hidden, True
    return copy.drop(columns=['_hidden'])


def instances(copy):
    """one row per lineage of a forecast copy: the key and truth of its last hidden record, the years ahead of the last visible record,
    that record's own values, the tree's earlier annual increments, and what is known of the hidden visit"""
    records = copy[copy.slot_kind == 'real'].assign(_date=pd.to_datetime(copy.measdate)).sort_values(TREE_KEY + ['_date'])
    visible, hidden = records[~records.hidden], records[records.hidden]
    by_tree = visible.groupby(TREE_KEY, sort=False)
    last, before, earlier = by_tree.nth(-1).set_index(TREE_KEY), by_tree.nth(-2).set_index(TREE_KEY), by_tree.nth(-3).set_index(TREE_KEY)
    events = [c for c in copy.columns if c.startswith(('trt_s', 'dst_s'))]
    scored = hidden.groupby(TREE_KEY, sort=False).nth(-1).set_index(TREE_KEY)
    years = lambda later, sooner: (later._date - sooner._date.reindex(later.index)).dt.days / 365.25
    out = scored[['invyr', 'plot_key'] + VISIT + events].copy()
    out['truth'], out['years_ahead'] = np.log(scored.dia), years(scored, last)
    for name in ('dia', 'ht', 'cr', 'cclcd', 'canopy_pct'): out[f'last_{name}'] = last[name].reindex(out.index)
    for name in CONDITIONS: out[name] = by_tree[name].first().reindex(out.index)
    out['l3'] = by_tree.epa_l3.first().reindex(out.index)
    out['visible'] = by_tree.size().reindex(out.index)
    last_years, before_years = years(last, before), years(before, earlier)
    out['own_inches'] = ((last.dia - before.dia.reindex(last.index)) / last_years).reindex(out.index)                       # B1's rate, in / yr
    out['own_rate'] = ((np.log(last.dia) - np.log(before.dia.reindex(last.index))) / last_years).reindex(out.index)          # annual log increment
    out['own_rate_before'] = ((np.log(before.dia) - np.log(earlier.dia.reindex(before.index))) / before_years).reindex(out.index)
    assert out.years_ahead.gt(0).all() and out.own_rate.notna().all(), 'a forecast needs two visible records before the hidden one'
    return out.reset_index()


def forecast_rows(model, held, seed=0, hide=1):
    """the model's forecast at every instance -> INSTANCE, hide, seed, loss"""
    torch.manual_seed(seed)
    rows, _ = predictions(model, forecast_benchmark(held, hide))
    scored = instances(rows)[INSTANCE].merge(rows[TREE_KEY + ['invyr', 'dia', 'nim_lD']], on=TREE_KEY + ['invyr'], validate='one_to_one')
    # a forecast that is not a number (a model whose draws overflow: d98_hic) keeps its row with a missing loss: the run is then reported
    # as not scoreable by compare and the other runs are read
    return scored[INSTANCE].assign(hide=hide, seed=seed, loss=(scored.nim_lD - np.log(scored.dia)).abs().where(np.isfinite(scored.nim_lD)).to_numpy())


def _features(table, history):
    events = [c for c in table.columns if c.startswith(('trt_s', 'dst_s'))]
    columns = CONDITIONS + ['l3', 'last_dia', 'last_ht', 'last_cr', 'last_cclcd', 'last_canopy_pct', 'years_ahead'] + VISIT + events
    return columns + (['own_rate', 'own_rate_before', 'visible'] if history else [])


def reference_lines(fit, held, hide=1, seed=0):
    """fit, held: the forecast copies' instances on the fit and the held plots -> the held instances with loss_b0 .. loss_b3"""
    from sklearn.ensemble import HistGradientBoostingRegressor
    codes = {v: i for i, v in enumerate(sorted(set(fit.l3.dropna()) | set(held.l3.dropna())))}
    fit, held = (t.assign(l3=t.l3.map(codes)) for t in (fit, held))
    log_last = np.log(held.last_dia)
    forecast = dict(b0=log_last, b1=np.log(held.last_dia + held.own_inches.clip(lower=0) * held.years_ahead))
    target = (fit.truth - np.log(fit.last_dia)) / fit.years_ahead
    for name, history in (('b2', False), ('b3', True)):
        columns = _features(fit, history)
        model = HistGradientBoostingRegressor(loss='absolute_error', max_iter=300, learning_rate=0.1, categorical_features=[columns.index(c) for c in CATEGORIES], random_state=seed)
        model.fit(fit[columns].to_numpy(float), target.to_numpy(float))
        forecast[name] = log_last + np.clip(model.predict(held[columns].to_numpy(float)), 0, None) * held.years_ahead
    out = held[INSTANCE + ['years_ahead', 'last_dia', 'visible']].assign(hide=hide)
    for name, value in forecast.items(): out[f'loss_{name}'] = (value - held.truth).abs().to_numpy()
    return out


def _strata(pairs, column):
    edges = STRATA[column]
    bins = pd.cut(pairs[column], edges, right=False)
    return {f'[{interval.left:g}, {interval.right:g})': dict(n=int(len(part)), **{name: float(part[name].mean()) for name in ('loss', 'loss_b1', 'loss_b2', 'loss_b3')})
            for interval, part in pairs.groupby(bins, observed=True)}


def compare(out, lines_path, runs, epoch=60, reference='d92_cft', name=None):
    """every run of `runs` that is rescored (rows102_e{epoch}.parquet), per hide: F, its paired differences against the reference lines and
    against `reference`, the strata, and the two criteria (hide 1) -> out/d102_compare.json (an epoch other than 60: d102_e{epoch}_compare.json;
    name: that file instead, for a reading that must not replace the one of D102)"""
    lines = pd.read_parquet(lines_path)
    rng, result, losses = np.random.default_rng(0), dict(epoch=epoch, lines=LINES, margin=KNOWS_MARGIN, reference=reference, runs={}), {}
    for run in runs:
        path = f'{out}/{run}/f0_age1/rows102_e{epoch}.parquet'
        if not os.path.exists(path): continue
        rows = pd.read_parquet(path)
        assert (rows.groupby(INSTANCE + ['hide']).seed.nunique() == rows.seed.nunique()).all(), f'{run}: an instance lacks a scoring seed'
        if rows.loss.isna().any():                                # no F for a model that gives a forecast that is not a number
            result['runs'][run] = dict(not_scoreable=f'{int(rows.loss.isna().sum()):,} of {len(rows):,} forecasts are not numbers (seeds {sorted(rows[rows.loss.isna()].seed.unique().tolist())})')
            print(f'{run:12s} not scoreable: ' + result['runs'][run]['not_scoreable'], flush=True)
            continue
        rows = rows.groupby(INSTANCE + ['hide'], as_index=False).loss.mean()                               # the mean over the scoring seeds
        pairs = rows.merge(lines, on=INSTANCE + ['hide'], how='outer', indicator=True)
        assert (pairs._merge == 'both').all(), f'{run}: its instances are not those of the reference lines ({(pairs._merge != "both").sum()} differ): made on another frame or fold'
        losses[run], result['runs'][run] = pairs, {}
    assert losses, 'no run is rescored (rows102)'
    for run, pairs in losses.items():
        for hide, part in pairs.groupby('hide'):
            against = {name: bootstrap(part.rename(columns={f'loss_{name}': 'la', 'loss': 'lb'}), rng) for name in LINES}
            entry = dict(F=float(part.loss.mean()), n=int(len(part)), plots=int(part.plot_key.nunique()), against=against, **{f'by_{column}': _strata(part, column) for column in STRATA})
            if reference in losses and run != reference:
                other = losses[reference][losses[reference].hide == hide][INSTANCE + ['loss']].rename(columns={'loss': 'la'})
                entry['against_run'] = bootstrap(part.rename(columns={'loss': 'lb'}).merge(other, on=INSTANCE, validate='one_to_one'), rng)
            if hide == 1:
                entry['carries_the_tree'] = bool(against['b2']['diff_p95'] < 0)                          # T1
                entry['as_the_open_reference'] = bool(against['b3']['ratio_p95'] <= KNOWS_MARGIN)       # T2
            result['runs'][run][f'hide_{hide}'] = entry
    first = next(iter(losses.values()))
    result['lines_F'] = {f'hide_{hide}': {name: float(part[f'loss_{name}'].mean()) for name in LINES} for hide, part in first.groupby('hide')}
    json.dump(result, open(f'{out}/{name}' if name else f'{out}/d102_compare.json' if epoch == 60 else f'{out}/d102_e{epoch}_compare.json', 'w'), indent=1, default=float)      # another checkpoint: its own file
    for run, entries in result['runs'].items():
        e = entries.get('hide_1')
        if e: print(f'{run:12s} F {e["F"]:.4f} | against B1 {e["against"]["b1"]["ratio"]:+.3f}, B2 {e["against"]["b2"]["ratio"]:+.3f} [{e["against"]["b2"]["ratio_p05"]:+.3f}, {e["against"]["b2"]["ratio_p95"]:+.3f}], '
                    f'B3 {e["against"]["b3"]["ratio"]:+.3f} [{e["against"]["b3"]["ratio_p05"]:+.3f}, {e["against"]["b3"]["ratio_p95"]:+.3f}] | carries the tree {e["carries_the_tree"]}, as the open reference {e["as_the_open_reference"]}', flush=True)
    print('the lines:', json.dumps(result['lines_F']))
    return result
