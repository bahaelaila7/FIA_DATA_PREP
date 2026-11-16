"""Scoring a model on held plots: the completion benchmarks, their instance rows for paired comparisons, the D93 design check.

    load_model       a saved model (checkpoints from before D99 are read through the rename table)
    completion       the benchmark scores of one model: size error, E1, E2, E3
    instance_rows    one row per benchmark instance with its loss (rows91 / rows93 files), for paired plot bootstraps between runs
    design_rows      D93: what the model says of subplot-level trees before their debut, against the microplot lineages"""
import numpy as np, pandas as pd, torch
from . import legacy
from .benchmarks import size_benchmark, end_benchmark
from .constants import TREE_KEY, EVIDENCE, NEIGHBOUR_FATE_GROUPS, NEIGHBOUR_FATE_COLUMNS, PRACTICE_AREA_RATIO
from .model import model_from_config
from .posterior import predictions, impute
from .tensors import build_tensors

END_COLUMNS = ['dst_s30'] + NEIGHBOUR_FATE_COLUMNS       # D90: what the end benchmark's subsets are made from
DISTANCE_BINS = dict(yrs_back=[0, 6, 11, 16, 99], yrs_next=[0, 4.5, 6.5, 9, 99])     # D92: years back to the first visible record; to the next record
DEBUT_LAGS = [0, 6.5, 12, 18, 99]                         # D93: years before the debut (or before reaching the subplot level)


def load_model(folder, name='model.pt'):
    """-> (the model in eval mode, the checkpoint dict: vocab, cfg, state)"""
    checkpoint = torch.load(f'{folder}/{name}', weights_only=False, map_location='cpu')
    model = model_from_config(checkpoint['vocab'], checkpoint['cfg'])
    state = checkpoint['state']
    if 'st_q.out.weight' in state: state = legacy.translate_state(state, checkpoint['cfg'].get('growth', 'flex'))   # saved before D99
    model.load_state_dict(state)
    model.eval()
    return model, checkpoint


def reliability(predicted, truth, min_cell=200):
    """the Brier score of a probability and its calibration by decile (cells of at least min_cell)"""
    predicted, truth = np.asarray(predicted, float), np.asarray(truth, float)
    known = ~np.isnan(predicted) & ~np.isnan(truth)
    predicted, truth = predicted[known], truth[known]
    decile, cells = np.clip((predicted * 10).astype(int), 0, 9), []
    for d in range(10):
        inside = decile == d
        if inside.sum() >= min_cell: cells.append(dict(decile=d, n=int(inside.sum()), mean_pred=float(predicted[inside].mean()), observed=float(truth[inside].mean())))
    return dict(n=int(len(predicted)), brier=float(np.mean((predicted - truth) ** 2)), base_rate=float(truth.mean()) if len(truth) else None, cells=cells,
                pass_=all(abs(c['mean_pred'] - c['observed']) <= 0.05 for c in cells))


def median(values):
    return float(np.median(values)) if len(values) else None


def end_subsets(instances):
    """D90: of end-benchmark instances: fire (the subplot carries a fire code at the end slot) and neighbours gone (at least half the
    counted neighbours were recorded dead or cut there)"""
    fire = instances.dst_s30.fillna(0).to_numpy(float) >= 0.5 if 'dst_s30' in instances else np.zeros(len(instances), bool)
    if not set(NEIGHBOUR_FATE_COLUMNS) <= set(instances.columns): return fire, np.zeros(len(instances), bool)
    counted = (instances.nf_n_s + instances.nf_n_t).to_numpy(float)
    gone = sum(instances[f'nf_{g}_{level}'].to_numpy(float) for g in NEIGHBOUR_FATE_GROUPS for level in ('s', 't'))
    return fire, (counted > 0) & (gone >= 0.5 * counted)


def _cut_share(rows):
    return rows.nim_pCut / (rows.nim_pCut + rows.nim_pDie).clip(lower=1e-9)


def _hidden_sizes(rows):
    return rows[rows.hidden & rows.dia.notna() & rows.nim_lD.notna()]


def completion(model, held, seed=0, age='draws', instances=None):
    """mae_lD: |log DIA error| at the hidden records of the size benchmark; E1: Brier of P(exists) on the same lineages with only "below
    the limit" known; E2: Brier of P(exists) at censored ends; E3: Brier of the cut share where the tree is gone.
    age: 'draws' (every latent by importance draws: how every registered bar was scored) or 'grid' (the age on the exact grid: what the
    products use). instances (D90): a list that receives the end benchmark's instance rows; the fire / neighbours-gone subsets are then
    scored too."""
    torch.manual_seed(seed)
    predict = lambda rows: predictions(model, rows, age=age)[0]
    out = {}
    hidden = _hidden_sizes(predict(size_benchmark(held)))
    out['mae_lD'] = float((hidden.nim_lD - np.log(hidden.dia)).abs().mean())
    existence = predict(size_benchmark(held, interval=False))
    existence = existence[existence.truth_E.notna()]
    e1 = reliability(existence.nim_pE, existence.truth_E)
    out['E1'], out['E1_n'], out['E1_base'] = e1['brier'], e1['n'], e1['base_rate']
    assert 0 < e1['base_rate'] < 1, 'E1 benchmark needs both TRUE and FALSE labels'
    ends = predict(end_benchmark(held))
    ends = ends[ends.truth_E.notna()]
    gone = lambda x: x[(x.truth_E == 0) & x.truth_cut.notna()]
    out['E2'] = reliability(ends.nim_pE, ends.truth_E)['brier']
    out['E3'] = reliability(_cut_share(gone(ends)), gone(ends).truth_cut)['brier']
    if instances is not None:
        fire, neighbours_gone = end_subsets(ends)
        for name, inside in (('fire', fire), ('nbgone', neighbours_gone)):
            part = ends[inside]
            out[f'E2_{name}'], out[f'E2_{name}_n'] = reliability(part.nim_pE, part.truth_E)['brier'] if len(part) else None, int(len(part))
            out[f'E3_{name}'], out[f'E3_{name}_n'] = reliability(_cut_share(gone(part)), gone(part).truth_cut)['brier'] if len(gone(part)) else None, int(len(gone(part)))
        columns = [c for c in TREE_KEY + ['invyr', 'plot_key', 'truth_E', 'truth_cut', 'nim_pE', 'nim_pDie', 'nim_pCut'] + END_COLUMNS if c in ends]
        instances.append(ends[columns].assign(fire=fire, nbgone=neighbours_gone))
    return out


def existence_rows(model, held, seed=0):
    """D90 am. 3: the E1 benchmark's instance rows"""
    torch.manual_seed(seed)
    rows, _ = predictions(model, size_benchmark(held, interval=False))
    return rows[rows.truth_E.notna()][TREE_KEY + ['invyr', 'plot_key', 'truth_E', 'nim_pE']].assign(seed=seed)


def instance_rows(model, held, seed=0):
    """D91: one row per instance of every benchmark with its loss: size (|log DIA error| at hidden records; with yrs_back to the tree's
    first visible record and yrs_next to its next record, D92), E1, E2 (squared error of P(exists)), E3 (squared error of the cut share
    on gone instances); fire / nbgone flags on E2 and E3"""
    torch.manual_seed(seed)
    predict = lambda rows: predictions(model, rows)[0]
    key, out = TREE_KEY + ['invyr', 'plot_key'], []
    sizes = predict(size_benchmark(held))
    assert sizes.index.is_unique
    sizes = sizes.assign(_date=pd.to_datetime(sizes.measdate))
    records = sizes[sizes.slot_kind == 'real'].sort_values(TREE_KEY + ['_date'])
    first_visible = records[~records.hidden].groupby(TREE_KEY)._date.min().rename('_first_visible')
    sizes = sizes.join(first_visible, on=TREE_KEY).join(records.groupby(TREE_KEY)._date.shift(-1).rename('_next'))
    years_to = lambda date: (date - sizes._date).dt.days / 365.25
    sizes = _hidden_sizes(sizes.assign(yrs_back=years_to(sizes._first_visible), yrs_next=years_to(sizes._next)))
    out.append(sizes[key + ['yrs_back', 'yrs_next']].assign(bench='size', loss=(sizes.nim_lD - np.log(sizes.dia)).abs().to_numpy()))
    existence = predict(size_benchmark(held, interval=False))
    existence = existence[existence.truth_E.notna()]
    out.append(existence[key].assign(bench='E1', loss=((existence.nim_pE - existence.truth_E) ** 2).to_numpy()))
    ends = predict(end_benchmark(held))
    ends = ends[ends.truth_E.notna()]
    fire, neighbours_gone = end_subsets(ends)
    out.append(ends[key].assign(bench='E2', loss=((ends.nim_pE - ends.truth_E) ** 2).to_numpy(), fire=fire.astype(float), nbgone=neighbours_gone.astype(float)))
    gone = ((ends.truth_E == 0) & ends.truth_cut.notna()).to_numpy()
    out.append(ends[key][gone].assign(bench='E3', loss=((_cut_share(ends) - ends.truth_cut) ** 2).to_numpy()[gone], fire=fire[gone].astype(float), nbgone=neighbours_gone[gone].astype(float)))
    return pd.concat(out, ignore_index=True).assign(seed=seed)


def size_by_distance(sizes, columns=('loss',)):
    """D92 reading: the mean of `columns` over size instance rows by years back to the first visible record and by years to the next record"""
    out = {}
    for distance, edges in DISTANCE_BINS.items():
        if distance not in sizes or sizes[distance].notna().sum() == 0: continue
        out[distance] = {str(k): dict(n=int(len(v)), **{c: float(v[c].mean()) for c in columns})
                         for k, v in sizes.groupby(pd.cut(sizes[distance], edges, right=False), observed=True)}
    return out


@torch.no_grad()
def design_rows(model, rows, K=100, seed=0):
    """D93, no labels needed. The microplot is a random part of the subplot, so the microplot lineages that reach the subplot level show
    what subplot-level trees were before their debut. -> (slots, table).
    slots: one row per pre-debut slot without existence evidence of an ordinary new tree (RECONCILECD 1 / 2) first recorded at or above
    the subplot level: yb (years before the debut), pE (the model's P(exists)), sharp (pE (1 - pE)), width (of the 80 % size interval).
    table: by distance, the model's mean P(exists) against the microplot lineages at that distance before they reach the subplot level:
    the share recorded (they exist), the share with a FALSE label, the rest unknown; inside: the model's mean lies within
    [recorded, recorded + unknown] widened by 2 binomial standard errors."""
    torch.manual_seed(seed)
    date = pd.to_datetime(rows.measdate)
    records = rows[rows.slot_kind == 'real'].assign(_date=date[rows.slot_kind == 'real']).sort_values(TREE_KEY + ['_date'])
    first = records.groupby(TREE_KEY, sort=False).head(1).set_index(TREE_KEY)[['_date', 'dia']].rename(columns={'_date': '_debut', 'dia': '_first_dia'})
    graduation = records[records.dia >= records.thr_subp].groupby(TREE_KEY)._date.min().rename('_graduation')
    dated = rows.assign(_date=date).join(first, on=TREE_KEY).join(graduation, on=TREE_KEY)
    subplot_trees = dated[(dated._first_dia >= dated.thr_subp) & dated.rcd0.isin([1, 2])][TREE_KEY].drop_duplicates()
    microplot = dated[(dated._first_dia < dated.thr_subp) & dated._graduation.notna() & (dated._date < dated._graduation) & dated.slot_kind.isin(['real', 'pre'])]
    microplot_trees = microplot[TREE_KEY].drop_duplicates()
    label = {code: name for name, code in EVIDENCE.items()}

    def built(trees):
        """the rows of `trees` as the model's build sees them, with each slot's evidence label"""
        batch, _, built_rows = build_tensors(rows.merge(trees.assign(_chosen=1), on=TREE_KEY).drop(columns='_chosen'), model.vocabulary)
        tree, slot = built_rows.tree_index.to_numpy(), built_rows.slot_index.to_numpy()
        return batch, built_rows.assign(_evidence=[label[int(e)] for e in batch['evidence'][tree, slot].numpy()], _date=pd.to_datetime(built_rows.measdate)), tree, slot
    stratum = lambda d: (np.where(d.stdorgcd.fillna(0).to_numpy(float) == 1, 'planted', 'natural')
                         + np.where(d.sftwd_hrdwd.to_numpy(object) == 'S', '_softwood', '_hardwood'))
    by_lag = lambda years: pd.cut(years, DEBUT_LAGS, right=False)

    batch, s, tree, slot = built(subplot_trees)
    imputed = impute(model, batch, K)
    s = s.assign(pE=imputed['p_exists'][tree, slot].numpy(), q10=imputed['q10'][tree, slot].numpy(), q90=imputed['q90'][tree, slot].numpy()).join(first, on=TREE_KEY)
    s = s[(s.slot_kind == 'pre') & (s._evidence == 'none')]
    slots = s[TREE_KEY + ['invyr', 'plot_key']].assign(yb=((s._debut - s._date).dt.days / 365.25).to_numpy(), pE=s.pE.to_numpy(), sharp=(s.pE * (1 - s.pE)).to_numpy(),
                                                       width=(s.q90 - s.q10).to_numpy(), stratum=stratum(s))
    _, m, _, _ = built(microplot_trees)                    # the microplot side is model-free: evidence labels only
    m = m.join(graduation, on=TREE_KEY)
    m = m[(m._date < m._graduation) & m.slot_kind.isin(['real', 'pre'])]
    m = m.assign(yb=(m._graduation - m._date).dt.days / 365.25, stratum=stratum(m))
    share = lambda column, value: (column, lambda x: float((x == value).mean()))
    table = (slots.groupby(by_lag(slots.yb), observed=True).agg(slots=('pE', 'size'), model=('pE', 'mean'), sharp=('sharp', 'mean'), width=('width', 'mean'))
             .join(m.groupby(by_lag(m.yb), observed=True).agg(mic_slots=('_evidence', 'size'), recorded=share('slot_kind', 'real'), false=share('_evidence', 'false_soft')), how='outer'))
    table['unknown'] = (1 - table.recorded - table.false).clip(lower=0)
    standard_error = lambda p, n: np.sqrt(np.clip(p * (1 - p), 1e-9, None) / n.clip(lower=1))
    table['lo'] = table.recorded - 2 * standard_error(table.recorded, table.mic_slots)
    table['hi'] = (table.recorded + table.unknown) + 2 * standard_error(table.recorded + table.unknown, table.mic_slots)
    table['inside'] = (table.model >= table.lo) & (table.model <= table.hi)
    # the same at the visit before the debut, by stand origin and wood group: where a shortfall sits
    nearest = lambda x: x[x.yb < DEBUT_LAGS[1]]
    by_stratum = (nearest(slots).groupby('stratum').agg(slots=('pE', 'size'), model=('pE', 'mean'))
                  .join(nearest(m).groupby('stratum').agg(mic_slots=('_evidence', 'size'), recorded=share('slot_kind', 'real')), how='outer'))
    as_dict = lambda frame, booleans=(): {str(k): {c: (None if pd.isna(v) else (bool(v) if c in booleans else float(v))) for c, v in r.items()} for k, r in frame.iterrows()}
    return slots, dict(area_ratio=PRACTICE_AREA_RATIO, subplot_trees=int(len(subplot_trees)), microplot_lineages=int(len(microplot_trees)),
                       count_ratio=float(len(subplot_trees) / max(len(microplot_trees), 1)), sharp=float(slots.sharp.mean()), width=float(slots.width.mean()),
                       slots=int(len(slots)), by_lag=as_dict(table, booleans=('inside',)), first_lag_by_stratum=as_dict(by_stratum))
