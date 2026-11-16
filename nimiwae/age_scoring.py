"""Scoring the ages (D70): G1 (error of the median age at linked site trees), G5 (coverage of the 80 % interval), the planted
diagnostic, the lookup baselines every age model must beat, and the old-tree limitation (D81)."""
import numpy as np, pandas as pd, torch
from .constants import TREE_KEY, LATENT_DIM
from .folds import split_plots
from .posterior import age_posterior, grid_quantiles
from .scoring import median
from .tensors import build_tensors, subset

VISIT = TREE_KEY + ['invyr']
DIA_CLASSES = [0, 7, 9, 11, 13, 15, 18, 22, 99]      # in; site trees are >= 5 in (right-closed classes, as first computed for D74)
AGE_CLASSES = [0, 20, 40, 60, 80, 1000]               # true age (yr)
OLD = 60.0
SPECIES_GROUPS = {'loblolly': (131,), 'slash': (111,), 'shortleaf + Virginia pine': (110, 132), 'longleaf': (121,), 'yellow-poplar': (621,), 'sweetgum': (611,),
                  'white oak': (802,), 'other oaks': tuple(c for c in range(800, 900) if c != 802)}


@torch.no_grad()
def lineage_ages(model, held, visits, K=100):
    """the 10, 50, 90 % ages (exact grid posterior of the age latent) at every visit of the trees in `visits`, with the tree's observed
    rate and coupling shift (D74): columns q10, q50, q90, lrate, af_shift, cc_la, has_rate"""
    batch, _, rows = build_tensors(held.merge(visits[TREE_KEY].drop_duplicates(), on=TREE_KEY), model.vocabulary)
    device, ages = next(model.parameters()).device, []
    for first in range(0, batch['valid'].shape[0], 512):
        b = {name: tensor.to(device) for name, tensor in subset(batch, slice(first, first + 512)).items()}
        grid, probability = age_posterior(model, b, K=K)
        z = torch.zeros(3, b['valid'].shape[0], LATENT_DIM, device=device)
        z[..., 0] = grid_quantiles(grid.cpu(), probability.cpu(), [0.1, 0.5, 0.9]).to(device)
        ages.append(model.ages(z, b).cpu())
    q = torch.cat(ages, 1).numpy()
    tree, slot = rows.tree_index.to_numpy(), rows.slot_index.to_numpy()
    per_tree = {column: batch[name].numpy()[tree] for column, name in (('lrate', 'log_growth_rate'), ('af_shift', 'age_prior_shift'), ('cc_la', 'crown_class_at_age_slot'), ('has_rate', 'has_growth_rate'))}
    return rows.assign(q10=q[0, tree, slot], q50=q[1, tree, slot], q90=q[2, tree, slot], **per_tree)[VISIT + ['q10', 'q50', 'q90', 'lrate', 'af_shift', 'cc_la', 'has_rate']]


def prior_at_first_record(held):
    """the direct age model alone, read at the tree's first record and carried forward: the joint must not be worse than this"""
    records = held[(held.slot_kind == 'real') & held.af_mu.notna()].assign(yr=lambda d: (pd.to_datetime(d.measdate) - pd.Timestamp('2000-01-01')) / pd.Timedelta(days=365.25))
    first = records.sort_values(VISIT).groupby(TREE_KEY).first()[['yr', 'af_mu']].rename(columns=dict(yr='y0', af_mu='mu0')).reset_index()
    return records[VISIT + ['yr']].merge(first, on=TREE_KEY).assign(prior=lambda d: np.exp(d.mu0) + d.yr - d.y0)[VISIT + ['prior']]


def age_scores(model, held, site, planted, seed=0, planted_frac=0.25, site_old=None, rows=None):
    """G1, G5 and the planted diagnostic on one held-out set. site: the linked site trees (D70 am. 17); site_old: the earlier G1 set, scored
    on the same posterior for continuity (G1_d70); planted: field ages, a diagnostic only. rows: a list that receives the scored G1 rows."""
    torch.manual_seed(seed)
    records = held[held.slot_kind == 'real']
    visits = records[VISIT].drop_duplicates()
    sets = {'G1': site} | ({'G1_d70': site_old} if site_old is not None else {})
    scored = {name: x.merge(visits, on=VISIT).pipe(lambda d: d[d.estimated_age.notna()]) for name, x in sets.items()}
    ages = lineage_ages(model, held, pd.concat([x[VISIT] for x in scored.values()]).drop_duplicates())      # one exact-grid pass for both sets
    ages = ages.merge(prior_at_first_record(held), on=VISIT).merge(records[VISIT + ['af_mu']], on=VISIT)
    out = {}
    for name, x in scored.items():
        x = x.merge(ages, on=VISIT)
        truth, direct = x.truth, np.exp(x.af_mu)                # the direct model at the scored record, as D70 am. 12 registered it
        error = lambda estimate: dict(mae=float((estimate - truth).abs().mean()), bias=median(estimate - truth))
        out[name] = dict(n=len(x), **{f'{k}_{source}': v for source, estimate in (('joint', x.q50), ('direct', direct), ('prior', x.prior), ('current', x.estimated_age))
                                      for k, v in error(estimate).items()})
        out[name.replace('G1', 'G5')] = dict(cover80=float(((truth >= x.q10) & (truth <= x.q90)).mean()), width=float((x.q90 / x.q10.clip(lower=0.1)).median()))
        if name == 'G1' and rows is not None: rows.append(x)
    p = planted.merge(records[VISIT + ['dia', 'plot_key']], on=VISIT)
    p = p[p.plot_key.isin(p.plot_key.drop_duplicates().sample(frac=planted_frac, random_state=3))]
    q = lineage_ages(model, held[held.plot_key.isin(p.plot_key)], p).merge(p, on=VISIT)
    q['cls'] = pd.cut(q.dia, [0, 3, 5, 7, 9, 15, 99], right=False).astype(str)
    out['planted_field'] = {c: dict(n=len(g), field=median(g.fld), bias=median(g.q50 - g.fld), cover80=float(((g.fld >= g.q10) & (g.fld <= g.q90)).mean())) for c, g in q.groupby('cls')}
    return out


def baselines(data, folds):
    """The G1 lookup baselines on the cross-validation's own folds, each fitted on the linked site trees of the OTHER folds' TRAIN plots and
    scored on the fold's held plots: training mean, training median, species median, species x DIA class median (falling back to the
    species median, then the training median); also the direct prior and the current curated ages.
    -> {set: {fold: {name: MAE, 'n': trees}}} for the D70 am. 17 set (G1) and the D70 set (G1_d70)."""
    frame = pd.read_parquet(f'{data}/seq.parquet', columns=VISIT + ['plot_key', 'slot_kind', 'spcd', 'dia', 'af_mu'], filters=[('split', '==', 'train')])
    plot_keys = sorted(frame.plot_key.unique())
    frame = frame[frame.slot_kind == 'real'].drop(columns='slot_kind')
    out = {}
    for name, file in (('G1', 'site_refs'), ('G1_d70', 'site_refs_d70')):
        site = pd.read_parquet(f'{data}/{file}.parquet')
        site = site[site.estimated_age.notna()].merge(frame, on=VISIT)
        site['dcls'] = pd.cut(site.dia, DIA_CLASSES)
        out[name] = {}
        for fold in folds:
            held_plots = set(split_plots(plot_keys, fold)[0])
            held, other = site[site.plot_key.isin(held_plots)].reset_index(drop=True), site[~site.plot_key.isin(held_plots)]
            truth = held.truth.to_numpy()
            by_species = held.spcd.map(other.groupby('spcd').truth.median()).fillna(other.truth.median())
            class_median = other.groupby(['spcd', 'dcls'], observed=True).truth.median().to_dict()
            by_species_dia = pd.Series([class_median.get(key, np.nan) for key in zip(held.spcd, held.dcls)]).fillna(by_species)
            mae = lambda estimate: float(np.abs(np.asarray(estimate, float) - truth).mean())
            out[name][str(fold)] = dict(n=len(held), training_mean=mae(np.full(len(truth), other.truth.mean())), training_median=mae(np.full(len(truth), other.truth.median())),
                                        species_median=mae(by_species), species_dia_median=mae(by_species_dia), direct_prior=mae(np.exp(held.af_mu)), current_ages=mae(held.estimated_age))
    return out


def _share_above(age, q10, q50, q90):
    """P(age > a) under a two-piece lognormal through the posterior's 10 / 50 / 90 % points"""
    cdf = lambda v: torch.special.ndtr(torch.as_tensor(np.asarray(v, np.float64))).numpy()
    centre, x = np.log(np.asarray(q50, float)), np.log(age)
    lower = (centre - np.log(np.clip(np.asarray(q10, float), 0.5, None))) / 1.2816
    upper = (np.log(np.asarray(q90, float)) - centre) / 1.2816
    return np.where(x >= centre, 1 - cdf((x - centre) / upper), 1 - cdf((x - centre) / lower))


def age_limits(rows, data):
    """D81: the old-tree limitation, measured on a run's scored G1 rows (truth, q10 / q50 / q90): by true-age class (MAE, median bias, the
    share outside the 80 % interval on each side), old trees (>= OLD) by species group, and the population tail: trees older than A observed
    against expected from the posteriors and against counted from the medians"""
    species = pd.read_parquet(f'{data}/seq.parquet', columns=VISIT + ['spcd', 'slot_kind'], filters=[('split', '==', 'train')])
    g = rows.merge(species[species.slot_kind == 'real'][VISIT + ['spcd']].drop_duplicates(VISIT), on=VISIT, how='left')
    error = g.q50 - g.truth
    by_age = {str(c): dict(n=int(len(x)), mae=float(error[x.index].abs().mean()), bias=median(error[x.index]), above_q90=float((x.truth > x.q90).mean()), below_q10=float((x.truth < x.q10).mean()))
              for c, x in g.groupby(pd.cut(g.truth, AGE_CLASSES, right=False), observed=True)}
    old = g.truth >= OLD
    by_species = {}
    for name, codes in SPECIES_GROUPS.items():
        of = old & g.spcd.isin(codes)
        by_species[name] = dict(n=int(of.sum()), mae=float(error[of].abs().mean()) if of.any() else None, bias=median(error[of]), median_truth=median(g.truth[of]))
    tail = {str(a): dict(observed=int((g.truth > a).sum()), expected_from_posteriors=float(_share_above(a, g.q10, g.q50, g.q90).sum()), from_medians=int((g.q50 > a).sum()))
            for a in (40, 60, 80, 100)}
    return dict(n=int(len(g)), by_true_age=by_age, old_by_species=by_species, tail=tail,
                calibration_by_prediction_decile=[median(x.truth - x.q50) for _, x in g.groupby(pd.qcut(g.q50, 10, labels=False))])
