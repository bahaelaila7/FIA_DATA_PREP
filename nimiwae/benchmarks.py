"""The completion benchmarks: copies of real lineages with part of what is known hidden, and the truth of what was hidden.

    size_benchmark   clean microplot lineages made to look like trees first seen at the subplot level: their records below it are hidden
    end_benchmark    every at-risk interval with a known outcome, with the tree's own information hidden from its end on
    fit_width        the width factors of imputed size intervals that give 80 % coverage on both

A copy carries the columns build_tensors reads (hidden, limit_in, lo_in, e_known, drop_false, rcd_override, end_hidden) and the truth
(truth_E: 1 exists / 0 does not; truth_cut: 1 cut / 0 died, where it ended)."""
import numpy as np, pandas as pd, torch
from .constants import TREE_KEY, CUT_FATES
from .posterior import predictions


def size_benchmark(rows, limit=None, interval=True):
    """Lineages that debut on the microplot below `limit` (default: the design's subplot level), with >= 3 records, one below the limit and
    a later one at or above it. Hidden: the records before the first at or above the limit. The copy shows RECONCILECD 1 (what a subplot
    tree would) and no pre-debut FALSE label. Truth of existence: hidden records TRUE, originally clean pre-debut slots FALSE.
    interval: the hidden records keep their evidence as an interval (exists, below the limit)."""
    records = rows[rows.slot_kind == 'real'].sort_values(TREE_KEY + ['measdate'])
    record_limit = records.thr_subp.to_numpy(float) if limit is None else np.full(len(records), float(limit))
    reached = pd.Series((records.dia.to_numpy() >= record_limit).astype(int), index=records.index).groupby([records[c] for c in TREE_KEY], sort=False).cumsum()
    records = records.assign(_hidden=(reached == 0).astype(int).to_numpy())
    by_tree = records.groupby(TREE_KEY, sort=False)
    trees = pd.DataFrame({'entry_limit': by_tree.thr_in.first(), 'micro_limit': by_tree.thr_micro.first(), 'subplot_limit': by_tree.thr_subp.first(),
                          'first_dia': by_tree.dia.first(), 'n': by_tree.size(), 'n_hidden': by_tree._hidden.sum()})
    trees['limit'] = trees.subplot_limit if limit is None else float(limit)
    chosen = trees[(trees.entry_limit <= trees.micro_limit + 1e-9) & (trees.first_dia < trees.limit) & (trees.n >= 3) & (trees.n_hidden >= 1)
                   & (trees.n - trees.n_hidden >= 1)].reset_index()[TREE_KEY]
    copy = rows.merge(chosen, on=TREE_KEY, how='inner').merge(records[TREE_KEY + ['invyr', '_hidden']], on=TREE_KEY + ['invyr'], how='left')
    copy['hidden'] = copy._hidden == 1
    copy['truth_E'] = np.where(copy.hidden, 1.0, np.nan)
    clean_before_debut = (copy.slot_kind == 'pre') & copy.rcd0.isin([1, 2]) & (copy.forest_micrcond_prop.fillna(0) >= 1.0)   # with the ORIGINAL microplot semantics
    copy.loc[clean_before_debut, 'truth_E'] = 0.0
    copy['limit_in'] = copy.thr_subp if limit is None else float(limit)
    copy['lo_in'] = np.where(copy.hidden & interval, copy.thr_micro, np.nan)
    copy['e_known'] = copy.hidden & interval
    copy['drop_false'], copy['rcd_override'] = True, 1.0
    return copy.drop(columns=['_hidden'])


def end_benchmark(rows):
    """Every at-risk interval (j - 1, j] with a known outcome is one instance: a record at j (alive) or a definitive death / cut at j
    (gone), for trees with >= 2 visible records before j. An instance is a copy of the lineage with the FULL frame kept (as for a censored
    tree in production) and the tree's own information hidden from j on: its records, its end and its codes. So the benchmark's gone
    share is the population's per-interval rate. Instance trees get tree = tree x 16 + instance; they read their original's neighbours."""
    rows = rows.sort_values(TREE_KEY + ['measdate']).copy()
    records = rows[rows.slot_kind == 'real']
    rows = rows.join(records.groupby(TREE_KEY).cumcount().rename('_rank')).join(records.groupby(TREE_KEY).size().rename('_n_records'), on=TREE_KEY)
    alive = (rows.slot_kind == 'real') & (rows._rank >= 2)
    gone = (rows.invyr == rows.dead_invyr) & (rows.terminal_fate != 'censored_moved') & (rows._n_records >= 2)
    instances = rows[alive | gone][TREE_KEY + ['invyr']].copy()
    instances['_truth'] = np.where(alive[alive | gone], 1.0, 0.0)
    instances['_instance'] = instances.groupby(TREE_KEY).cumcount()
    copies = []
    for i, part in instances.groupby('_instance'):
        copy = rows.merge(part.rename(columns={'invyr': '_end'}), on=TREE_KEY, how='inner')
        at_end = copy.invyr == copy._end
        copy['hidden'] = (copy.invyr >= copy._end) & (copy.slot_kind == 'real')
        was_cut = (np.where(copy.end_cause.to_numpy(object) == 'cut', 1.0, 0.0) if 'end_cause' in copy              # D72 am. 1: the one cause definition
                   else np.where(np.isin(copy.terminal_fate, CUT_FATES) | (copy.dead_agent == 80), 1.0, 0.0))
        copy['truth_cut'] = was_cut
        copy['end_hidden'], copy['terminal_fate'], copy['dead_invyr'], copy['dead_md'], copy['dead_agent'], copy['s0_md'] = True, 'censored_procedural', np.nan, pd.NaT, np.nan, pd.NaT
        copy['truth_E'] = np.where(at_end, copy._truth, np.nan)
        copy['truth_cut'] = np.where(at_end & (copy._truth == 0), copy.truth_cut, np.nan)
        for column in ('d90_meas', 'd90_cut'):                 # a later closure measurement or cutoff is the tree's own information too
            if column in copy: copy[column] = copy[column].fillna(False).astype(bool) & (copy.invyr < copy._end)
        copy['_orig_tree'], copy['tree'] = copy.tree, copy.tree * 16 + int(i)
        copies.append(copy.drop(columns=['_rank', '_n_records', '_truth', '_instance']))
    return pd.concat(copies, ignore_index=True)


def fit_width(model, size_copies, end_copies, low=0.5, high=8.0, iterations=10):
    """{'pre': (below 2 in, 2 in and above), 'post': (..)}: by bisection, the width factor giving 80 % coverage of the measured log DIA on
    the hidden records of the size benchmark (pre) and on the alive instances of the end benchmark (post)"""
    def coverage(kind, size_class, width):
        torch.manual_seed(7)
        widths = {'pre': (1.0, 1.0), 'post': (1.0, 1.0)}
        widths[kind] = (width, 1.0) if size_class == 0 else (1.0, width)
        rows, _ = predictions(model, size_copies if kind == 'pre' else end_copies, interval_widths=widths)
        hidden = rows[rows.hidden] if kind == 'pre' else rows[rows.truth_E == 1]
        hidden = hidden[hidden.dia.notna() & hidden.nim_lD.notna()]
        in_class = (np.exp(hidden.nim_lD) < 2) if size_class == 0 else (np.exp(hidden.nim_lD) >= 2)
        log_dia = np.log(hidden.dia)
        inside = ((log_dia >= hidden.nim_q10) & (log_dia <= hidden.nim_q90))[in_class]
        return None if len(inside) < 50 else float(inside.mean())
    alive = end_copies[end_copies.truth_E == 1][TREE_KEY].drop_duplicates()        # sizes are scored on alive instances only
    if len(alive) > 8000: alive = alive.sample(8000, random_state=0)
    end_copies = end_copies.merge(alive, on=TREE_KEY)
    out = {}
    for kind in ('pre', 'post'):
        widths = []
        for size_class in (0, 1):
            at_low = coverage(kind, size_class, low)
            if at_low is None: widths.append(1.0); continue
            if at_low >= 0.80: widths.append(low); continue
            a, b = low, high
            for _ in range(iterations):
                middle = 0.5 * (a + b)
                if coverage(kind, size_class, middle) >= 0.80: b = middle
                else: a = middle
            widths.append(round(b, 3))
        out[kind] = tuple(widths)
    return out
