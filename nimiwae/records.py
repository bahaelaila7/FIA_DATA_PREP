"""D91 / D93: the table of every tree record, which a slot reads for the OTHER trees of its subplot (and of its plot's other subplots).

Call set_record_table(original rows) before building tensors with the subplot level. Benchmark copies read their original's neighbours."""
import zlib
import numpy as np, pandas as pd, torch
from .constants import (TREE_KEY, SUBPLOT_KEY, RECORD_FEATURES, RECORDS_PER_SUBPLOT_VISIT, RECORDS_PER_PLOT_VISIT)

VISIT_KEY = SUBPLOT_KEY + ['invyr']
PLOT_VISIT_KEY = SUBPLOT_KEY[:4] + ['invyr']
CURRENT = None      # the table the tensors are built against


def _log_clipped(values, missing, floor):
    return np.log(np.clip(np.nan_to_num(values, nan=missing), floor, None))


def _starts(group_id):
    """group sizes and the row each group starts at, for rows sorted by group"""
    size = np.bincount(group_id)
    return size, np.concatenate([[0], np.cumsum(size)[:-1]])


def _evenly_spaced(count, capacity, chunk):
    """offsets [rows, capacity] into groups of `count` records: all of them when they fit, else evenly spaced; and which offsets are used"""
    j = np.arange(capacity, dtype=np.int64)[None]
    count = count[chunk, None]
    return np.where(count <= capacity, j, (j * count) // capacity), j < np.minimum(count, capacity)


class RecordTable:
    """Records of ORIGINAL lineages (never benchmark copies): live records, measured closures and ends with their cause.
    features [1 + records, len(RECORD_FEATURES)] (row 0 = padding); the records of a subplot visit are contiguous, ordered by tree number."""

    def __init__(self, rows):
        frame_visits = rows[VISIT_KEY].drop_duplicates().reset_index(drop=True)                    # in the rows' own order: it numbers the plot level's visits
        rows = rows.sort_values(TREE_KEY + ['measdate'])
        by_tree = [rows[c] for c in TREE_KEY]
        per_tree = lambda values: pd.Series(values, index=rows.index).groupby(by_tree)
        column = lambda name: rows[name].to_numpy(float) if name in rows else np.nan
        day = pd.to_datetime(rows.measdate).to_numpy().astype('datetime64[D]').astype(float)
        dead_date = pd.to_datetime(rows.dead_md) if 'dead_md' in rows else pd.Series(pd.NaT, index=rows.index)
        live = (rows.slot_kind == 'real').to_numpy()
        closure = (rows.d90_meas.fillna(False).to_numpy(bool) if 'd90_meas' in rows else np.zeros(len(rows), bool)) & ~live
        after_end = (pd.to_datetime(rows.measdate) >= dead_date).to_numpy()
        gone = after_end & ~per_tree(after_end).shift(1, fill_value=False).to_numpy() & ~live     # the first slot on or after the end
        dia = np.where(closure, column('s0_dia'), rows.dia.to_numpy(float))
        ht = np.where(closure, column('s0_ht'), rows.ht.to_numpy(float))
        measured = (live | closure) & ~np.isnan(dia)
        last_dia = per_tree(np.where(live | closure, dia, np.nan)).ffill().to_numpy()               # an end carries the last measured size
        # the record's own growth: log DIA per year since the tree's previous measured record
        previous = lambda values: per_tree(np.where(measured, values, np.nan)).shift(1).groupby(by_tree).ffill().to_numpy()
        previous_dia, years = previous(dia), (day - previous(day)) / 365.25
        has_increment = measured & ~np.isnan(previous_dia) & (years > 0.5)
        increment = np.where(has_increment, np.clip((_log_clipped(dia, 1.0, 0.05) - _log_clipped(previous_dia, 1.0, 0.05))
                                                    / np.where(has_increment, years, 1.0), -0.05, 0.5) * 10, 0.0)
        dia = np.where(gone, last_dia, dia)
        cut = gone & ((rows.end_cause.to_numpy(object) == 'cut') if 'end_cause' in rows else np.zeros(len(rows), bool))
        agent = np.where(gone & ~cut, np.nan_to_num(rows.dead_agent.to_numpy(float), nan=0), -1)
        features = dict(
            live=live, closure=closure, gone=gone, cut=cut, fire=(agent >= 30) & (agent < 40), weather=(agent >= 50) & (agent < 60),
            biotic=((agent >= 10) & (agent < 30)) | ((agent >= 40) & (agent < 50)), other=(agent >= 0) & ~((agent >= 10) & (agent < 60)),
            log_dia=_log_clipped(dia, 1.0, 0.05), log_ht=np.where(np.isnan(ht) | gone, 0.0, _log_clipped(ht, 4.5, 1.0)), has_ht=~np.isnan(ht) & ~gone,
            crown_ratio=np.where(live, np.nan_to_num(rows.cr.to_numpy(float), nan=0) / 100, 0.0), has_crown_ratio=live & rows.cr.notna().to_numpy(),
            softwood=rows.sftwd_hrdwd.to_numpy(object) == 'S', small=np.nan_to_num(dia, nan=0) < rows.thr_subp.to_numpy(float),
            increment=increment, has_increment=has_increment)
        is_record = live | closure | gone
        keys = rows.loc[is_record, VISIT_KEY + ['tree']].copy()
        matrix = np.stack([np.asarray(features[c], np.float32)[is_record] for c in RECORD_FEATURES], 1)
        order = np.lexsort((keys.tree.to_numpy(), keys.invyr.to_numpy(), *[keys[c].to_numpy() for c in SUBPLOT_KEY[::-1]]))
        keys = keys.iloc[order].reset_index(drop=True)
        visit = keys.groupby(VISIT_KEY, sort=False).ngroup().to_numpy()
        self.tree = keys.tree.to_numpy(np.int64)
        self.visit_size, self.visit_start = _starts(visit)
        self.visit_keys = keys.loc[np.concatenate([[True], visit[1:] != visit[:-1]]), VISIT_KEY].assign(_visit=np.arange(len(self.visit_size))).reset_index(drop=True)
        self.features = torch.cat([torch.zeros(1, len(RECORD_FEATURES)), torch.tensor(matrix[order])])
        self.table_id = int((zlib.crc32(np.ascontiguousarray(self.tree).tobytes()) ^ len(self.tree)) & 0x7fffffff)   # which table a tensor was built against
        self.has_own_record = pd.Series(is_record, index=rows.index)
        self._record_keys = keys[VISIT_KEY].reset_index(drop=True)
        self._record_species = np.nan_to_num(rows.loc[is_record, 'spcd'].to_numpy(float)[order], nan=0).astype(np.int64)
        self._frame_visits = frame_visits
        self.plot_index = None
        self._on_device = {}

    def build_plot_level(self):
        """D93, on first use: per subplot visit of the frame, up to RECORDS_PER_PLOT_VISIT record indices (+ 1; 0 = none) on the plot's
        OTHER subplots at that visit, and their count. A tree's own records are on its own subplot, so none of them is read here."""
        if self.plot_index is not None: return
        keys = self._record_keys
        order = np.lexsort((np.arange(len(keys)), keys.subp.to_numpy(), *[keys[c].to_numpy() for c in PLOT_VISIT_KEY[::-1]]))
        ordered = keys.iloc[order].reset_index(drop=True)
        plot = ordered.groupby(PLOT_VISIT_KEY, sort=False).ngroup().to_numpy()
        plot_size, plot_start = _starts(plot)
        plot_keys = ordered.loc[np.concatenate([[True], plot[1:] != plot[:-1]]), PLOT_VISIT_KEY].assign(_plot=np.arange(len(plot_size)))
        subplot = ordered.groupby(VISIT_KEY, sort=False).ngroup().to_numpy()                       # a subplot's records are contiguous inside its plot visit
        subplot_size, subplot_start = _starts(subplot)
        subplot_keys = ordered.loc[np.concatenate([[True], subplot[1:] != subplot[:-1]]), VISIT_KEY].assign(_start=subplot_start, _size=subplot_size)
        k = self._frame_visits.merge(plot_keys, on=PLOT_VISIT_KEY, how='left').merge(subplot_keys, on=VISIT_KEY, how='left')
        found = k._plot.notna().to_numpy()
        plot_id = np.where(found, k._plot.fillna(0).to_numpy(), 0).astype(np.int64)
        start = np.where(found, plot_start[plot_id], 0).astype(np.int64)
        own_size = k._size.fillna(0).to_numpy().astype(np.int64)
        own_offset = np.where(own_size > 0, k._start.fillna(0).to_numpy().astype(np.int64) - start, 0)
        others = np.where(found, plot_size[plot_id], 0).astype(np.int64) - own_size
        index = np.zeros((len(k) + 1, RECORDS_PER_PLOT_VISIT), np.int32)
        for first in range(0, len(k), 200_000):
            chunk = slice(first, first + 200_000)
            offset, used = _evenly_spaced(others, RECORDS_PER_PLOT_VISIT, chunk)
            offset = np.where(offset >= own_offset[chunk, None], offset + own_size[chunk, None], offset)   # skip the own subplot's records
            index[1 + first:1 + first + offset.shape[0]] = np.where(used, order[np.where(used, start[chunk, None] + offset, 0)] + 1, 0)
        self.plot_index = torch.from_numpy(index)
        self.plot_count = np.concatenate([[0], others])
        self.plot_visit_keys = self._frame_visits.assign(_plot_visit=np.arange(1, len(k) + 1))
        self.species = torch.cat([torch.zeros(1, dtype=torch.long), torch.from_numpy(self._record_species)])

    def on(self, name, device):
        """the tensor `name` (features, plot_index, species) on a device, moved once"""
        if (name, device) not in self._on_device: self._on_device[name, device] = getattr(self, name).to(device)
        return self._on_device[name, device]

    def neighbours(self, rows):
        """per row of `rows`: up to RECORDS_PER_SUBPLOT_VISIT record indices (+ 1; 0 = none) of the OTHER trees at that subplot visit, and
        how many other trees have a record there"""
        visit = rows[VISIT_KEY].merge(self.visit_keys, on=VISIT_KEY, how='left')._visit.fillna(-1).to_numpy(np.int64)
        found = visit >= 0
        start = np.where(found, self.visit_start[np.where(found, visit, 0)], 0).astype(np.int64)
        size = np.where(found, self.visit_size[np.where(found, visit, 0)], 0).astype(np.int64)
        own_tree = (rows._orig_tree if '_orig_tree' in rows else rows.tree).to_numpy(np.int64)
        index = np.zeros((len(rows), RECORDS_PER_SUBPLOT_VISIT), np.int32)
        for first in range(0, len(rows), 400_000):                                                  # in pieces: the work arrays stay under 1 GB
            chunk = slice(first, first + 400_000)
            offset, used = _evenly_spaced(size, RECORDS_PER_SUBPLOT_VISIT, chunk)
            record = np.where(used, start[chunk, None] + offset, 0)
            used &= self.tree[record] != own_tree[chunk, None]
            index[chunk] = np.where(used, record + 1, 0)
        # the lineage's own record there (sampled or not) is not a neighbour
        own = pd.DataFrame({c: rows[c].to_numpy() for c in VISIT_KEY}).assign(tree=own_tree)
        record_keys = pd.DataFrame({**{c: self.visit_keys[c].to_numpy()[np.repeat(np.arange(len(self.visit_size)), self.visit_size)] for c in VISIT_KEY},
                                    'tree': self.tree, '_own': 1}).drop_duplicates(VISIT_KEY + ['tree'])
        has_own = own.merge(record_keys, on=VISIT_KEY + ['tree'], how='left')._own.notna().to_numpy()
        return index, np.clip(size - has_own, 0, None)


def set_record_table(rows):
    """the record table every later tensor build reads; pass the ORIGINAL rows of every plot that will be built"""
    global CURRENT
    CURRENT = RecordTable(rows)
    return CURRENT
